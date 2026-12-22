//! Stream the original TSINKTS3 format. A shard can contain many full-size
//! keys, and the number of deletion ranges grows independently of the keys.
use super::{invalid, shard_index, shard_name, shards, Changes, Record, SeriesId, TombstoneRange};
use crate::engine::binio::{
    append_u16, append_u32, append_u64, read_exact, read_i64, read_u16, read_u32, read_u64,
};
use crate::engine::fs_utils::{create_dir_all_synced, remove_file_if_exists};
use crate::engine::series::{
    decode_optional_series_value_family, encode_optional_series_value_family, read_key, write_key,
};
use crate::{Result, TsinkError};
use crc32fast::Hasher;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};
use std::path::Path;

const MAGIC: &[u8] = b"TSINKTS3";
const HEADER_LEN: usize = 24;
const RANGE_LEN: usize = 16;

struct Checksummed<T> {
    inner: T,
    crc: Hasher,
}

impl<T> Checksummed<T> {
    fn new(inner: T) -> Self {
        Self {
            inner,
            crc: Hasher::new(),
        }
    }
}

impl<T: Read> Read for Checksummed<T> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.crc.update(&buf[..n]);
        Ok(n)
    }
}

impl<T: Write> Write for Checksummed<T> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.crc.update(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// Callers build private startup state or an unpublished generation. The
/// trailer must verify before any of the visited records become visible.
pub(super) fn visit(
    path: &Path,
    index: usize,
    generation: u64,
    visit: impl FnMut(SeriesId, Record) -> Result<()>,
) -> Result<()> {
    if generation == 0 {
        return Ok(());
    }
    let name = shards(path).join(shard_name(index, generation));
    let file = File::open(&name).map_err(|source| TsinkError::IoWithPath { path: name, source })?;
    let len = file.metadata()?.len();
    decode(file, len, index, generation, visit)
}

fn decode(
    input: impl Read,
    len: u64,
    index: usize,
    generation: u64,
    mut visit: impl FnMut(SeriesId, Record) -> Result<()>,
) -> Result<()> {
    let mut input = BufReader::new(input);
    let body_len = len.checked_sub(4).ok_or_else(|| invalid("shard size"))?;
    let mut body = Checksummed::new((&mut input).take(body_len));
    let mut header = [0; HEADER_LEN];
    read_exact(&mut body, &mut header)?;
    let mut pos = MAGIC.len();
    if !header.starts_with(MAGIC)
        || read_u16(&header, &mut pos)? as usize != index
        || read_u16(&header, &mut pos)? != 0
        || read_u64(&header, &mut pos)? != generation
    {
        return Err(invalid("shard identity"));
    }
    let count = read_u32(&header, &mut pos)?;
    // Minimum record: 14 bytes of prefix, 5 for a key and one interval.
    if count == 0 || u64::from(count) > body.inner.limit() / 35 {
        return Err(invalid("series count"));
    }

    let mut last = 0;
    for _ in 0..count {
        let mut prefix = [0; 14];
        read_exact(&mut body, &mut prefix)?;
        let mut pos = 0;
        let id = read_u64(&prefix, &mut pos)?;
        let n = read_u32(&prefix, &mut pos)?;
        if id <= last || id == u64::MAX || shard_index(id) != index || n == 0 {
            return Err(invalid("series entry"));
        }
        let family = decode_optional_series_value_family(read_u16(&prefix, &mut pos)?)?;
        let available = body
            .inner
            .limit()
            .checked_sub(u64::from(n) * RANGE_LEN as u64)
            .ok_or_else(|| invalid("range count"))?;
        let key = read_key(&mut body, available)?;
        last = id;
        // Never reserve a whole vector based on an unchecked on-disk count.
        let mut ranges = Vec::with_capacity((n as usize).min(256));
        let mut prior_end = None;
        for _ in 0..n {
            let mut interval = [0; RANGE_LEN];
            read_exact(&mut body, &mut interval)?;
            let mut pos = 0;
            let start = read_i64(&interval, &mut pos)?;
            let end = read_i64(&interval, &mut pos)?;
            if start >= end || prior_end.is_some_and(|t| t >= start) {
                return Err(invalid("range ordering"));
            }
            ranges.push(TombstoneRange { start, end });
            prior_end = Some(end);
        }
        visit(id, ((key, family), ranges))?;
    }
    if body.inner.limit() != 0 {
        return Err(invalid("shard trailing data"));
    }
    let expected = body.crc.finalize();
    let mut trailer = [0; 4];
    read_exact(&mut input, &mut trailer)?;
    if u32::from_le_bytes(trailer) != expected || input.read(&mut [0])? != 0 {
        return Err(invalid("shard checksum or length"));
    }
    Ok(())
}

pub(super) fn rewrite(path: &Path, index: usize, previous: u64, delta: Changes) -> Result<u64> {
    let dir = shards(path);
    create_dir_all_synced(&dir)?;
    let mut generation = previous;
    loop {
        generation = generation
            .checked_add(1)
            .ok_or_else(|| invalid("generation exhausted"))?;
        let name = dir.join(shard_name(index, generation));
        let mut file = match File::create_new(&name) {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(source) => return Err(TsinkError::IoWithPath { path: name, source }),
        };
        let result = merge(&mut file, path, index, previous, generation, delta)
            .and_then(|()| Ok(file.sync_all()?));
        if let Err(err) = result {
            drop(file);
            let _ = remove_file_if_exists(&name);
            return Err(err);
        }
        return Ok(generation);
    }
}

fn merge(
    file: &mut File,
    path: &Path,
    index: usize,
    previous: u64,
    generation: u64,
    delta: Changes,
) -> Result<()> {
    // The number of records is known only after merging the two sorted
    // streams. Reserve the header in this private file and fill it last.
    file.write_all(&[0; HEADER_LEN])?;
    let mut records = Checksummed::new(&mut *file);
    let mut count = 0u32;
    {
        let mut out = BufWriter::new(&mut records);
        let mut emit = |id: SeriesId, ((key, family), ranges): Record| -> Result<()> {
            count = count
                .checked_add(1)
                .ok_or_else(|| invalid("too many series"))?;
            let n = u32::try_from(ranges.len()).map_err(|_| invalid("too many ranges"))?;
            out.write_all(&id.to_le_bytes())?;
            out.write_all(&n.to_le_bytes())?;
            out.write_all(&encode_optional_series_value_family(family).to_le_bytes())?;
            write_key(&mut out, &key.metric, &key.labels)?;
            for range in ranges {
                out.write_all(&range.start.to_le_bytes())?;
                out.write_all(&range.end.to_le_bytes())?;
            }
            Ok(())
        };
        let mut changes = delta.into_iter().peekable();
        visit(path, index, previous, |id, old| {
            while let Some((new_id, new)) = changes.next_if(|(next, _)| *next < id) {
                emit(new_id, new)?;
            }
            // Each update already contains the complete union of ranges.
            let replacement = changes.next_if(|(next, _)| *next == id);
            emit(id, replacement.map_or(old, |(_, new)| new))
        })?;
        for (id, new) in changes {
            emit(id, new)?;
        }
        out.flush()?;
    }

    let mut header = Vec::with_capacity(HEADER_LEN);
    header.extend_from_slice(MAGIC);
    append_u16(&mut header, index as u16);
    append_u16(&mut header, 0);
    append_u64(&mut header, generation);
    append_u32(&mut header, count);
    let mut crc = Hasher::new();
    crc.update(&header);
    crc.combine(&records.crc);
    file.write_all(&crc.finalize().to_le_bytes())?;
    file.rewind()?;
    file.write_all(&header)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(bytes: &[u8]) -> Result<()> {
        decode(bytes, bytes.len() as u64, 7, 1, |_, _| Ok(()))
    }

    #[test]
    fn shard_checks_limits_even_with_valid_checksum() {
        let mut bytes = MAGIC.to_vec();
        append_u16(&mut bytes, 7);
        append_u16(&mut bytes, 0);
        append_u64(&mut bytes, 1);
        append_u32(&mut bytes, u32::MAX);
        super::super::seal(&mut bytes);
        assert!(check(&bytes).is_err());
        for end in 0..bytes.len() {
            assert!(check(&bytes[..end]).is_err());
        }
    }
}
