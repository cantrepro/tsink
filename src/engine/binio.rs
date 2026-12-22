//! Little-endian fields and bounded, single-frame metadata compression.
use crate::{Result, TsinkError};
use std::borrow::Cow;
use std::io::Read;
use std::path::Path;

// Each metadata component is independent. Enforce the same ceiling when
// producing a file, reading it, and expanding its optional compression.
pub(in crate::engine) const MAX_METADATA_FILE_BYTES: usize = 512 * 1024 * 1024;
pub(crate) const FILE_FLAG_ZSTD_BODY: u16 = 0b0000_0001;
const FILE_ZSTD_ORIGINAL_LEN_PREFIX_BYTES: usize = 4;
const FILE_ZSTD_LEVEL_FAST: i32 = 1;

// Exercise splitting in normal tests without changing reader limits or
// affecting other writers. The production ceiling also applies to each page.
pub(in crate::engine) fn metadata_write_limit() -> usize {
    #[cfg(test)]
    if let Some(limit) = TEST_METADATA_LIMIT.get() {
        return limit;
    }
    MAX_METADATA_FILE_BYTES
}

#[cfg(test)]
thread_local! {
    static TEST_METADATA_LIMIT: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(in crate::engine) fn with_metadata_limit<T>(limit: usize, run: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            TEST_METADATA_LIMIT.set(None);
        }
    }
    assert!(TEST_METADATA_LIMIT.replace(Some(limit)).is_none());
    let _reset = Reset;
    run()
}

pub(crate) fn checksum32(bytes: &[u8]) -> u32 {
    crc32fast::hash(bytes)
}

/// A short field in stored data is corruption. Preserve other I/O errors.
pub(in crate::engine) fn read_exact(input: &mut impl Read, bytes: &mut [u8]) -> Result<()> {
    input.read_exact(bytes).map_err(|err| match err.kind() {
        std::io::ErrorKind::UnexpectedEof => TsinkError::DataCorruption("truncated field".into()),
        _ => err.into(),
    })
}

pub(crate) fn append_u8(out: &mut Vec<u8>, value: u8) {
    out.push(value);
}

pub(crate) fn append_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn append_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn append_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn append_i64(out: &mut Vec<u8>, value: i64) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn read_u8(bytes: &[u8], pos: &mut usize) -> Result<u8> {
    let byte = *bytes.get(*pos).ok_or_else(|| {
        TsinkError::DataCorruption("payload truncated while reading u8".to_string())
    })?;
    *pos = pos.saturating_add(1);
    Ok(byte)
}

pub(crate) fn read_u8_at(bytes: &[u8], offset: usize) -> Result<u8> {
    bytes.get(offset).copied().ok_or_else(|| {
        TsinkError::DataCorruption(format!("payload truncated while reading u8 at {offset}"))
    })
}

pub(crate) fn read_u16(bytes: &[u8], pos: &mut usize) -> Result<u16> {
    let mut raw = [0u8; 2];
    raw.copy_from_slice(read_bytes(bytes, pos, 2)?);
    Ok(u16::from_le_bytes(raw))
}

pub(crate) fn read_u32(bytes: &[u8], pos: &mut usize) -> Result<u32> {
    let mut raw = [0u8; 4];
    raw.copy_from_slice(read_bytes(bytes, pos, 4)?);
    Ok(u32::from_le_bytes(raw))
}

pub(crate) fn read_u64(bytes: &[u8], pos: &mut usize) -> Result<u64> {
    let mut raw = [0u8; 8];
    raw.copy_from_slice(read_bytes(bytes, pos, 8)?);
    Ok(u64::from_le_bytes(raw))
}

pub(crate) fn read_u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    let end = offset.checked_add(4).ok_or_else(|| {
        TsinkError::DataCorruption("offset overflow while reading u32".to_string())
    })?;
    let slice = bytes.get(offset..end).ok_or_else(|| {
        TsinkError::DataCorruption(format!("payload truncated while reading u32 at {offset}"))
    })?;
    let mut raw = [0u8; 4];
    raw.copy_from_slice(slice);
    Ok(u32::from_le_bytes(raw))
}

pub(crate) fn read_u64_at(bytes: &[u8], offset: usize) -> Result<u64> {
    let end = offset.checked_add(8).ok_or_else(|| {
        TsinkError::DataCorruption("offset overflow while reading u64".to_string())
    })?;
    let slice = bytes.get(offset..end).ok_or_else(|| {
        TsinkError::DataCorruption(format!("payload truncated while reading u64 at {offset}"))
    })?;
    let mut raw = [0u8; 8];
    raw.copy_from_slice(slice);
    Ok(u64::from_le_bytes(raw))
}

pub(crate) fn write_u64_at(bytes: &mut [u8], offset: usize, value: u64) -> Result<()> {
    let end = offset.checked_add(8).ok_or_else(|| {
        TsinkError::DataCorruption("offset overflow while writing u64".to_string())
    })?;
    let target = bytes.get_mut(offset..end).ok_or_else(|| {
        TsinkError::DataCorruption(format!("payload truncated while writing u64 at {offset}"))
    })?;
    target.copy_from_slice(&value.to_le_bytes());
    Ok(())
}

pub(crate) fn write_u32_at(bytes: &mut [u8], offset: usize, value: u32) -> Result<()> {
    let end = offset.checked_add(4).ok_or_else(|| {
        TsinkError::DataCorruption("offset overflow while writing u32".to_string())
    })?;
    let target = bytes.get_mut(offset..end).ok_or_else(|| {
        TsinkError::DataCorruption(format!("payload truncated while writing u32 at {offset}"))
    })?;
    target.copy_from_slice(&value.to_le_bytes());
    Ok(())
}

pub(crate) fn read_i64(bytes: &[u8], pos: &mut usize) -> Result<i64> {
    let mut raw = [0u8; 8];
    raw.copy_from_slice(read_bytes(bytes, pos, 8)?);
    Ok(i64::from_le_bytes(raw))
}

pub(crate) fn read_array<const N: usize>(bytes: &[u8], pos: &mut usize) -> Result<[u8; N]> {
    let mut raw = [0u8; N];
    raw.copy_from_slice(read_bytes(bytes, pos, N)?);
    Ok(raw)
}

pub(crate) fn read_bytes<'a>(bytes: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8]> {
    let Some(end) = pos.checked_add(len).filter(|end| *end <= bytes.len()) else {
        return Err(TsinkError::DataCorruption(format!(
            "payload truncated: need {} bytes, have {}",
            len,
            bytes.len().saturating_sub(*pos)
        )));
    };

    let out = &bytes[*pos..end];
    *pos = end;
    Ok(out)
}

pub(crate) fn encode_optional_zstd_framed_file(logical_bytes: &[u8]) -> Result<Vec<u8>> {
    if logical_bytes.len() > MAX_METADATA_FILE_BYTES {
        return Err(TsinkError::InvalidConfiguration(
            "metadata file exceeds 512 MiB".into(),
        ));
    }
    if logical_bytes.len() < 8 {
        return Err(TsinkError::InvalidConfiguration(
            "framed file is too short to compress".to_string(),
        ));
    }

    let original_flags = u16::from_le_bytes([logical_bytes[6], logical_bytes[7]]);
    let body = &logical_bytes[8..];
    if body.is_empty() {
        return Ok(logical_bytes.to_vec());
    }

    let compressed = zstd::bulk::compress(body, FILE_ZSTD_LEVEL_FAST).map_err(|err| {
        TsinkError::Compression(format!("zstd compress framed file failed: {err}"))
    })?;
    let original_len = u32::try_from(body.len()).map_err(|_| {
        TsinkError::InvalidConfiguration("framed file body exceeds u32 length".to_string())
    })?;

    if compressed
        .len()
        .saturating_add(FILE_ZSTD_ORIGINAL_LEN_PREFIX_BYTES)
        >= body.len()
    {
        return Ok(logical_bytes.to_vec());
    }

    let mut out = Vec::with_capacity(
        8usize
            .saturating_add(FILE_ZSTD_ORIGINAL_LEN_PREFIX_BYTES)
            .saturating_add(compressed.len()),
    );
    out.extend_from_slice(&logical_bytes[..6]);
    append_u16(&mut out, original_flags | FILE_FLAG_ZSTD_BODY);
    append_u32(&mut out, original_len);
    out.extend_from_slice(&compressed);
    Ok(out)
}

/// Zstd stores an independent length in frames produced by the bulk encoder.
/// Validate both lengths and the exact frame boundary before reserving memory.
pub(in crate::engine) fn decompress_exact(
    compressed: &[u8],
    expected: usize,
    limit: usize,
    name: &str,
    prefix: &[u8],
) -> Result<Vec<u8>> {
    let invalid =
        || TsinkError::DataCorruption(format!("invalid {name} compressed size or frame boundary"));
    let total = expected
        .checked_add(prefix.len())
        .filter(|&n| n <= limit)
        .ok_or_else(invalid)?;
    if zstd::zstd_safe::get_frame_content_size(compressed)
        .ok()
        .flatten()
        != Some(expected as u64)
        || zstd::zstd_safe::find_frame_compressed_size(compressed).ok() != Some(compressed.len())
    {
        return Err(invalid());
    }
    let mut decoded = Vec::new();
    decoded
        .try_reserve_exact(total)
        .map_err(|e| TsinkError::Compression(format!("reserving {total} bytes for {name}: {e}")))?;
    decoded.extend_from_slice(prefix);
    decoded.resize(total, 0);
    let actual = zstd::bulk::decompress_to_buffer(compressed, &mut decoded[prefix.len()..])
        .map_err(|e| TsinkError::DataCorruption(format!("invalid {name} zstd payload: {e}")))?;
    if actual != expected {
        return Err(invalid());
    }
    Ok(decoded)
}

pub(crate) fn decode_optional_zstd_framed_file<'a>(
    bytes: &'a [u8],
    expected_magic: [u8; 4],
    expected_version: u16,
    file_name: &str,
) -> Result<Cow<'a, [u8]>> {
    decode_metadata_frame(
        bytes,
        expected_magic,
        expected_version,
        file_name,
        MAX_METADATA_FILE_BYTES,
    )
}

pub(in crate::engine) fn decode_metadata_frame<'a>(
    bytes: &'a [u8],
    expected_magic: [u8; 4],
    expected_version: u16,
    file_name: &str,
    limit: usize,
) -> Result<Cow<'a, [u8]>> {
    let limit = limit.min(MAX_METADATA_FILE_BYTES);
    if bytes.len() > limit {
        return Err(TsinkError::DataCorruption(format!("oversized {file_name}")));
    }
    let mut pos = 0;
    let magic = read_array::<4>(bytes, &mut pos)?;
    if magic != expected_magic {
        return Err(TsinkError::DataCorruption(format!(
            "{file_name} magic mismatch"
        )));
    }
    let version = read_u16(bytes, &mut pos)?;
    if version != expected_version {
        return Err(TsinkError::UnsupportedFormat(format!(
            "{file_name} version {version}"
        )));
    }
    let flags = read_u16(bytes, &mut pos)?;
    if flags & FILE_FLAG_ZSTD_BODY == 0 {
        return Ok(Cow::Borrowed(bytes));
    }
    let mut header = [0; 8];
    header[..6].copy_from_slice(&bytes[..6]);
    header[6..].copy_from_slice(&(flags & !FILE_FLAG_ZSTD_BODY).to_le_bytes());
    let length = read_u32(bytes, &mut pos)? as usize;
    decompress_exact(&bytes[pos..], length, limit, file_name, &header).map(Cow::Owned)
}

pub(in crate::engine) fn read_metadata(file: std::fs::File, path: &Path) -> Result<Vec<u8>> {
    let len = file.metadata()?.len();
    if len > MAX_METADATA_FILE_BYTES as u64 {
        return Err(TsinkError::DataCorruption(format!(
            "metadata file exceeds 512 MiB at {}",
            path.display()
        )));
    }
    let mut data = Vec::new();
    data.try_reserve_exact(len as usize)
        .map_err(|e| TsinkError::IoWithPath {
            path: path.into(),
            source: std::io::Error::other(e),
        })?;
    file.take(len + 1).read_to_end(&mut data)?;
    if data.len() as u64 != len {
        return Err(TsinkError::DataCorruption(format!(
            "file changed while reading {}",
            path.display()
        )));
    }
    Ok(data)
}

pub(in crate::engine) fn read_dictionary_entry<'a>(
    bytes: &'a [u8],
    pos: &mut usize,
    expected: usize,
    allowed: &std::ops::RangeInclusive<usize>,
) -> Result<&'a str> {
    let id = read_u32(bytes, pos)? as usize;
    let len = read_u32(bytes, pos)? as usize;
    if id != expected || !allowed.contains(&len) {
        return Err(TsinkError::DataCorruption(format!(
            "invalid dictionary entry {id} at position {expected}"
        )));
    }
    std::str::from_utf8(read_bytes(bytes, pos, len)?).map_err(TsinkError::decode)
}

pub(in crate::engine) fn parse_dictionary(
    bytes: &[u8],
    pos: &mut usize,
    count: usize,
    allowed: std::ops::RangeInclusive<usize>,
) -> Result<Vec<String>> {
    // Even an empty entry needs a u32 index and a u32 length. Do not
    // reserve the complete count until entries have been validated.
    if count > bytes.len().saturating_sub(*pos) / 8 {
        return Err(TsinkError::DataCorruption(
            "impossible dictionary count".into(),
        ));
    }
    let mut values = Vec::with_capacity(count.min(4096));
    let mut unique = std::collections::HashSet::new();
    for expected in 0..count {
        let text = read_dictionary_entry(bytes, pos, expected, &allowed)?;
        if !unique.insert(text) {
            return Err(TsinkError::DataCorruption(format!(
                "duplicate dictionary value at {expected}"
            )));
        }
        values.push(text.to_owned());
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compression_requires_exact_external_and_internal_sizes() {
        let packed = zstd::bulk::compress(&[7; 32768], 1).unwrap();
        let read =
            |bytes: &[u8], n| decompress_exact(bytes, n, MAX_METADATA_FILE_BYTES, "test", &[]);
        assert_eq!(read(&packed, 32768).unwrap(), [7; 32768]);
        for n in [
            0,
            1,
            32767,
            32769,
            MAX_METADATA_FILE_BYTES + 1,
            u32::MAX as usize,
            usize::MAX,
        ] {
            assert!(read(&packed, n).is_err());
        }
        for end in 0..packed.len() {
            assert!(read(&packed[..end], 32768).is_err())
        }
        let mut extra = packed.clone();
        extra.extend_from_slice(&packed);
        assert!(read(&extra, 32768).is_err());
    }

    #[test]
    fn dictionary_counts_and_offsets_do_not_trust_the_input() {
        assert!(parse_dictionary(&[0; 8], &mut 0, usize::MAX, 0..=10).is_err());
        assert!(read_bytes(&[], &mut 1, usize::MAX).is_err());
        let mut offset = usize::MAX;
        assert!(read_bytes(&[], &mut offset, 1).is_err());
        let mut bytes = Vec::new();
        for id in [0, 1] {
            append_u32(&mut bytes, id);
            append_u32(&mut bytes, 0);
        }
        assert!(parse_dictionary(&bytes, &mut 0, 2, 0..=10).is_err());
    }
}
