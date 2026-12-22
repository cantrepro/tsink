//! Read-only support for the 0.10 JSON and fixed-integer bincode stores.
//! Decode lengths against actual bytes. Never join a path from the manifest.

use super::{
    checked_len, normalize_tombstone_map, read_bounded, shard_index, shard_name, TombstoneMap,
    TombstoneRange, MAX_FILE, SHARDS,
};
use crate::engine::binio::{read_bytes, read_i64, read_u16, read_u64, read_u8};
use crate::{Result, TsinkError};
use serde::Deserialize;
use std::path::Path;

#[derive(Deserialize)]
struct Snapshot {
    version: u16,
    entries: Vec<Entry>,
}

#[derive(Deserialize)]
struct Entry {
    series_id: u64,
    ranges: Vec<TombstoneRange>,
}

fn invalid() -> TsinkError {
    TsinkError::DataCorruption("invalid legacy tombstone store".into())
}

pub(super) fn load(lane: &Path) -> Result<TombstoneMap> {
    let file = lane.join("tombstones.json");
    let shards = lane.join("tombstones.json.store").join("shards");
    if !file.try_exists()? {
        // Unpublished generations and a lost manifest are indistinguishable.
        // Guessing either way could hide valid data or revive deleted points.
        if shards.try_exists()? && std::fs::read_dir(shards)?.next().transpose()?.is_some() {
            return Err(TsinkError::DataCorruption(format!(
                "missing legacy deletion manifest {}",
                file.display()
            )));
        }
        return Ok(TombstoneMap::new());
    }
    let bytes = read_bounded(&file, MAX_FILE)?;
    let mut result = TombstoneMap::new();
    if bytes.starts_with(b"TSINKTM2") {
        for (index, entry) in decode_manifest(&bytes)?.into_iter().enumerate() {
            if let Some(generation) = entry {
                let path = shards.join(shard_name(index, generation));
                decode_shard(&read_bounded(&path, MAX_FILE)?, index, &mut result)?;
            }
        }
    } else {
        let snapshot: Snapshot = serde_json::from_slice(&bytes).map_err(TsinkError::decode)?;
        if snapshot.version != 1 {
            return Err(invalid());
        }
        for entry in snapshot.entries {
            if entry.series_id == 0 || entry.ranges.is_empty() {
                return Err(invalid());
            }
            result
                .entry(entry.series_id)
                .or_default()
                .extend(entry.ranges);
        }
    }
    normalize_tombstone_map(&mut result)?;
    Ok(result)
}

fn decode_manifest(bytes: &[u8]) -> Result<[Option<u64>; SHARDS]> {
    let mut p = 8;
    if read_u16(bytes, &mut p)? != 2
        || read_u16(bytes, &mut p)? as usize != SHARDS
        || read_u64(bytes, &mut p)? != SHARDS as u64
    {
        return Err(invalid());
    }
    let mut result = [None; SHARDS];
    for (index, item) in result.iter_mut().enumerate() {
        match read_u8(bytes, &mut p)? {
            0 => continue,
            1 => {}
            _ => return Err(invalid()),
        }
        let len = checked_len(read_u64(bytes, &mut p)?)?;
        let name =
            std::str::from_utf8(read_bytes(bytes, &mut p, len)?).map_err(TsinkError::decode)?;
        let generation = name
            .strip_prefix(&format!("shard-{index:03}-"))
            .and_then(|n| n.strip_suffix(".bin"))
            .and_then(|hex| u64::from_str_radix(hex, 16).ok())
            .ok_or_else(invalid)?;
        if name != shard_name(index, generation) {
            return Err(invalid());
        }
        *item = Some(generation);
    }
    if p != bytes.len() {
        return Err(invalid());
    }
    Ok(result)
}

fn decode_shard(bytes: &[u8], index: usize, result: &mut TombstoneMap) -> Result<()> {
    let mut p = 8;
    if !bytes.starts_with(b"TSINKTS2") || read_u16(bytes, &mut p)? != 2 {
        return Err(invalid());
    }
    let count = checked_len(read_u64(bytes, &mut p)?)?;
    if count == 0 || count > (bytes.len() - p) / 32 {
        return Err(invalid());
    }
    for _ in 0..count {
        let id = read_u64(bytes, &mut p)?;
        let n = checked_len(read_u64(bytes, &mut p)?)?;
        if n == 0
            || n > (bytes.len() - p) / 16
            || id == 0
            || shard_index(id) != index
            || result.contains_key(&id)
        {
            return Err(invalid());
        }
        let ranges = result.entry(id).or_default();
        for _ in 0..n {
            ranges.push(TombstoneRange {
                start: read_i64(bytes, &mut p)?,
                end: read_i64(bytes, &mut p)?,
            });
        }
    }
    if p != bytes.len() {
        return Err(invalid());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::binio::{append_i64, append_u16, append_u64};

    fn manifest(name: &str) -> Vec<u8> {
        let mut b = b"TSINKTM2".to_vec();
        append_u16(&mut b, 2);
        append_u16(&mut b, SHARDS as u16);
        append_u64(&mut b, SHARDS as u64);
        b.extend([0, 1]);
        append_u64(&mut b, name.len() as u64);
        b.extend_from_slice(name.as_bytes());
        b.extend([0; SHARDS - 2]);
        b
    }

    #[test]
    fn legacy_paths_and_counts_are_checked_before_access() {
        for name in [
            "../private",
            "/unrelated",
            "shard-001-0000000000000001.bin/../x",
            "shard-002-0000000000000001.bin",
        ] {
            assert!(decode_manifest(&manifest(name)).is_err());
        }
        let mut header = b"TSINKTS2".to_vec();
        append_u16(&mut header, 2);
        append_u64(&mut header, u64::MAX);
        assert!(decode_shard(&header, 1, &mut TombstoneMap::new()).is_err());
    }

    #[test]
    fn legacy_shards_load_without_overwriting_originals() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("tombstones.json.store/shards");
        std::fs::create_dir_all(&base).unwrap();
        let name = shard_name(1, 2);
        std::fs::write(dir.path().join("tombstones.json"), manifest(&name)).unwrap();
        let mut bytes = b"TSINKTS2".to_vec();
        append_u16(&mut bytes, 2);
        for n in [1, 1, 1] {
            append_u64(&mut bytes, n)
        }
        append_i64(&mut bytes, 1);
        append_i64(&mut bytes, 2);
        std::fs::write(base.join(&name), &bytes).unwrap();
        assert_eq!(
            load(dir.path()).unwrap()[&1],
            [TombstoneRange { start: 1, end: 2 }]
        );
        assert_eq!(std::fs::read(base.join(name)).unwrap(), bytes);
    }
}
