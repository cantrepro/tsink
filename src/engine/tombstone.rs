//! One commit point for deletions across both lanes. Shards are immutable
//! and named by slot and generation. A synchronized manifest is installed
//! only after all changed shards and their directory entries are durable.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use crate::engine::binio::{
    append_i64, append_u16, append_u32, append_u64, checksum32, read_i64, read_u16, read_u32,
    read_u32_at, read_u64,
};
use crate::engine::fs_utils::{
    create_dir_all_synced, remove_file_if_exists, rename_tmp, sync_dir, sync_parent_dir,
    write_tmp_and_sync,
};
use crate::engine::series::{
    decode_optional_series_value_family, encode_optional_series_value_family, read_key, write_key,
    SeriesId, SeriesKey, SeriesRegistry, SeriesValueFamily,
};
use crate::{Result, TsinkError};

mod legacy;

pub(crate) const TOMBSTONES_FILE_NAME: &str = "tombstones.bin";
const SHARDS: usize = 256;
const MAX_FILE: usize = 64 * 1024 * 1024;
const MANIFEST_LEN: usize = 8 + SHARDS * 8 + 4;
const MANIFEST_MAGIC: &[u8] = b"TSINKTM3";
const SHARD_MAGIC: &[u8] = b"TSINKTS3";
type Manifest = [u64; SHARDS];
type Identity = (SeriesKey, Option<SeriesValueFamily>);
pub(super) type Identities = HashMap<SeriesId, Identity>;

// An older database may only have a numeric ID left after physical
// reclamation. New deletes always preserve the key, even without a WAL.
#[derive(Default)]
struct Shard {
    ranges: TombstoneMap,
    keys: Identities,
}

pub(super) fn identities(registry: &SeriesRegistry, updates: &TombstoneMap) -> Identities {
    updates
        .keys()
        .filter_map(|&id| {
            Some((
                id,
                (
                    registry.decode_series_key(id)?,
                    registry.series_value_family(id),
                ),
            ))
        })
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
pub(crate) struct TombstoneRange {
    pub(crate) start: i64,
    pub(crate) end: i64,
}

pub(crate) type TombstoneMap = HashMap<SeriesId, Vec<TombstoneRange>>;

pub(crate) fn merge_tombstone_range(ranges: &mut Vec<TombstoneRange>, mut range: TombstoneRange) {
    let first = ranges.partition_point(|r| r.end < range.start);
    let end = ranges.partition_point(|r| r.start <= range.end);
    if first < end {
        range.start = range.start.min(ranges[first].start);
        range.end = range.end.max(ranges[end - 1].end);
    }
    ranges.splice(first..end, [range]);
}

pub(crate) fn timestamp_is_tombstoned(timestamp: i64, ranges: &[TombstoneRange]) -> bool {
    let idx = ranges.partition_point(|range| range.start <= timestamp);
    if idx == 0 {
        return false;
    }
    timestamp < ranges[idx - 1].end
}

pub(crate) fn interval_fully_tombstoned(
    start_inclusive: i64,
    end_inclusive: i64,
    ranges: &[TombstoneRange],
) -> bool {
    if start_inclusive > end_inclusive {
        return false;
    }

    let idx = ranges.partition_point(|range| range.start <= start_inclusive);
    if idx == 0 {
        return false;
    }

    ranges[idx - 1].end > end_inclusive
}

fn invalid(what: &str) -> TsinkError {
    TsinkError::DataCorruption(format!("invalid tombstone {what}"))
}

fn normalize_tombstone_map(map: &mut TombstoneMap) -> Result<()> {
    for (&id, ranges) in map.iter_mut() {
        if id == 0 || id == u64::MAX || ranges.iter().any(|r| r.start >= r.end) {
            return Err(invalid("series ID or range"));
        }
        ranges.sort_unstable_by_key(|r| r.start);
        let mut out = Vec::<TombstoneRange>::with_capacity(ranges.len());
        for r in ranges.drain(..) {
            match out.last_mut() {
                Some(last) if last.end >= r.start => last.end = last.end.max(r.end),
                _ => out.push(r),
            }
        }
        *ranges = out;
    }
    map.retain(|_, ranges| !ranges.is_empty());
    Ok(())
}

fn checked_len(n: u64) -> Result<usize> {
    usize::try_from(n).map_err(|_| invalid("length"))
}

fn read_bounded(path: &Path, max: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(|source| TsinkError::IoWithPath {
            path: path.into(),
            source,
        })?
        .take(max as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > max {
        return Err(invalid("file size"));
    }
    Ok(bytes)
}

fn shard_index(series_id: SeriesId) -> usize {
    (series_id % SHARDS as u64) as usize
}

fn shard_name(index: usize, generation: u64) -> String {
    format!("shard-{index:03}-{generation:016x}.bin")
}

fn shards(path: &Path) -> PathBuf {
    path.with_file_name("tombstones.bin.store").join("shards")
}

fn seal(bytes: &mut Vec<u8>) {
    let crc = checksum32(bytes);
    append_u32(bytes, crc);
}

fn check<'a>(bytes: &'a [u8], magic: &[u8]) -> Result<&'a [u8]> {
    if bytes.len() < magic.len() + 4 || !bytes.starts_with(magic) {
        return Err(invalid("header"));
    }
    let end = bytes.len() - 4;
    if checksum32(&bytes[..end]) != read_u32_at(bytes, end)? {
        return Err(invalid("checksum"));
    }
    Ok(&bytes[..end])
}

fn read_manifest(path: &Path) -> Result<Option<Manifest>> {
    if !path.try_exists()? {
        return Ok(None);
    }
    let bytes = read_bounded(path, MANIFEST_LEN)?;
    if bytes.len() != MANIFEST_LEN {
        return Err(invalid("manifest size"));
    }
    let body = check(&bytes, MANIFEST_MAGIC)?;
    let mut manifest = [0; SHARDS];
    let mut pos = 8;
    for generation in &mut manifest {
        *generation = read_u64(body, &mut pos)?;
    }
    Ok(Some(manifest))
}

fn publish(path: &Path, next: &Manifest) -> Result<()> {
    let mut bytes = Vec::with_capacity(MANIFEST_LEN);
    bytes.extend_from_slice(MANIFEST_MAGIC);
    for &generation in next {
        append_u64(&mut bytes, generation)
    }
    seal(&mut bytes);
    let tmp = write_tmp_and_sync(path, &bytes)?;
    #[cfg(test)]
    crate::engine::interruption::hit("delete.synced");
    if let Err(err) = rename_tmp(&tmp, path) {
        let _ = remove_file_if_exists(&tmp);
        return Err(err);
    }
    #[cfg(test)]
    crate::engine::interruption::hit("delete.renamed");
    sync_parent_dir(path).map_err(|err| TsinkError::CommitUncertain {
        path: path.into(),
        source: Box::new(err),
    })
}

fn read_shard(path: &Path, index: usize, generation: u64) -> Result<Shard> {
    if generation == 0 {
        return Ok(Shard::default());
    }
    let name = shards(path).join(shard_name(index, generation));
    let bytes = read_bounded(&name, MAX_FILE)?;
    decode_shard(&bytes, index, generation)
}

fn decode_shard(bytes: &[u8], index: usize, generation: u64) -> Result<Shard> {
    let body = check(bytes, SHARD_MAGIC)?;
    let mut p = 8;
    if read_u16(body, &mut p)? as usize != index
        || read_u16(body, &mut p)? != 0
        || read_u64(body, &mut p)? != generation
    {
        return Err(invalid("shard identity"));
    }
    let count = read_u32(body, &mut p)? as usize;
    if count == 0 || count > (body.len() - p) / 30 {
        return Err(invalid("series count"));
    }
    let mut shard = Shard::default();
    let mut last = 0;
    for _ in 0..count {
        let id = read_u64(body, &mut p)?;
        let n = read_u32(body, &mut p)? as usize;
        if id <= last
            || id == u64::MAX
            || shard_index(id) != index
            || n == 0
            || n > (body.len() - p) / 16
        {
            return Err(invalid("series entry"));
        }
        let tag = read_u16(body, &mut p)?;
        if tag != u16::MAX {
            let family = decode_optional_series_value_family(tag)?;
            let key = read_key(body, &mut p)?;
            shard.keys.insert(id, (key, family));
        }
        last = id;
        let mut ranges = Vec::with_capacity(n);
        let mut prior_end = None;
        for _ in 0..n {
            let start = read_i64(body, &mut p)?;
            let end = read_i64(body, &mut p)?;
            if start >= end || prior_end.is_some_and(|t| t >= start) {
                return Err(invalid("range ordering"));
            }
            ranges.push(TombstoneRange { start, end });
            prior_end = Some(end);
        }
        shard.ranges.insert(id, ranges);
    }
    if p != body.len() {
        return Err(invalid("shard trailing data"));
    }
    Ok(shard)
}

fn append_count(bytes: &mut Vec<u8>, n: usize) -> Result<()> {
    append_u32(
        bytes,
        u32::try_from(n).map_err(|_| invalid("too many entries"))?,
    );
    Ok(())
}

fn write_shard(path: &Path, index: usize, previous: u64, shard: Shard) -> Result<u64> {
    let map = shard.ranges;
    if map.is_empty() {
        return Ok(0);
    }
    let dir = shards(path);
    create_dir_all_synced(&dir)?;
    let mut generation = previous;
    let mut entries = map.into_iter().collect::<Vec<_>>();
    entries.sort_unstable_by_key(|(id, _)| *id);
    let mut bytes = Vec::new();
    bytes.extend_from_slice(SHARD_MAGIC);
    append_u16(&mut bytes, index as u16);
    append_u16(&mut bytes, 0);
    append_u64(&mut bytes, 0); // Filled with the exclusively reserved generation.
    append_count(&mut bytes, entries.len())?;
    for (id, ranges) in entries {
        append_u64(&mut bytes, id);
        append_count(&mut bytes, ranges.len())?;
        if let Some((key, family)) = shard.keys.get(&id) {
            append_u16(&mut bytes, encode_optional_series_value_family(*family));
            write_key(&mut bytes, &key.metric, &key.labels)?;
        } else {
            append_u16(&mut bytes, u16::MAX);
        }
        for r in ranges {
            append_i64(&mut bytes, r.start);
            append_i64(&mut bytes, r.end);
        }
        if bytes.len() > MAX_FILE - 4 {
            return Err(TsinkError::InvalidConfiguration(
                "deletion shard exceeds 64 MiB".into(),
            ));
        }
    }
    loop {
        generation = generation
            .checked_add(1)
            .ok_or_else(|| invalid("generation exhausted"))?;
        let file_path = dir.join(shard_name(index, generation));
        let mut file = match File::create_new(&file_path) {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(source) => {
                return Err(TsinkError::IoWithPath {
                    path: file_path,
                    source,
                })
            }
        };
        bytes[12..20].copy_from_slice(&generation.to_le_bytes());
        seal(&mut bytes);
        file.write_all(&bytes)?;
        file.sync_all()?;
        return Ok(generation);
    }
}

pub(crate) fn load_tombstones(path: &Path) -> Result<TombstoneMap> {
    load_shards(path, None)
}

fn load_shards(path: &Path, registry: Option<&SeriesRegistry>) -> Result<TombstoneMap> {
    let mut map = TombstoneMap::new();
    if let Some(manifest) = read_manifest(path)? {
        for (index, generation) in manifest.into_iter().enumerate() {
            let shard = read_shard(path, index, generation)?;
            if let Some(registry) = registry {
                for (id, (key, family)) in shard.keys {
                    registry.register_series_with_id(id, &key.metric, &key.labels)?;
                    if let Some(family) = family {
                        registry.record_series_value_family(id, family)?;
                    }
                }
            }
            map.extend(shard.ranges);
        }
    }
    Ok(map)
}

pub(crate) fn load_index(
    numeric: Option<&Path>,
    blob: Option<&Path>,
    registry: &SeriesRegistry,
) -> Result<TombstoneMap> {
    let Some(lane) = numeric.or(blob) else {
        return Ok(TombstoneMap::new());
    };
    let path = lane.join(TOMBSTONES_FILE_NAME);
    if path.try_exists()? {
        return load_shards(&path, Some(registry));
    }
    let mut result = TombstoneMap::new();
    for base in [numeric, blob].into_iter().flatten() {
        for (id, ranges) in legacy::load(base)? {
            result.entry(id).or_default().extend(ranges);
        }
    }
    normalize_tombstone_map(&mut result)?;
    Ok(result)
}

/// No worker can hold a live manifest during this startup cleanup.
pub(crate) fn initialize(
    path: &Path,
    initial: &TombstoneMap,
    registry: &SeriesRegistry,
) -> Result<()> {
    let Some(manifest) = read_manifest(path)? else {
        return commit(path, initial, identities(registry, initial), true);
    };
    sync_parent_dir(path)?;
    let dir = shards(path);
    if !dir.try_exists()? {
        return Ok(());
    }
    let mut changed = false;
    for entry in fs::read_dir(&dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        // Never remove anything outside this format's exact namespace.
        let Some((slot, hex)) = name
            .strip_prefix("shard-")
            .and_then(|n| n.strip_suffix(".bin"))
            .and_then(|n| n.split_once('-'))
        else {
            continue;
        };
        let (Ok(index), Ok(generation)) = (slot.parse::<usize>(), u64::from_str_radix(hex, 16))
        else {
            continue;
        };
        if index < SHARDS
            && name == shard_name(index, generation)
            && manifest[index] != generation
            && entry.file_type()?.is_file()
        {
            changed |= remove_file_if_exists(&entry.path())?;
        }
    }
    if changed {
        sync_dir(&dir)?
    }
    Ok(())
}

pub(super) fn persist_tombstone_updates(
    path: &Path,
    updates: &TombstoneMap,
    keys: Identities,
) -> Result<()> {
    if keys.len() != updates.len() {
        return Err(invalid("missing series definition"));
    }
    commit(path, updates, keys, false)
}

fn commit(path: &Path, updates: &TombstoneMap, mut keys: Identities, replace: bool) -> Result<()> {
    let mut updates = updates.clone();
    normalize_tombstone_map(&mut updates)?;
    if !replace && updates.is_empty() {
        return Ok(());
    }
    let prior = read_manifest(path)?;
    if prior.is_none() {
        if let Some(lane) = path.parent() {
            crate::engine::identity::check_missing(
                lane,
                crate::engine::identity::HAS_DELETIONS,
                path,
            )?;
        }
    }
    let prior = prior.unwrap_or([0; SHARDS]);
    let mut next = if replace { [0; SHARDS] } else { prior };
    let mut changes = BTreeMap::<usize, TombstoneMap>::new();
    for (id, ranges) in updates {
        changes
            .entry(shard_index(id))
            .or_default()
            .insert(id, ranges);
    }
    if let Some(parent) = path.parent() {
        create_dir_all_synced(parent)?;
    }
    let any = !changes.is_empty();
    for (index, delta) in changes {
        let mut shard = if replace {
            Shard::default()
        } else {
            read_shard(path, index, prior[index])?
        };
        for (id, ranges) in delta {
            if let Some(key) = keys.remove(&id) {
                shard.keys.insert(id, key);
            }
            shard.ranges.insert(id, ranges);
        }
        next[index] = write_shard(path, index, prior[index], shard)?;
    }
    let dir = shards(path);
    if any {
        sync_dir(&dir)?
    }
    publish(path, &next)?;
    // Old generations are unreachable. Cleanup failure cannot invalidate a
    // successful delete. Startup retries orphan removal after verifying the store.
    for (index, &generation) in prior.iter().enumerate() {
        if generation != 0 && generation != next[index] {
            if let Err(err) = remove_file_if_exists(&dir.join(shard_name(index, generation))) {
                tracing::warn!(error=%err,"could not reclaim old deletion shard");
            }
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn persist_tombstones(path: &Path, map: &TombstoneMap) -> Result<()> {
    commit(path, map, Identities::new(), true)
}
#[cfg(test)]
pub(crate) fn referenced_tombstone_shard_files(path: &Path) -> Result<Vec<Option<String>>> {
    Ok(read_manifest(path)?
        .unwrap_or([0; SHARDS])
        .into_iter()
        .enumerate()
        .map(|(index, generation)| (generation != 0).then(|| shard_name(index, generation)))
        .collect())
}
#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn persist_tombstones_returns_error_when_parent_sync_fails() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join(TOMBSTONES_FILE_NAME);
        let mut tombstones = TombstoneMap::new();
        tombstones.insert(7, vec![TombstoneRange { start: 10, end: 20 }]);

        create_dir_all_synced(&shards(&path)).unwrap();
        let _guard = crate::engine::fs_utils::fail_directory_sync_once(
            path.parent().unwrap().to_path_buf(),
            "injected parent directory sync failure",
        );
        let err = persist_tombstones(&path, &tombstones)
            .expect_err("parent directory sync failure must be surfaced");
        assert!(
            err.to_string()
                .contains("injected parent directory sync failure"),
            "unexpected error: {err:?}"
        );

        assert!(
            path.exists(),
            "persisted tombstones should remain for retry"
        );
        assert_eq!(load_tombstones(&path).unwrap(), tombstones);
    }

    #[test]
    fn persist_tombstone_updates_rewrites_only_changed_shards() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join(TOMBSTONES_FILE_NAME);
        let mut first = TombstoneMap::new();
        first.insert(1, vec![TombstoneRange { start: 10, end: 20 }]);
        commit(&path, &first, Identities::new(), false).unwrap();

        let shard_files_after_first = referenced_tombstone_shard_files(&path).unwrap();
        assert_eq!(
            shard_files_after_first.iter().flatten().count(),
            1,
            "first update should only materialize one shard"
        );

        let mut second = TombstoneMap::new();
        second.insert(2, vec![TombstoneRange { start: 30, end: 40 }]);
        commit(&path, &second, Identities::new(), false).unwrap();

        let shard_files_after_second = referenced_tombstone_shard_files(&path).unwrap();
        assert_eq!(
            shard_files_after_second.iter().flatten().count(),
            2,
            "second update should only add the newly touched shard"
        );
        assert_eq!(
            shard_files_after_second[shard_index(1)],
            shard_files_after_first[shard_index(1)],
            "untouched shard should not be rewritten"
        );
        assert_ne!(
            shard_files_after_second[shard_index(2)],
            shard_files_after_first[shard_index(2)],
            "changed shard should get a new file"
        );
        assert_eq!(
            load_tombstones(&path).unwrap(),
            HashMap::from([
                (1, vec![TombstoneRange { start: 10, end: 20 }]),
                (2, vec![TombstoneRange { start: 30, end: 40 }]),
            ])
        );
    }

    #[test]
    fn abandoned_generation_cannot_overwrite_committed_ranges() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join(TOMBSTONES_FILE_NAME);
        let first = HashMap::from([(1, vec![TombstoneRange { start: 1, end: 2 }])]);
        persist_tombstones(&file, &first).unwrap();
        let orphan = shards(&file).join(shard_name(1, 2));
        fs::write(&orphan, b"incomplete").unwrap();
        let second = HashMap::from([(1, vec![TombstoneRange { start: 1, end: 3 }])]);
        commit(&file, &second, Identities::new(), false).unwrap();
        assert_eq!(read_manifest(&file).unwrap().unwrap()[1], 3);
        assert_eq!(fs::read(&orphan).unwrap(), b"incomplete");
        initialize(&file, &second, &SeriesRegistry::new()).unwrap();
        assert!(!orphan.exists());
        assert_eq!(load_tombstones(&file).unwrap(), second);
    }

    #[test]
    fn shard_checks_limits_even_with_valid_checksum() {
        let mut bytes = SHARD_MAGIC.to_vec();
        append_u16(&mut bytes, 7);
        append_u16(&mut bytes, 0);
        append_u64(&mut bytes, 1);
        append_u32(&mut bytes, u32::MAX);
        seal(&mut bytes);
        assert!(decode_shard(&bytes, 7, 1).is_err());
        for end in 0..bytes.len() {
            assert!(decode_shard(&bytes[..end], 7, 1).is_err());
        }
    }
}
