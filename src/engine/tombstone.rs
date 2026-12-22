//! One commit point for deletions across both lanes. Shards are immutable
//! and named by slot and generation. A synchronized manifest is installed
//! only after all changed shards and their directory entries are durable.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};

use crate::engine::binio::{append_u32, append_u64, checksum32, read_u32_at, read_u64};
use crate::engine::fs_utils::{
    create_dir_all_synced, remove_file_if_exists, rename_tmp, sync_dir, sync_parent_dir,
    write_tmp_and_sync,
};
use crate::engine::series::{SeriesId, SeriesKey, SeriesRegistry, SeriesValueFamily};
use crate::{Result, TsinkError};

mod shard;

pub(crate) const TOMBSTONES_FILE_NAME: &str = "tombstones.bin";
const SHARDS: usize = 256;
const MANIFEST_LEN: usize = 8 + SHARDS * 8 + 4;
const MANIFEST_MAGIC: &[u8] = b"TSINKTM3";
type Manifest = [u64; SHARDS];
type Identity = (SeriesKey, Option<SeriesValueFamily>);
pub(super) type Identities = HashMap<SeriesId, Identity>;

// A deletion must keep its series key even after the last segment is retired.
type Record = (Identity, Vec<TombstoneRange>);
type Changes = BTreeMap<SeriesId, Record>;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
        if let Some(lane) = path.parent() {
            crate::engine::identity::check_missing(
                lane,
                crate::engine::identity::HAS_DELETIONS,
                path,
            )?;
        }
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

pub(crate) fn load_tombstones(path: &Path) -> Result<TombstoneMap> {
    load_shards(path, None)
}

pub(super) fn load_shards(path: &Path, registry: Option<&SeriesRegistry>) -> Result<TombstoneMap> {
    let mut map = TombstoneMap::new();
    if let Some(manifest) = read_manifest(path)? {
        for (index, generation) in manifest.into_iter().enumerate() {
            shard::visit(path, index, generation, |id, ((key, family), ranges)| {
                if let Some(registry) = registry {
                    registry.register_series_with_id(id, &key.metric, &key.labels)?;
                    if let Some(family) = family {
                        registry.record_series_value_family(id, family)?;
                    }
                }
                map.insert(id, ranges);
                Ok(())
            })?;
        }
    }
    Ok(map)
}

/// No worker can hold a live manifest during this startup cleanup.
pub(crate) fn initialize(path: &Path) -> Result<()> {
    let Some(manifest) = read_manifest(path)? else {
        if let Some(parent) = path.parent() {
            create_dir_all_synced(parent)?;
        }
        return publish(path, &[0; SHARDS]);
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
    mut keys: Identities,
) -> Result<()> {
    let mut updates = updates.clone();
    normalize_tombstone_map(&mut updates)?;
    if updates.is_empty() {
        return Ok(());
    }
    let prior = read_manifest(path)?.unwrap_or([0; SHARDS]);
    let mut next = prior;
    let mut changes = BTreeMap::<usize, Changes>::new();
    for (id, ranges) in updates {
        let key = keys
            .remove(&id)
            .ok_or_else(|| invalid("missing series definition"))?;
        changes
            .entry(shard_index(id))
            .or_default()
            .insert(id, (key, ranges));
    }
    for (index, delta) in changes {
        next[index] = shard::rewrite(path, index, prior[index], delta)?;
    }
    let dir = shards(path);
    sync_dir(&dir)?;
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

    fn persist_tombstones(path: &Path, map: &TombstoneMap) -> Result<()> {
        let registry = SeriesRegistry::new();
        for &id in map.keys() {
            registry.register_series_with_id(id, &format!("counter_{id}"), &[])?;
        }
        persist_tombstone_updates(path, map, identities(&registry, map))
    }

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
        persist_tombstones(&path, &first).unwrap();

        let shard_files_after_first = referenced_tombstone_shard_files(&path).unwrap();
        assert_eq!(
            shard_files_after_first.iter().flatten().count(),
            1,
            "first update should only materialize one shard"
        );

        let mut second = TombstoneMap::new();
        second.insert(2, vec![TombstoneRange { start: 30, end: 40 }]);
        persist_tombstones(&path, &second).unwrap();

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
    fn shard_merge_inserts_replaces_and_keeps_records_in_id_order() -> Result<()> {
        let dir = TempDir::new()?;
        let file = dir.path().join(TOMBSTONES_FILE_NAME);
        // All IDs map to slot 1. Carry a large unchanged record through
        // several buffered reads while changing the records around it.
        let ranges = (0..2048)
            .map(|i| TombstoneRange {
                start: i * 2,
                end: i * 2 + 1,
            })
            .collect::<Vec<_>>();
        let single = vec![TombstoneRange { start: -2, end: 1 }];
        let mut expected =
            HashMap::from([(257, ranges), (769, single.clone()), (1281, single.clone())]);
        persist_tombstones(&file, &expected)?;
        let changes = HashMap::from([
            (1, single.clone()),
            (513, single.clone()),
            (769, vec![TombstoneRange { start: -2, end: 20 }]),
            (1537, single),
        ]);
        persist_tombstones(&file, &changes)?;
        expected.extend(changes);
        assert_eq!(load_tombstones(&file)?, expected);
        let bytes = fs::read(shards(&file).join(shard_name(1, 2)))?;
        let body = check(&bytes, b"TSINKTS3")?;
        assert_eq!(read_u32_at(body, 20)?, 6);
        Ok(())
    }

    #[test]
    fn bad_trailer_aborts_publication_even_when_replacing_the_damaged_record() -> Result<()> {
        let dir = TempDir::new()?;
        let file = dir.path().join(TOMBSTONES_FILE_NAME);
        let before = HashMap::from([(2, vec![TombstoneRange { start: 1, end: 2 }])]);
        persist_tombstones(&file, &before)?;
        let manifest = fs::read(&file)?;
        let path = shards(&file).join(shard_name(2, 1));
        let original = fs::read(&path)?;
        let mut damaged = original.clone();
        *damaged.last_mut().unwrap() ^= 1;
        fs::write(&path, &damaged)?;
        let updated = vec![TombstoneRange { start: 0, end: 5 }];
        let changes = HashMap::from([(1, updated.clone()), (2, updated)]);
        assert!(matches!(
            persist_tombstones(&file, &changes),
            Err(TsinkError::DataCorruption(_))
        ));
        assert_eq!(fs::read(&file)?, manifest);
        assert_eq!(fs::read(&path)?, damaged);
        assert!(!shards(&file).join(shard_name(2, 2)).exists());
        fs::write(path, original)?;
        initialize(&file)?;
        assert_eq!(load_tombstones(&file)?, before);
        assert!(!shards(&file).join(shard_name(1, 1)).exists());
        Ok(())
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
        persist_tombstones(&file, &second).unwrap();
        assert_eq!(read_manifest(&file).unwrap().unwrap()[1], 3);
        assert_eq!(fs::read(&orphan).unwrap(), b"incomplete");
        initialize(&file).unwrap();
        assert!(!orphan.exists());
        assert_eq!(load_tombstones(&file).unwrap(), second);
    }
}
