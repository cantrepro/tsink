//! Sibling-directory publication for snapshots, restores and local upgrades.
//! Callers must own the source and destination trees. This protocol handles
//! interruptions and cooperating processes, not hostile directory mutations.

use super::*;
use crate::engine::fs_utils::{
    absolute_root, copy_dir_contents, copy_dir_if_exists, create_dir_all_synced, create_stage_dir,
    path_exists_no_follow, remove_path_if_exists_and_sync_parent, rename_new_path, sync_dir,
    sync_parent_dir,
};
use std::fs;

struct Stage {
    root: PathBuf,
    destination: PathBuf,
    published: bool,
}

fn require_new(path: &Path) -> Result<()> {
    if path.file_name().is_none() || path_exists_no_follow(path)? {
        return Err(TsinkError::InvalidConfiguration(format!(
            "expected a new destination directory at {}",
            path.display()
        )));
    }
    Ok(())
}

fn checked_destination(source: &Path, destination: &Path) -> Result<PathBuf> {
    let target = absolute_root(destination)?;
    require_new(&target)?;
    directory::check_new_root(&target)?;
    // A legacy source has no identity file for check_new_root to find.
    let source = source.canonicalize()?;
    if target.starts_with(&source) {
        return Err(TsinkError::InvalidConfiguration(format!(
            "destination is inside the source: {}",
            target.display()
        )));
    }
    let parent = target
        .parent()
        .ok_or_else(|| TsinkError::InvalidConfiguration("destination has no parent".into()))?;
    create_dir_all_synced(parent)?;
    if parent.canonicalize()? != parent {
        return Err(TsinkError::InvalidConfiguration(
            "destination parent changed during creation".into(),
        ));
    }
    Ok(target)
}

impl Stage {
    fn create(source: &Path, destination: &Path, purpose: &str) -> Result<Self> {
        let destination = checked_destination(source, destination)?;
        let root = create_stage_dir(&destination, purpose)?;
        Ok(Self {
            root,
            destination,
            published: false,
        })
    }

    fn publish(mut self) -> Result<()> {
        sync_dir(&self.root)?;
        require_new(&self.destination)?;
        rename_new_path(&self.root, &self.destination)?;
        self.published = true;
        #[cfg(test)]
        crate::engine::interruption::hit("snapshot.renamed");
        sync_parent_dir(&self.destination).map_err(|err| TsinkError::CommitUncertain {
            path: self.destination.clone(),
            source: Box::new(err),
        })
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        if !self.published {
            if let Err(err) = remove_path_if_exists_and_sync_parent(&self.root) {
                tracing::warn!(error=%err,path=%self.root.display(),"failed to remove incomplete copy");
            }
        }
    }
}

impl ChunkStorage {
    /// Freeze admission and both maintenance paths through the copy. WAL
    /// stores use the synchronized replay boundary. Unlogged stores need
    /// to flush all active partitions first, before taking the compaction gate.
    pub fn snapshot(&self, destination: &Path) -> Result<()> {
        self.ensure_open()?;
        let source = self
            .persisted
            .numeric_lane_path
            .as_deref()
            .or(self.persisted.blob_lane_path.as_deref())
            .and_then(Path::parent)
            .ok_or_else(|| {
                TsinkError::InvalidConfiguration("snapshot requires persistent storage".into())
            })?;
        let stage = Stage::create(source, destination, "snapshot")?;
        {
            let _drain = self.drain_writers_and_maintenance()?;
            self.ensure_open()?;
            self.sync_tombstones()?;
            let wal = self.persisted.wal.as_ref();
            if let Some(wal) = wal {
                wal.sync()?;
            } else {
                self.flush_pipeline_once()?;
            }
            let _compaction = self.compaction_gate();
            for (path, lane) in [
                (&self.persisted.numeric_lane_path, NUMERIC_LANE_ROOT),
                (&self.persisted.blob_lane_path, BLOB_LANE_ROOT),
            ] {
                if let Some(path) = path {
                    copy_dir_if_exists(path, &stage.root.join(lane))?;
                }
            }
            #[cfg(test)]
            self.invoke_snapshot_pre_wal_copy_hook();
            #[cfg(test)]
            crate::engine::interruption::hit("snapshot.lanes");
            if let Some(wal) = wal {
                let path = wal.path();
                let dir = path.parent().ok_or_else(|| {
                    TsinkError::InvalidConfiguration("missing log directory".into())
                })?;
                copy_dir_if_exists(dir, &stage.root.join(WAL_DIR_NAME))?;
            }
            // A registry checkpoint on the source can lag new series.
            self.catalog
                .registry
                .read()
                .persist_to_path(&stage.root.join(SERIES_INDEX_FILE_NAME))?;
            directory::write_identity(
                &stage.root,
                self.runtime.timestamp_precision,
                wal.is_some(),
            )?;
            if let Some((_, flags)) = directory::identity(source)? {
                directory::check_copy_flags(&stage.root, flags)?;
            }
        }
        // Verification reads only the staging copy. Let the application
        // resume writing while it runs.
        #[cfg(test)]
        crate::engine::interruption::hit("snapshot.copied");
        validate_copy(&stage.root, self.runtime.timestamp_precision)?;
        #[cfg(test)]
        crate::engine::interruption::hit("snapshot.verified");
        stage.publish()
    }
}

pub(crate) fn migrate(
    source: &Path,
    destination: &Path,
    precision: TimestampPrecision,
) -> Result<()> {
    let source = absolute_root(source)?;
    let source = source.as_path();
    if !fs::symlink_metadata(source)?.is_dir() {
        return Err(TsinkError::InvalidConfiguration(format!(
            "expected a legacy directory at {}",
            source.display()
        )));
    }
    if directory::identity(source)?.is_some() {
        return Err(TsinkError::InvalidConfiguration(
            "this database already has a current format marker".into(),
        ));
    }
    // Original installations have a lock file. An offline copy may omit it.
    // Do not create a lock, clear a staged file or repair an index in the source.
    let lock_path = source.join(process_lock::DATA_PATH_LOCK_FILE_NAME);
    let lock = path_exists_no_follow(&lock_path)?
        .then(|| DataPathProcessLock::existing(source))
        .transpose()?;
    if !directory::check_legacy(source)? {
        return Err(TsinkError::UnsupportedFormat(format!(
            "empty legacy database at {}",
            source.display()
        )));
    }
    check_legacy_catalog(source)?;
    let stage = Stage::create(source, destination, "upgrade")?;
    copy_dir_contents(source, &stage.root)?;
    compare_legacy_files(source, &stage.root)?;
    if lock.is_none() && path_exists_no_follow(&lock_path)? {
        return Err(TsinkError::DatabaseLocked(source.to_path_buf()));
    }
    drop(lock);
    if !directory::check_legacy(&stage.root)? {
        return Err(TsinkError::DataCorruption(
            "missing legacy database contents".into(),
        ));
    }
    for lane in [NUMERIC_LANE_ROOT, BLOB_LANE_ROOT] {
        for root in crate::engine::segment::list_segment_dirs(stage.root.join(lane))? {
            crate::engine::segment::legacy::upgrade(&root)?;
        }
    }
    // The old JSON catalog is only an acceleration index. Derive the new
    // cache from the checked files in the private copy.
    crate::engine::fs_utils::remove_file_if_exists(&stage.root.join("series_index.catalog.json"))?;
    directory::write_identity(&stage.root, precision, false)?;
    validate_copy(&stage.root, precision)?;
    stage.publish()
}

// The optional 0.10 catalog can lag new segments. If a listed segment
// is absent, only the old writer or a known-good backup can distinguish
// intentional retirement from an incomplete copy.
fn check_legacy_catalog(source: &Path) -> Result<()> {
    #[derive(serde::Deserialize)]
    struct Catalog {
        version: u32,
        segments: Vec<Entry>,
    }
    #[derive(serde::Deserialize)]
    struct Entry {
        lane: String,
        level: u8,
        segment_id: u64,
    }

    let path = source.join("series_index.catalog.json");
    if !path.try_exists()? {
        return Ok(());
    }
    let bytes = crate::engine::binio::read_metadata(fs::File::open(&path)?, &path)?;
    let catalog: Catalog = serde_json::from_slice(&bytes).map_err(|err| {
        TsinkError::DataCorruption(format!("invalid legacy catalog {} ({err})", path.display()))
    })?;
    if !matches!(catalog.version, 1 | 2) {
        return Err(TsinkError::UnsupportedFormat(format!(
            "legacy catalog version {}",
            catalog.version
        )));
    }
    for entry in catalog.segments {
        let lane = match entry.lane.as_str() {
            "numeric" => NUMERIC_LANE_ROOT,
            "blob" => BLOB_LANE_ROOT,
            _ => {
                return Err(TsinkError::UnsupportedFormat(
                    "unknown legacy catalog lane".into(),
                ))
            }
        };
        let segment = crate::engine::segment::SegmentLayout::new(
            source.join(lane),
            entry.level,
            entry.segment_id,
        );
        if !segment.root.try_exists()? {
            return Err(TsinkError::DataCorruption(format!(
                "legacy catalog references missing segment {}",
                segment.root.display()
            )));
        }
    }
    Ok(())
}

/// Check a byte-identical backup before updating any historical headers.
/// This pass also detects source changes when importing a copy without a lock.
fn compare_legacy_files(source: &Path, destination: &Path) -> Result<()> {
    use std::io::Read;
    let mut dirs = vec![(source.to_owned(), destination.to_owned())];
    let mut original = vec![0; 64 * 1024];
    let mut copied = vec![0; original.len()];
    while let Some((from, to)) = dirs.pop() {
        for entry in fs::read_dir(&from)? {
            let entry = entry?;
            let name = entry.file_name();
            if from == source && name == process_lock::DATA_PATH_LOCK_FILE_NAME {
                continue;
            }
            let out = to.join(name);
            let kind = entry.file_type()?;
            if kind.is_dir() {
                dirs.push((entry.path(), out));
                continue;
            }
            let changed = || {
                TsinkError::DataCorruption(format!(
                    "inconsistent legacy copy of {}",
                    entry.path().display()
                ))
            };
            if !kind.is_file() {
                return Err(changed());
            }
            let mut a = fs::File::open(entry.path())?;
            let mut b = fs::File::open(out)?;
            loop {
                let n = a.read(&mut original)?;
                if n == 0 {
                    if b.read(&mut copied)? != 0 {
                        return Err(changed());
                    }
                    break;
                }
                b.read_exact(&mut copied[..n])?;
                if original[..n] != copied[..n] {
                    return Err(changed());
                }
            }
        }
    }
    Ok(())
}

pub(super) fn restore(source: &Path, destination: &Path) -> Result<()> {
    let source = absolute_root(source)?;
    let source = source.as_path();
    if !fs::symlink_metadata(source)?.is_dir() {
        return Err(TsinkError::InvalidConfiguration(format!(
            "expected a snapshot directory at {}",
            source.display()
        )));
    }
    let _lock = DataPathProcessLock::existing(source)?;
    directory::check_tree(source)?;
    let (precision, _) = directory::identity(source)?.ok_or_else(|| {
        TsinkError::UnsupportedFormat(format!("missing snapshot identity in {}", source.display()))
    })?;
    let stage = Stage::create(source, destination, "restore")?;
    copy_dir_contents(source, &stage.root)?;
    drop(_lock);
    validate_copy(&stage.root, precision)?;
    stage.publish()
}

/// Only open a private copy. Replay, validation, index repair and checkpoint
/// writes must never modify the backup.
fn validate_copy(path: &Path, precision: TimestampPrecision) -> Result<()> {
    let durability = if path.join(WAL_DIR_NAME).is_dir() {
        crate::Durability::Sync
    } else {
        crate::Durability::NoWal
    };
    let config = Config::new()
        .with_durability(durability)
        .with_timestamp_precision(precision)
        .with_data_path(path);
    let db = bootstrap::open(config, false)?;
    let ids = db.catalog.registry.read().all_series_ids();
    for id in ids {
        let key = db
            .catalog
            .registry
            .read()
            .decode_series_key(id)
            .ok_or_else(|| {
                TsinkError::DataCorruption(format!("missing series {id} while validating backup"))
            })?;
        let mut options = crate::QueryOptions::new(i64::MIN, i64::MAX);
        options.labels = key.labels;
        for point in db.query_iter(&key.metric, options)? {
            point?;
        }
    }
    // All staged state was synchronized before validation. Do not flush or
    // compact the copy on shutdown, which would replace verified files with
    // unverified outputs and retire the log we just validated.
    db.start_close_transition()?;
    db.finish_close_transition(Ok(()))?;
    drop(db);
    fs::OpenOptions::new()
        .write(true)
        .open(path.join(process_lock::DATA_PATH_LOCK_FILE_NAME))?
        .sync_all()?;
    Ok(())
}
