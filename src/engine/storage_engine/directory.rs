//! Ownership and format checks for a local database directory.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use super::{
    DataPathProcessLock, BLOB_LANE_ROOT, NUMERIC_LANE_ROOT, SERIES_INDEX_FILE_NAME, WAL_DIR_NAME,
};
use crate::engine::fs_utils::{
    canonical_counter, path_exists_no_follow, tmp_target, write_file_atomically_and_sync_parent,
};
use crate::{Config, Result, TimestampPrecision, TsinkError};

pub(super) use crate::engine::identity::{identity, IDENTITY};
use crate::engine::identity::{HAS_DELETIONS, HAS_INVENTORY, HAS_LOG, MAGIC, SIZE, VERSION};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CreationPolicy {
    CreateOrOpen,
    ExistingOnly,
}

impl CreationPolicy {
    pub(super) fn lock(self, path: &Path) -> Result<DataPathProcessLock> {
        match self {
            Self::CreateOrOpen => DataPathProcessLock::acquire(path),
            Self::ExistingOnly => DataPathProcessLock::existing(path),
        }
    }
}

fn precision_code(precision: TimestampPrecision) -> u8 {
    match precision {
        TimestampPrecision::Seconds => 0,
        TimestampPrecision::Milliseconds => 1,
        TimestampPrecision::Microseconds => 2,
        TimestampPrecision::Nanoseconds => 3,
    }
}

fn unsupported(path: &Path, why: &str) -> TsinkError {
    TsinkError::UnsupportedFormat(format!("{} ({why})", path.display()))
}

fn read_identity(root: &Path, precision: TimestampPrecision) -> Result<Option<u8>> {
    let Some((stored, flags)) = identity(root)? else {
        return Ok(None);
    };
    if stored != precision {
        return Err(TsinkError::InvalidConfiguration(format!(
            "database timestamp precision differs from requested {precision:?}"
        )));
    }
    Ok(Some(flags))
}

pub(super) fn check_copy_flags(root: &Path, expected: u8) -> Result<()> {
    let required = expected & (HAS_INVENTORY | HAS_DELETIONS);
    if identity(root)?.is_none_or(|(_, flags)| flags & required != required) {
        return Err(TsinkError::DataCorruption(format!(
            "incomplete snapshot in {}",
            root.display()
        )));
    }
    Ok(())
}

pub(super) fn write_identity(
    root: &Path,
    precision: TimestampPrecision,
    has_log: bool,
) -> Result<()> {
    let mut bytes = [0; SIZE];
    bytes[..4].copy_from_slice(MAGIC);
    bytes[4..6].copy_from_slice(&VERSION.to_le_bytes());
    bytes[6] = precision_code(precision);
    bytes[7] = if has_log { HAS_LOG } else { 0 };
    if [NUMERIC_LANE_ROOT, BLOB_LANE_ROOT].iter().all(|lane| {
        root.join(lane)
            .join(crate::engine::segment::set::FILE_NAME)
            .is_file()
    }) {
        bytes[7] |= HAS_INVENTORY;
    }
    if root
        .join(NUMERIC_LANE_ROOT)
        .join(crate::engine::tombstone::TOMBSTONES_FILE_NAME)
        .is_file()
    {
        bytes[7] |= HAS_DELETIONS;
    }
    let crc = crc32fast::hash(&bytes[..8]);
    bytes[8..].copy_from_slice(&crc.to_le_bytes());
    write_file_atomically_and_sync_parent(&root.join(IDENTITY), &bytes)
}

fn check_file(entry: &fs::DirEntry) -> Result<()> {
    if !entry.file_type()?.is_file() {
        return Err(unsupported(&entry.path(), "expected an ordinary file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if entry.metadata()?.nlink() > 1 {
            return Err(unsupported(&entry.path(), "hard-linked file"));
        }
    }
    Ok(())
}

/// Do not follow links into another database while opening, copying, or removing files.
/// Exclusive ownership of the directory by the application is required throughout use.
pub(super) fn check_tree(root: &Path) -> Result<()> {
    let mut dirs = vec![(root.to_path_buf(), 0)];
    while let Some((dir, depth)) = dirs.pop() {
        if depth > 8 {
            return Err(unsupported(&dir, "unexpected nesting in database"));
        }
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                dirs.push((entry.path(), depth + 1));
            } else {
                check_file(&entry)?;
            }
        }
    }
    Ok(())
}

fn check_root(root: &Path) -> Result<bool> {
    match fs::symlink_metadata(root) {
        Ok(meta) if meta.is_dir() => Ok(true),
        Ok(meta) if meta.is_symlink() => Err(unsupported(root, "symlink database root")),
        Ok(_) => Err(TsinkError::IoWithPath {
            path: root.into(),
            source: io::Error::new(io::ErrorKind::NotADirectory, "expected database directory"),
        }),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err.into()),
    }
}

/// A child store would write files outside the parent's locking protocol.
/// Check the resolved path before creating even an empty directory.
pub(super) fn check_new_root(root: &Path) -> Result<()> {
    if root
        .ancestors()
        .skip(1)
        .any(|dir| dir.join(IDENTITY).is_file())
    {
        return Err(TsinkError::InvalidConfiguration(format!(
            "path is inside a database: {}",
            root.display()
        )));
    }
    Ok(())
}

/// Check identity before creating a lock in a possibly unrelated directory. Recheck
/// under the lock because another opener might have won a race to initialize it.
pub(super) fn preflight(config: &Config, policy: CreationPolicy) -> Result<()> {
    let Some(root) = config.data_path() else {
        return Ok(());
    };
    if !check_root(root)? {
        if policy == CreationPolicy::ExistingOnly {
            return Err(TsinkError::IoWithPath {
                path: root.into(),
                source: io::Error::new(io::ErrorKind::NotFound, "missing database directory"),
            });
        }
        return check_new_root(root);
    }
    let lock = root.join(super::process_lock::DATA_PATH_LOCK_FILE_NAME);
    if path_exists_no_follow(&lock)? && !fs::symlink_metadata(&lock)?.is_file() {
        return Err(unsupported(&lock, "invalid lock file"));
    }
    if read_identity(root, config.timestamp_precision)?.is_none() {
        check_uninitialized(root, policy)?;
        check_new_root(root)?;
    }
    Ok(())
}

/// An interrupted first open can leave only the lock and a staged identity.
/// Never interpret a partial database or an unrelated directory as empty.
fn check_uninitialized(root: &Path, policy: CreationPolicy) -> Result<()> {
    let mut unrecognized = None;
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().unwrap_or_default();
        if name == super::process_lock::DATA_PATH_LOCK_FILE_NAME
            || tmp_target(name) == Some(IDENTITY)
        {
            check_file(&entry)?;
            continue;
        }
        if name == "series_index.catalog"
            || (entry.file_type()?.is_dir()
                && matches!(name, NUMERIC_LANE_ROOT | BLOB_LANE_ROOT)
                && entry
                    .path()
                    .join(crate::engine::segment::set::FILE_NAME)
                    .try_exists()?)
        {
            return Err(TsinkError::DataCorruption(format!(
                "missing database identity in {}",
                root.display()
            )));
        }
        unrecognized = Some(entry.path());
    }
    if let Some(path) = unrecognized {
        return Err(unsupported(&path, "cannot initialize a nonempty directory"));
    }
    if policy == CreationPolicy::ExistingOnly {
        return Err(unsupported(root, "missing database identity"));
    }
    Ok(())
}

fn check_segment_layout(root: &Path) -> Result<Vec<PathBuf>> {
    let mut stale = Vec::new();
    for lane in [NUMERIC_LANE_ROOT, BLOB_LANE_ROOT] {
        let levels = root.join(lane).join("segments");
        if !path_exists_no_follow(&levels)? {
            continue;
        }
        for level in fs::read_dir(levels)? {
            let level = level?;
            if !matches!(level.file_name().to_str(), Some("L0" | "L1" | "L2"))
                || !level.file_type()?.is_dir()
            {
                return Err(unsupported(&level.path(), "unknown segment level"));
            }
            for segment in fs::read_dir(level.path())? {
                let segment = segment?;
                let name = segment.file_name();
                let name = name.to_string_lossy();
                let staging = has_counter_suffix(&name, ".tmp-seg-");
                if !segment.file_type()?.is_dir() || !(has_counter_suffix(&name, "seg-") || staging)
                {
                    return Err(unsupported(&segment.path(), "unexpected segment entry"));
                }
                let temporary = crate::engine::segment::check_segment_files(&segment.path())?;
                if staging {
                    stale.push(segment.path());
                } else {
                    stale.extend(temporary);
                }
            }
        }
    }
    Ok(stale)
}

fn root_target(target: &str) -> bool {
    matches!(
        target,
        IDENTITY | SERIES_INDEX_FILE_NAME | "series_index.catalog"
    )
}

fn collect_temporary_files(
    dir: &Path,
    known: impl Fn(&str) -> bool,
    stale: &mut Vec<PathBuf>,
) -> Result<()> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_file()
            && entry
                .file_name()
                .to_str()
                .and_then(tmp_target)
                .is_some_and(&known)
        {
            stale.push(entry.path());
        }
    }
    Ok(())
}

pub(super) fn validate_locked(config: &Config, policy: CreationPolicy) -> Result<Vec<PathBuf>> {
    let mut stale = Vec::new();
    let Some(path) = config.data_path() else {
        return Ok(stale);
    };
    let flags = read_identity(path, config.timestamp_precision)?;
    if flags.is_none() {
        // Identify a new directory before creating WAL files so an interrupted
        // first open is recognizable even if it left an empty log.
        check_uninitialized(path, policy)?;
        write_identity(path, config.timestamp_precision, false)?;
    } else {
        check_tree(path)?;
        stale = check_segment_layout(path)?;
    }
    if flags.is_some_and(|flags| flags & HAS_DELETIONS != 0) {
        let file = path
            .join(NUMERIC_LANE_ROOT)
            .join(crate::engine::tombstone::TOMBSTONES_FILE_NAME);
        if !file.is_file() {
            return Err(TsinkError::DataCorruption(format!(
                "missing deletion manifest {}",
                file.display()
            )));
        }
    }
    if flags.is_some_and(|flags| flags & HAS_INVENTORY != 0) {
        for lane in [NUMERIC_LANE_ROOT, BLOB_LANE_ROOT] {
            let set = path.join(lane).join(crate::engine::segment::set::FILE_NAME);
            if !set.is_file() {
                return Err(TsinkError::DataCorruption(format!(
                    "missing segment inventory {}",
                    set.display()
                )));
            }
        }
    }
    crate::engine::wal::check_directory(
        &path.join(WAL_DIR_NAME),
        flags.is_some_and(|flags| flags & HAS_LOG != 0),
        config.wal_enabled(),
    )?;
    collect_temporary_files(path, root_target, &mut stale)?;
    for lane in [NUMERIC_LANE_ROOT, BLOB_LANE_ROOT] {
        collect_temporary_files(
            &path.join(lane),
            |name| {
                name == crate::engine::segment::set::FILE_NAME
                    || (lane == NUMERIC_LANE_ROOT
                        && name == crate::engine::tombstone::TOMBSTONES_FILE_NAME)
            },
            &mut stale,
        )?;
    }
    collect_temporary_files(
        &path.join(crate::engine::series::REGISTRY_INCREMENTAL_DIR_NAME),
        crate::engine::series::SeriesRegistry::is_incremental_segment,
        &mut stale,
    )?;
    Ok(stale)
}

pub(super) fn record_identity(config: &Config) -> Result<()> {
    if let Some(root) = config.data_path() {
        // validate_locked has already identified even a newly created store.
        // Recovery can upgrade its flags but must never recreate a lost identity.
        let previous = read_identity(root, config.timestamp_precision)?.ok_or_else(|| {
            TsinkError::DataCorruption(format!("lost database identity in {}", root.display()))
        })?;
        let logged = config.wal_enabled() || previous & HAS_LOG != 0;
        if previous != (u8::from(logged) | HAS_INVENTORY | HAS_DELETIONS) {
            write_identity(root, config.timestamp_precision, logged)?;
        }
    }
    Ok(())
}

fn has_counter_suffix(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix).is_some_and(canonical_counter)
}

/// Identification and replay must both succeed before removing scratch
/// paths. The process lock is still held and no workers have started.
pub(super) fn clean_staging(stale: Vec<PathBuf>) -> Result<()> {
    for path in stale {
        crate::engine::fs_utils::remove_path_if_exists_and_sync_parent(&path)?;
    }
    Ok(())
}
