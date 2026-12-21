//! Ownership and compatibility checks for a local database directory.

use std::fs;
use std::io::{self, Read};
use std::path::Path;

use super::{BLOB_LANE_ROOT, NUMERIC_LANE_ROOT, SERIES_INDEX_FILE_NAME, WAL_DIR_NAME};
use crate::engine::fs_utils::{path_exists_no_follow, write_file_atomically_and_sync_parent};
use crate::engine::segment::list_segment_dirs;
use crate::engine::wal::{parse_segment_file_name, read_published_highwater};
use crate::{Config, Result, TimestampPrecision, TsinkError};

pub(super) const IDENTITY: &str = "tsink.meta";
const MAGIC: &[u8; 4] = b"TSDB";
const VERSION: u16 = 1;
const SIZE: usize = 12;
const HAS_LOG: u8 = 1;
const HAS_INVENTORY: u8 = 2;
const HAS_DELETIONS: u8 = 4;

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

pub(super) fn identity(root: &Path) -> Result<Option<(TimestampPrecision, u8)>> {
    let path = root.join(IDENTITY);
    if !path_exists_no_follow(&path)? {
        return Ok(None);
    }
    let metadata = fs::symlink_metadata(&path)?;
    if !metadata.is_file() || metadata.len() != SIZE as u64 {
        return Err(TsinkError::DataCorruption(format!(
            "invalid database identity at {}",
            path.display()
        )));
    }
    let mut bytes = [0; SIZE];
    fs::File::open(&path)?.read_exact(&mut bytes)?;
    if &bytes[..4] != MAGIC || bytes[8..] != crc32fast::hash(&bytes[..8]).to_le_bytes() {
        return Err(TsinkError::DataCorruption(format!(
            "invalid database identity or checksum at {}",
            path.display()
        )));
    }
    let version = u16::from_le_bytes([bytes[4], bytes[5]]);
    if version != VERSION
        || bytes[7] & !(HAS_LOG | HAS_INVENTORY | HAS_DELETIONS) != 0
        || bytes[6] > 3
    {
        return Err(unsupported(
            &path,
            &format!(
                "directory version {version}, precision {}, flags {}",
                bytes[6], bytes[7]
            ),
        ));
    }
    let precision = match bytes[6] {
        0 => TimestampPrecision::Seconds,
        1 => TimestampPrecision::Milliseconds,
        2 => TimestampPrecision::Microseconds,
        _ => TimestampPrecision::Nanoseconds,
    };
    Ok(Some((precision, bytes[7])))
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
            let kind = entry.file_type()?;
            if kind.is_dir() {
                dirs.push((entry.path(), depth + 1));
            } else if !kind.is_file() {
                return Err(unsupported(
                    &entry.path(),
                    "expected an ordinary file or directory",
                ));
            } else {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if entry.metadata()?.nlink() > 1 {
                        return Err(unsupported(&entry.path(), "hard-linked file"));
                    }
                }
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

/// Check identity before creating a lock in a possibly unrelated directory. Recheck
/// under the lock because another opener might have won a race to initialize it.
pub(super) fn preflight(config: &Config) -> Result<()> {
    let Some(root) = config.data_path() else {
        return Ok(());
    };
    if !check_root(root)? {
        return Ok(());
    }
    let lock = root.join(super::process_lock::DATA_PATH_LOCK_FILE_NAME);
    if path_exists_no_follow(&lock)? && !fs::symlink_metadata(&lock)?.is_file() {
        return Err(unsupported(&lock, "invalid lock file"));
    }
    if read_identity(root, config.timestamp_precision)?.is_none() && check_legacy(root)? {
        return Err(TsinkError::MigrationRequired(root.to_path_buf()));
    }
    Ok(())
}

/// Returns true for an existing database and false for a new directory.
pub(super) fn check_legacy(root: &Path) -> Result<bool> {
    // These databases predate the directory marker. Only recognize the dedicated
    // local layout. In particular a partition directory must not look like an
    // empty store, even if it has a perfectly good metadata file.
    let mut has_contents = false;
    let mut identified = false;
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let file_type = entry.file_type()?;
        match name.to_str().unwrap_or_default() {
            super::process_lock::DATA_PATH_LOCK_FILE_NAME if file_type.is_file() => continue,
            NUMERIC_LANE_ROOT | BLOB_LANE_ROOT | WAL_DIR_NAME | "series_index.delta.d"
                if file_type.is_dir() => {}
            SERIES_INDEX_FILE_NAME | "series_index.delta.bin" | "series_index.catalog.json"
                if file_type.is_file() => {}
            name if name.starts_with(".series_index.")
                && name.contains(".tmp-")
                && file_type.is_file() =>
            {
                continue
            }
            name if name.starts_with(".tsink.meta.tmp-") && file_type.is_file() => continue,
            _ => return Err(unsupported(&entry.path(), "unrecognized database contents")),
        }
        has_contents = true;
    }
    if !has_contents {
        return Ok(false);
    }
    check_tree(root)?;
    check_segment_layout(root)?;
    for lane in [NUMERIC_LANE_ROOT, BLOB_LANE_ROOT] {
        for file in [
            crate::engine::tombstone::TOMBSTONES_FILE_NAME,
            crate::engine::segment::set::FILE_NAME,
        ] {
            if root.join(lane).join(file).try_exists()? {
                return Err(TsinkError::DataCorruption(format!(
                    "missing current identity in {}",
                    root.display()
                )));
            }
        }
    }
    crate::engine::wal::reject_unidentified_current_log(&root.join(WAL_DIR_NAME))?;
    for lane in [NUMERIC_LANE_ROOT, BLOB_LANE_ROOT] {
        for dir in list_segment_dirs(root.join(lane))? {
            if let Err(err) = crate::engine::segment::legacy::check(&dir) {
                return Err(match err {
                    TsinkError::DataCorruption(msg) => {
                        TsinkError::DataCorruption(format!("{}: {msg}", dir.display()))
                    }
                    other => other,
                });
            }
            identified = true;
        }
    }
    let index = root.join(SERIES_INDEX_FILE_NAME);
    let logged = check_log(root)?;
    if !identified && !logged && index.is_file() {
        // An index header alone could be the last surviving fragment of
        // a much larger database. Accept only a valid empty registry here.
        identified = crate::engine::series::SeriesRegistry::load_persisted_state(&index)?
            .is_some_and(|r| r.registry.is_empty());
    }
    if !logged && !identified {
        return Err(unsupported(
            root,
            "missing identity and no recognized storage files",
        ));
    }
    Ok(true)
}

fn check_log(root: &Path) -> Result<bool> {
    let wal = root.join(WAL_DIR_NAME);
    if !path_exists_no_follow(&wal)? {
        return Ok(false);
    }
    let mut identified = read_published_highwater(&wal.join("wal.published"))?.is_some();
    let mut ids = std::collections::BTreeSet::new();
    for entry in fs::read_dir(&wal)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !entry.file_type()?.is_file() {
            return Err(unsupported(&entry.path(), "unexpected directory in WAL"));
        }
        if matches!(name.as_ref(), "wal.published" | "wal.published.tmp") {
            continue;
        }
        let id = if name == "wal.log" {
            0
        } else {
            parse_segment_file_name(&name)
                .ok_or_else(|| unsupported(&entry.path(), "unrecognized log file"))?
        };
        if !ids.insert(id) {
            return Err(unsupported(&entry.path(), "duplicate log segment ID"));
        }
        if !identified && entry.metadata()?.len() >= 4 {
            let mut header = [0; 4];
            fs::File::open(entry.path())?.read_exact(&mut header)?;
            identified = &header == b"TSFR";
        }
    }
    Ok(identified)
}

fn check_segment_layout(root: &Path) -> Result<()> {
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
                if !segment.file_type()?.is_dir()
                    || !(has_counter_suffix(&name, "seg-")
                        || has_counter_suffix(&name, ".tmp-seg-"))
                {
                    return Err(unsupported(&segment.path(), "unexpected segment entry"));
                }
            }
        }
    }
    Ok(())
}

pub(super) fn validate_locked(config: &Config) -> Result<()> {
    let Some(path) = config.data_path() else {
        return Ok(());
    };
    let flags = read_identity(path, config.timestamp_precision)?;
    if flags.is_none() {
        // Identify a new directory before creating WAL files so an interrupted
        // first open is recognizable even if it left an empty log.
        if check_legacy(path)? {
            return Err(TsinkError::MigrationRequired(path.into()));
        }
        write_identity(path, config.timestamp_precision, false)?;
    } else {
        check_tree(path)?;
        check_segment_layout(path)?;
        check_log(path)?;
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
    let log = path.join(WAL_DIR_NAME);
    if flags.is_some_and(|value| value & HAS_LOG != 0) && !log.join("wal.published").is_file() {
        return Err(TsinkError::DataCorruption(format!(
            "missing WAL commit marker in {}",
            log.display()
        )));
    }
    if !config.wal_enabled() && log.is_dir() {
        crate::engine::wal::require_empty_log(&log)?;
        for entry in fs::read_dir(log)? {
            let entry = entry?;
            if entry.path().extension().is_some_and(|ext| ext == "log")
                && entry.metadata()?.len() != 0
            {
                return Err(TsinkError::InvalidConfiguration(
                    "database has an outstanding log. Open with synchronized durability \
                     and close cleanly before disabling it"
                        .into(),
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn record_identity(config: &Config) -> Result<()> {
    if let Some(root) = config.data_path() {
        let previous = read_identity(root, config.timestamp_precision)?;
        let logged = config.wal_enabled() || previous.is_some_and(|flags| flags & HAS_LOG != 0);
        if previous != Some(u8::from(logged) | HAS_INVENTORY | HAS_DELETIONS) {
            write_identity(root, config.timestamp_precision, logged)?;
        }
    }
    Ok(())
}

fn has_counter_suffix(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix)
        .is_some_and(|hex| hex.len() == 16 && hex.bytes().all(|c| c.is_ascii_hexdigit()))
}

/// Reclaim only scratch paths generated by this format. Called after identity
/// checks and successful replay, before any background thread can create one.
pub(super) fn clean_staging(root: &Path) -> Result<()> {
    use crate::engine::fs_utils::remove_path_if_exists_and_sync_parent;
    for lane in [NUMERIC_LANE_ROOT, BLOB_LANE_ROOT] {
        for level in 0..=2 {
            let parent = root.join(lane).join("segments").join(format!("L{level}"));
            if !parent.try_exists()? {
                continue;
            }
            for entry in fs::read_dir(parent)? {
                let entry = entry?;
                if !has_counter_suffix(&entry.file_name().to_string_lossy(), ".tmp-seg-") {
                    continue;
                }
                for file in fs::read_dir(entry.path())? {
                    let file = file?;
                    let name = file.file_name();
                    let name = name.to_string_lossy();
                    let known = [
                        "manifest.bin",
                        "series.bin",
                        "postings.bin",
                        "chunks.bin",
                        "chunk_index.bin",
                    ];
                    if !file.file_type()?.is_file()
                        || !known.iter().any(|&expected| {
                            name == expected || name.starts_with(&format!(".{expected}.tmp-"))
                        })
                    {
                        return Err(unsupported(&file.path(), "unknown staging content"));
                    }
                }
                remove_path_if_exists_and_sync_parent(&entry.path())?;
            }
        }
        let prefix = format!(
            ".tmp-tsink-{}-{lane}-",
            super::maintenance::POST_FLUSH_REWRITE_STAGE_PURPOSE
        );
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            if entry.file_type()?.is_dir()
                && has_counter_suffix(&entry.file_name().to_string_lossy(), &prefix)
            {
                // Only a segments/ tree can ever be created by a rewrite.
                for child in fs::read_dir(entry.path())? {
                    let child = child?;
                    if child.file_name() != "segments" || !child.file_type()?.is_dir() {
                        return Err(unsupported(
                            &child.path(),
                            "unknown retention staging content",
                        ));
                    }
                }
                remove_path_if_exists_and_sync_parent(&entry.path())?;
            }
        }
    }
    Ok(())
}
