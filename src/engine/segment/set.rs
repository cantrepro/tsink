//! Durable evidence of the segments that must be present in a lane.
//!
//! The compaction gate serializes changes. A complete output may precede
//! this file on disk (interrupted flush or compaction). Such roots are
//! verified and merged on open, never inferred to be garbage. Only entries
//! explicitly marked retired can be removed. No filenames come from disk.

pub(in crate::engine) mod edit;

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use super::{
    list_segment_dirs, load_segment_index, retire_segment, segment_location, SegmentLayout,
};
use crate::engine::binio::{
    append_u16, append_u32, append_u64, checksum32, read_array, read_u16, read_u32_at, read_u64,
    read_u8,
};
use crate::engine::fs_utils::{
    create_dir_all_synced, path_exists_no_follow, sync_dir, write_file_atomically_and_sync_parent,
};
use crate::{Result, TsinkError};

pub(in crate::engine) const FILE_NAME: &str = "segments.current";
const MAGIC: [u8; 4] = *b"TSLS";
const VERSION: u16 = 1;
const ENTRY_LEN: usize = 20;
const OVERHEAD: usize = 12;
const MAX_ENTRIES: usize = 1_000_000;

#[derive(Clone, Copy, PartialEq, Eq)]
struct Record {
    hash: u64,
    retired: bool,
}

type Key = (u8, u64);
type Inventory = BTreeMap<Key, Record>;

fn path(base: &Path, key: Key) -> PathBuf {
    SegmentLayout::new(base, key.0, key.1).root
}

fn identify(base: &Path, root: &Path) -> Result<(Key, u64)> {
    let key = segment_location(root)?;
    if path(base, key) != root {
        return Err(TsinkError::DataCorruption(format!(
            "misplaced segment {}",
            root.display()
        )));
    }
    Ok((key, super::read_segment_manifest(root)?.content_hash))
}

fn read(base: &Path) -> Result<Option<Inventory>> {
    let file = base.join(FILE_NAME);
    let input = match File::open(&file) {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            crate::engine::identity::check_missing(
                base,
                crate::engine::identity::HAS_INVENTORY,
                &file,
            )?;
            return Ok(None);
        }
        Err(source) => return Err(TsinkError::IoWithPath { path: file, source }),
    };
    let mut bytes = Vec::new();
    input.take((MAX_LEN + 1) as u64).read_to_end(&mut bytes)?;
    decode_inventory(&bytes, &file).map(Some)
}

const MAX_LEN: usize = OVERHEAD + MAX_ENTRIES * ENTRY_LEN;
fn decode_inventory(bytes: &[u8], file: &Path) -> Result<Inventory> {
    let invalid =
        || TsinkError::DataCorruption(format!("invalid segment inventory {}", file.display()));
    if !(OVERHEAD..=MAX_LEN).contains(&bytes.len())
        || !(bytes.len() - OVERHEAD).is_multiple_of(ENTRY_LEN)
    {
        return Err(invalid());
    }
    let end = bytes.len() - 4;
    if checksum32(&bytes[..end]) != read_u32_at(bytes, end)? {
        return Err(invalid());
    }
    let mut pos = 0;
    if read_array::<4>(bytes, &mut pos)? != MAGIC
        || read_u16(bytes, &mut pos)? != VERSION
        || read_u16(bytes, &mut pos)? != 0
    {
        return Err(TsinkError::UnsupportedFormat(file.display().to_string()));
    }
    let mut set = Inventory::new();
    while pos < end {
        let level = read_u8(bytes, &mut pos)?;
        let state = read_u8(bytes, &mut pos)?;
        let reserved = read_u16(bytes, &mut pos)?;
        let id = read_u64(bytes, &mut pos)?;
        let hash = read_u64(bytes, &mut pos)?;
        if level > 2
            || state > 1
            || reserved != 0
            || id == u64::MAX
            || set
                .insert(
                    (level, id),
                    Record {
                        hash,
                        retired: state == 1,
                    },
                )
                .is_some()
        {
            return Err(invalid());
        }
    }
    Ok(set)
}

fn encode(set: &Inventory) -> Result<Vec<u8>> {
    if set.len() > MAX_ENTRIES {
        return Err(TsinkError::InvalidConfiguration(
            "segment inventory exceeds one million entries per lane".into(),
        ));
    }
    let mut bytes = Vec::with_capacity(OVERHEAD + set.len() * ENTRY_LEN);
    bytes.extend_from_slice(&MAGIC);
    append_u16(&mut bytes, VERSION);
    append_u16(&mut bytes, 0);
    for (&(level, id), record) in set {
        bytes.push(level);
        bytes.push(u8::from(record.retired));
        append_u16(&mut bytes, 0);
        append_u64(&mut bytes, id);
        append_u64(&mut bytes, record.hash);
    }
    let checksum = checksum32(&bytes);
    append_u32(&mut bytes, checksum);
    Ok(bytes)
}

fn write(base: &Path, set: &Inventory) -> Result<()> {
    let bytes = encode(set)?;
    create_dir_all_synced(base)?;
    write_file_atomically_and_sync_parent(&base.join(FILE_NAME), &bytes)
}

fn check(base: &Path, set: &Inventory) -> Result<Vec<PathBuf>> {
    let mut retired = Vec::new();
    for (&key, record) in set {
        let root = path(base, key);
        if !path_exists_no_follow(&root)? {
            if record.retired {
                continue;
            }
            return Err(TsinkError::DataCorruption(format!(
                "missing committed segment {}",
                root.display()
            )));
        }
        if identify(base, &root)?.1 != record.hash {
            return Err(TsinkError::DataCorruption(format!(
                "segment manifest changed at {}",
                root.display()
            )));
        }
        if record.retired {
            retired.push(root)
        }
    }
    Ok(retired)
}

/// Startup must exclude retired inputs from its view without removing
/// anything until both lanes, deletion metadata and replay have succeeded.
pub(in crate::engine) fn pending_retirements(base: &Path) -> Result<Vec<PathBuf>> {
    match read(base)? {
        Some(set) => check(base, &set),
        None => Ok(Vec::new()),
    }
}

/// Runtime refresh validates the replacement before finishing interrupted removal.
pub(in crate::engine) fn recover(base: &Path) -> Result<()> {
    let Some(set) = read(base)? else {
        return Ok(());
    };
    recover_inventory(base, &set)
}

/// Called under the compaction gate before planning a new pass. A clean
/// pass need not reread L2 manifests.
pub(in crate::engine) fn finish_retirements(base: &Path) -> Result<()> {
    let Some(set) = read(base)? else {
        return Ok(());
    };
    for (&key, record) in &set {
        if record.retired && path_exists_no_follow(&path(base, key))? {
            return recover_inventory(base, &set);
        }
    }
    Ok(())
}

fn recover_inventory(base: &Path, set: &Inventory) -> Result<()> {
    let retired = check(base, set)?;
    if !retired.is_empty() {
        for (&key, entry) in set {
            if !entry.retired {
                load_segment_index(path(base, key))?;
            }
        }
        sync_dir(base)?;
        for root in retired {
            retire_segment(&root)?;
        }
    }
    Ok(())
}

/// Record only a fully validated startup view, including verified outputs
/// left by an interrupted publication.
pub(in crate::engine) fn initialize(base: &Path) -> Result<()> {
    let prior = read(base)?;
    if let Some(set) = prior
        .as_ref()
        .filter(|set| set.values().any(|entry| entry.retired))
    {
        recover_inventory(base, set)?;
    }
    let mut set = Inventory::new();
    for root in list_segment_dirs(base)? {
        let (key, hash) = identify(base, &root)?;
        set.insert(
            key,
            Record {
                hash,
                retired: false,
            },
        );
    }
    if prior.as_ref() != Some(&set) {
        write(base, &set)?;
    }
    Ok(())
}

/// Commit a root change before reclaiming inputs or truncating their WAL.
/// The caller already verified new outputs and holds the compaction gate.
pub(in crate::engine) fn publish(
    base: &Path,
    added: &[PathBuf],
    removed: &[PathBuf],
) -> Result<()> {
    if added.is_empty() && removed.is_empty() {
        return Ok(());
    }
    let set = updated(base, added, removed, false)?;
    write(base, &set)
}

fn updated(base: &Path, added: &[PathBuf], removed: &[PathBuf], staged: bool) -> Result<Inventory> {
    let mut set = read(base)?.unwrap_or_default();
    // Do not erase evidence for any incomplete cleanup. The next open
    // will retry it only after verifying the surviving replacement set.
    let mut finished = Vec::new();
    for (&key, record) in &set {
        if record.retired && !path_exists_no_follow(&path(base, key))? {
            finished.push(key)
        }
    }
    for key in finished {
        set.remove(&key);
    }
    for root in added {
        let (key, hash) = if staged {
            let key = segment_location(root)?;
            let staged_root = edit::staging(root)?;
            if path(base, key) != *root || path_exists_no_follow(root)? {
                return Err(TsinkError::DataCorruption(
                    "invalid edit destination".into(),
                ));
            }
            (key, super::read_segment_manifest(staged_root)?.content_hash)
        } else {
            identify(base, root)?
        };
        let record = Record {
            hash,
            retired: false,
        };
        if set
            .insert(key, record)
            .is_some_and(|earlier| earlier != record)
        {
            return Err(TsinkError::DataCorruption(format!(
                "segment identity reused: {}",
                root.display()
            )));
        }
    }
    for root in removed {
        let (key, hash) = identify(base, root)?;
        if added.contains(root) || set.get(&key).is_some_and(|entry| entry.hash != hash) {
            return Err(TsinkError::DataCorruption(format!(
                "invalid retirement: {}",
                root.display()
            )));
        }
        set.insert(
            key,
            Record {
                hash,
                retired: true,
            },
        );
    }
    Ok(set)
}

/// Rollback is restricted to the new outputs of this operation. A failed
/// validation can leave a bad manifest, so derive the key from the path.
pub(in crate::engine) fn rollback(root: &Path) -> Result<()> {
    let key = segment_location(root)?;
    let base = root
        .ancestors()
        .nth(3)
        .ok_or_else(|| TsinkError::DataCorruption("missing segment base".into()))?;
    if read(base)?.is_some_and(|set| set.contains_key(&key)) {
        return Err(TsinkError::DataCorruption(format!(
            "refusing to roll back inventoried segment {}",
            root.display()
        )));
    }
    retire_segment(root)
}
