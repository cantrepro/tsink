//! Durable evidence of the segments that must be present in a lane.
//!
//! The compaction gate serializes changes. A complete output may precede
//! this file on disk (interrupted flush or compaction). Such roots are
//! verified and merged on open, never inferred to be garbage. Only entries
//! explicitly marked retired can be removed. No filenames come from disk.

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
    let manifest = root.join("manifest.bin");
    let mut bytes = Vec::new();
    File::open(&manifest)
        .map_err(|source| TsinkError::IoWithPath {
            path: manifest,
            source,
        })?
        .take((super::format::MANIFEST_LEN + 1) as u64)
        .read_to_end(&mut bytes)?;
    let parsed = super::format::parse_manifest(&bytes)?;
    if key != (parsed.level, parsed.segment_id) {
        return Err(TsinkError::DataCorruption(format!(
            "mismatched manifest {}",
            root.display()
        )));
    }
    Ok((key, super::format::hash64(&bytes)))
}

fn read(base: &Path) -> Result<Option<Inventory>> {
    let file = base.join(FILE_NAME);
    let input = match File::open(&file) {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => return Err(TsinkError::IoWithPath { path: file, source }),
    };
    let invalid =
        || TsinkError::DataCorruption(format!("invalid segment inventory {}", file.display()));
    const MAX_LEN: usize = OVERHEAD + MAX_ENTRIES * ENTRY_LEN;
    let mut bytes = Vec::new();
    input.take((MAX_LEN + 1) as u64).read_to_end(&mut bytes)?;
    if !(OVERHEAD..=MAX_LEN).contains(&bytes.len())
        || !(bytes.len() - OVERHEAD).is_multiple_of(ENTRY_LEN)
    {
        return Err(invalid());
    }
    let end = bytes.len() - 4;
    if checksum32(&bytes[..end]) != read_u32_at(&bytes, end)? {
        return Err(invalid());
    }
    let mut pos = 0;
    if read_array::<4>(&bytes, &mut pos)? != MAGIC
        || read_u16(&bytes, &mut pos)? != VERSION
        || read_u16(&bytes, &mut pos)? != 0
    {
        return Err(TsinkError::UnsupportedFormat(file.display().to_string()));
    }
    let mut set = Inventory::new();
    while pos < end {
        let level = read_u8(&bytes, &mut pos)?;
        let state = read_u8(&bytes, &mut pos)?;
        let reserved = read_u16(&bytes, &mut pos)?;
        let id = read_u64(&bytes, &mut pos)?;
        let hash = read_u64(&bytes, &mut pos)?;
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
    Ok(Some(set))
}

fn write(base: &Path, set: &Inventory) -> Result<()> {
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

/// Validate the entire replacement before finishing any interrupted removal.
/// This also synchronizes a marker whose previous owner died after rename.
pub(in crate::engine) fn recover(base: &Path) -> Result<()> {
    let Some(set) = read(base)? else {
        return Ok(());
    };
    recover_inventory(base, &set)
}

/// Called under the compaction gate before planning a new pass or scanning
/// the on-disk view after an error. A clean pass need not reread L2 manifests.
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
/// left by an interrupted publication or a compatible legacy installation.
pub(in crate::engine) fn initialize(base: &Path) -> Result<()> {
    let prior = read(base)?;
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
        let (key, hash) = identify(base, root)?;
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
    write(base, &set)
}

/// Rollback is restricted to the new outputs of this operation. A failed
/// validation can leave a bad manifest, so derive the key from the path.
pub(in crate::engine) fn rollback(root: &Path) -> Result<()> {
    let key = segment_location(root)?;
    let base = root
        .ancestors()
        .nth(3)
        .ok_or_else(|| TsinkError::DataCorruption("missing segment base".into()))?;
    if let Some(mut set) = read(base)? {
        if set.remove(&key).is_some() {
            write(base, &set)?
        }
    }
    retire_segment(root)
}
