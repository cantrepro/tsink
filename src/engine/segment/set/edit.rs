//! An edit can both remove old values and introduce new values across lanes.
//! Ordinary segment discovery must never see half of it. Stage complete
//! segments privately, then replace the numeric inventory with a single
//! checksummed pair of inventories. From that rename onwards recovery can
//! finish the edit idempotently. The numeric inventory is restored last.
//! No input may be reclaimed while the pair is installed.

use super::*;
use crate::engine::fs_utils::{
    remove_file_if_exists, remove_path_if_exists_and_sync_parent, rename_and_sync_parents,
    rename_tmp, write_tmp_and_sync,
};
use crate::engine::segment::{check_segment_files, IndexedSegment};

const PAIR: &[u8; 4] = b"TSE1";
const HEADER: usize = 8;
const MAX_PAIR: usize = HEADER + 2 * MAX_LEN + 4;

pub(in crate::engine) fn staging(root: &Path) -> Result<PathBuf> {
    let (_, id) = segment_location(root)?;
    Ok(root.with_file_name(format!(".tmp-seg-{id:016x}")))
}

pub(in crate::engine) fn discard(root: &Path) -> Result<()> {
    let tmp = staging(root)?;
    if path_exists_no_follow(&tmp)? {
        check_segment_files(&tmp)?;
        remove_path_if_exists_and_sync_parent(&tmp)?;
    }
    Ok(())
}

fn invalid() -> TsinkError {
    TsinkError::DataCorruption("incomplete or damaged edit inventory".into())
}

fn pair(numeric: &Inventory, blob: &Inventory) -> Result<Vec<u8>> {
    let first = encode(numeric)?;
    let second = encode(blob)?;
    let mut bytes = Vec::with_capacity(HEADER + first.len() + second.len() + 4);
    bytes.extend_from_slice(PAIR);
    bytes.extend_from_slice(&(first.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&first);
    bytes.extend_from_slice(&second);
    let crc = checksum32(&bytes);
    bytes.extend_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}

fn decode(bytes: &[u8], file: &Path) -> Result<[Inventory; 2]> {
    if !(HEADER + 2 * OVERHEAD + 4..=MAX_PAIR).contains(&bytes.len()) || !bytes.starts_with(PAIR) {
        return Err(invalid());
    }
    let end = bytes.len() - 4;
    let n = read_u32_at(bytes, 4)? as usize;
    if checksum32(&bytes[..end]) != read_u32_at(bytes, end)? || n > end - HEADER {
        return Err(invalid());
    }
    let (numeric, blob) = bytes[HEADER..end].split_at(n);
    Ok([
        decode_inventory(numeric, file)?,
        decode_inventory(blob, file)?,
    ])
}

fn finish(
    numeric: &Path,
    blob: &Path,
    inventories: &[Inventory; 2],
    staged: &[PathBuf],
) -> Result<()> {
    // Make the recovery decision durable before exposing any new root.
    sync_dir(numeric)?;
    #[cfg(test)]
    crate::engine::interruption::hit("edit.committed");
    for root in staged {
        rename_and_sync_parents(&staging(root)?, root)?;
        #[cfg(test)]
        crate::engine::interruption::hit("edit.promoted");
    }
    write(blob, &inventories[1])?;
    #[cfg(test)]
    crate::engine::interruption::hit("edit.blob");
    write(numeric, &inventories[0])?;
    #[cfg(test)]
    crate::engine::interruption::hit("edit.installed");
    Ok(())
}

/// Called with the process lock before startup inventories or scratch
/// directories are reconciled. Never interpret a damaged pair as an empty set.
pub(in crate::engine) fn recover(numeric: &Path, blob: &Path) -> Result<()> {
    let marker = numeric.join(FILE_NAME);
    if !path_exists_no_follow(&marker)? {
        return Ok(());
    }
    let mut input = File::open(&marker)?;
    let mut prefix = [0; 4];
    crate::engine::binio::read_exact(&mut input, &mut prefix)?;
    if &prefix != PAIR {
        return Ok(());
    }
    let mut bytes = prefix.to_vec();
    input.take(MAX_PAIR as u64 + 1).read_to_end(&mut bytes)?;
    let inventories = decode(&bytes, &marker)?;
    let mut staged = Vec::new();
    for (base, set) in [numeric, blob].into_iter().zip(&inventories) {
        // Validate both lanes before promoting an output. A crash just
        // after a rename can also leave its parent sync outstanding.
        let mut dirs = std::collections::BTreeSet::new();
        for (&key, record) in set {
            let root = path(base, key);
            let source = if path_exists_no_follow(&root)? {
                root.clone()
            } else if record.retired {
                continue;
            } else {
                let tmp = staging(&root)?;
                if !path_exists_no_follow(&tmp)? {
                    return Err(invalid());
                }
                staged.push(root.clone());
                tmp
            };
            let segment = load_segment_index(&source)?;
            if segment.manifest.content_hash != record.hash {
                return Err(invalid());
            }
            dirs.insert(root.parent().unwrap().to_owned());
        }
        for dir in dirs {
            sync_dir(&dir)?;
        }
    }
    finish(numeric, blob, &inventories, &staged)
}

/// Any failure *after* the rename leaves recovery owning the staged files.
/// The caller must fence further writes and leave both inventories intact.
pub(in crate::engine) fn publish(
    numeric: &Path,
    blob: &Path,
    added: &[PathBuf],
    removed: &[PathBuf],
    validate: impl FnOnce(&[IndexedSegment]) -> Result<()>,
) -> Result<Vec<IndexedSegment>> {
    let mut outputs = Vec::with_capacity(added.len());
    for root in added {
        let mut segment = load_segment_index(staging(root)?)?;
        segment.root.clone_from(root);
        outputs.push(segment);
    }
    validate(&outputs)?;
    let lane = |base: &Path| {
        let within = |roots: &[PathBuf]| {
            roots
                .iter()
                .filter(|r| r.starts_with(base))
                .cloned()
                .collect::<Vec<_>>()
        };
        updated(base, &within(added), &within(removed), true)
    };
    let inventories = [lane(numeric)?, lane(blob)?];
    let marker = numeric.join(FILE_NAME);
    let tmp = write_tmp_and_sync(&marker, &pair(&inventories[0], &inventories[1])?)?;
    #[cfg(test)]
    crate::engine::interruption::hit("edit.staged");
    if let Err(error) = rename_tmp(&tmp, &marker) {
        let _ = remove_file_if_exists(&tmp);
        return Err(error);
    }
    #[cfg(test)]
    crate::engine::interruption::hit("edit.renamed");
    finish(numeric, blob, &inventories, added).map_err(|err| TsinkError::CommitUncertain {
        path: marker,
        source: Box::new(err),
    })?;
    Ok(outputs)
}
