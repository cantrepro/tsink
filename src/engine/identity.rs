//! The database identity is shared by startup, backup and file publication.
//! An established database must never silently reinitialize a lost manifest.
use super::fs_utils::path_exists_no_follow;
use crate::{Result, TimestampPrecision, TsinkError};
use std::{fs, io::Read, path::Path};

pub(super) const IDENTITY: &str = "tsink.meta";
pub(super) const MAGIC: &[u8; 4] = b"TSDB";
pub(super) const VERSION: u16 = 1;
pub(super) const SIZE: usize = 12;
pub(super) const HAS_LOG: u8 = 1;
pub(super) const HAS_INVENTORY: u8 = 2;
pub(super) const HAS_DELETIONS: u8 = 4;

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
    decode_identity(&bytes, &path).map(Some)
}

fn decode_identity(bytes: &[u8; SIZE], path: &Path) -> Result<(TimestampPrecision, u8)> {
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
        return Err(TsinkError::UnsupportedFormat(format!(
            "{} (directory version {version}, precision {}, flags {})",
            path.display(),
            bytes[6],
            bytes[7]
        )));
    }
    let precision = match bytes[6] {
        0 => TimestampPrecision::Seconds,
        1 => TimestampPrecision::Milliseconds,
        2 => TimestampPrecision::Microseconds,
        _ => TimestampPrecision::Nanoseconds,
    };
    Ok((precision, bytes[7]))
}

/// Initial publication (and importing pre-1.0 data) can create these
/// files. Every later update requires the previously published state.
pub(super) fn check_missing(lane: &Path, flag: u8, path: &Path) -> Result<()> {
    if let Some(root) = lane.parent() {
        if identity(root)?.is_some_and(|(_, flags)| flags & flag != 0) {
            return Err(TsinkError::DataCorruption(format!(
                "missing committed file {}",
                path.display()
            )));
        }
    }
    Ok(())
}
