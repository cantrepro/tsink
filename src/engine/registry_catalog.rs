//! A rebuildable cache tying registry keys and value families to immutable files.
//! On a cache miss we read the series tables and postings from the segments.
//! On a hit we still verify the files' lengths and hashes. Missing secondary
//! files can only be repaired with bytes matching the corresponding manifest.

use super::inventory::{SegmentInventory, SegmentLaneFamily};
use super::*;
use crate::engine::binio::{append_u32, append_u64, checksum32, read_u32_at, read_u64_at};
use crate::engine::fs_utils::write_file_atomically_and_sync_parent;
use crate::engine::segment::{IndexedSegment, SegmentManifest};
use crate::engine::series::{encode_optional_series_value_family, write_key};
use std::io::Read;
use xxhash_rust::xxh64::Xxh64;

const HEADER: &[u8; 8] = b"TSRC\x01\0\0\0";
const SIZE: usize = 8 + 2 * 8 + 4;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Catalog {
    segments: u64,
    series: u64,
}

pub(super) fn catalog_path(snapshot_path: &Path) -> PathBuf {
    snapshot_path.with_file_name("series_index.catalog")
}

impl Catalog {
    fn read(snapshot_path: &Path) -> Result<Option<Self>> {
        let path = catalog_path(snapshot_path);
        let input = match std::fs::File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(source) => return Err(TsinkError::IoWithPath { path, source }),
        };
        let mut bytes = Vec::with_capacity(SIZE + 1);
        input
            .take(SIZE as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|source| TsinkError::IoWithPath {
                path: path.clone(),
                source,
            })?;
        if bytes.len() != SIZE || checksum32(&bytes[..SIZE - 4]) != read_u32_at(&bytes, SIZE - 4)? {
            tracing::warn!(path=%path.display(), "Rebuilding damaged registry catalog");
            return Ok(None);
        }
        if &bytes[..8] != HEADER {
            return Err(TsinkError::UnsupportedFormat(format!(
                "unknown registry catalog {}",
                path.display()
            )));
        }
        Ok(Some(Self {
            segments: read_u64_at(&bytes, 8)?,
            series: read_u64_at(&bytes, 16)?,
        }))
    }

    pub(super) fn for_inventory(
        snapshot_path: &Path,
        inventory: &SegmentInventory,
    ) -> Result<Option<Self>> {
        let Some(catalog) = Self::read(snapshot_path)? else {
            return Ok(None);
        };
        let actual = segment_hash(
            inventory
                .entries()
                .iter()
                .map(|entry| token(entry.lane, &entry.manifest))
                .collect(),
        );
        Ok((actual == catalog.segments).then_some(catalog))
    }

    pub(super) fn matches_registry(
        self,
        registry: &SeriesRegistry,
        segments: &[IndexedSegment],
    ) -> Result<bool> {
        let ids = segments
            .iter()
            .flat_map(|s| s.chunk_index.entries.iter().map(|entry| entry.series_id))
            .collect();
        Ok(series_hash(registry, ids)? == Some(self.series))
    }

    fn write(self, snapshot_path: &Path) -> Result<()> {
        if Self::read(snapshot_path)? == Some(self) {
            return Ok(());
        }
        let mut out = Vec::with_capacity(SIZE);
        out.extend_from_slice(HEADER);
        append_u64(&mut out, self.segments);
        append_u64(&mut out, self.series);
        let crc = checksum32(&out);
        append_u32(&mut out, crc);
        write_file_atomically_and_sync_parent(&catalog_path(snapshot_path), &out)
    }
}

// Each manifest covers its level, sequence, time range, high-water mark
// and the exact length and hash of every file. Include its parent lane too.
fn token(lane: SegmentLaneFamily, manifest: &SegmentManifest) -> (u8, u64) {
    (
        match lane {
            SegmentLaneFamily::Numeric => 0,
            SegmentLaneFamily::Blob => 1,
        },
        manifest.content_hash,
    )
}

fn segment_hash(mut tokens: Vec<(u8, u64)>) -> u64 {
    tokens.sort_unstable();
    let mut hash = Xxh64::new(0);
    for (lane, digest) in tokens {
        hash.update(&[lane]);
        hash.update(&digest.to_le_bytes());
    }
    hash.digest()
}

fn series_hash(registry: &SeriesRegistry, mut ids: Vec<SeriesId>) -> Result<Option<u64>> {
    ids.sort_unstable();
    ids.dedup();
    let mut hash = Xxh64::new(0);
    let mut key_bytes = Vec::new();
    for id in ids {
        let Some(key) = registry.decode_series_key(id) else {
            return Ok(None);
        };
        key_bytes.clear();
        write_key(&mut key_bytes, &key.metric, &key.labels)?;
        hash.update(&id.to_le_bytes());
        hash.update(
            &encode_optional_series_value_family(registry.series_value_family(id)).to_le_bytes(),
        );
        hash.update(&key_bytes);
    }
    Ok(Some(hash.digest()))
}

impl ChunkStorage {
    /// The compaction gate holds the visible set stable. Include verified
    /// flush outputs before visibility advances and before retiring the WAL.
    pub(super) fn persist_catalog(
        &self,
        checkpoint: &Path,
        added: &[IndexedSegment],
    ) -> Result<()> {
        let (mut tokens, mut ids) = {
            let index = self.persisted.persisted_index.read();
            let tokens = index
                .segments_by_root
                .values()
                .map(|entry| token(entry.lane, &entry.manifest))
                .collect::<Vec<_>>();
            let ids = index.chunk_refs.keys().copied().collect::<Vec<_>>();
            (tokens, ids)
        };
        for segment in added {
            tokens.push(token(
                self.persisted_segment_location_for_root(&segment.root)?,
                &segment.manifest,
            ));
            ids.extend(segment.series.iter().map(|s| s.series_id));
        }
        let series = series_hash(&self.catalog.registry.read(), ids)?.ok_or_else(|| {
            TsinkError::DataCorruption("persisted series missing from registry".into())
        })?;
        Catalog {
            segments: segment_hash(tokens),
            series,
        }
        .write(checkpoint)
    }
}
