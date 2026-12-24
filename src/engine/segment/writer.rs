use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::engine::binio::metadata_write_limit;
use crate::engine::chunk::Chunk;
use crate::engine::fs_utils::{
    create_dir_all_synced, path_exists_no_follow, remove_path_if_exists_and_sync_parent,
    rename_and_sync_parents, sync_dir,
};
use crate::engine::series::{SeriesId, SeriesRegistry};
use crate::{Result, TsinkError};

use super::format::{
    build_chunk_index_file, build_chunks_and_index, build_manifest_file, build_postings_file,
    build_segment_series_data, build_series_file, hash64, ManifestFileEntry, FILE_KIND_CHUNKS,
    FILE_KIND_CHUNK_INDEX, FILE_KIND_POSTINGS, FILE_KIND_SERIES,
};
use super::types::{SegmentLayout, SegmentManifest};
use super::WalHighWatermark;

#[derive(Debug)]
pub struct SegmentWriter {
    pub(super) layout: SegmentLayout,
    pub(super) staging_layout: SegmentLayout,
    segment_id: u64,
    level: u8,
    stage_only: bool,
}

impl SegmentWriter {
    pub fn new(base: impl AsRef<Path>, level: u8, segment_id: u64) -> Result<Self> {
        if level > 2 || segment_id == u64::MAX {
            return Err(TsinkError::InvalidConfiguration(
                "invalid level or exhausted segment ID".into(),
            ));
        }
        let layout = SegmentLayout::new(base, level, segment_id);
        let staging_root = layout
            .root
            .with_file_name(format!(".tmp-seg-{segment_id:016x}"));
        let staging_layout = SegmentLayout::from_root(staging_root);
        Ok(Self {
            layout,
            staging_layout,
            segment_id,
            level,
            stage_only: false,
        })
    }

    /// Edits commit all outputs together. Until then, even a *complete*
    /// segment must stay invisible to ordinary startup reconciliation.
    pub(in crate::engine) fn stage_only(mut self) -> Self {
        self.stage_only = true;
        self
    }

    #[cfg(test)]
    pub fn layout(&self) -> &SegmentLayout {
        &self.layout
    }

    #[cfg(test)]
    pub fn write_segment<T>(
        &self,
        registry: &SeriesRegistry,
        chunks_by_series: &HashMap<SeriesId, Vec<T>>,
    ) -> Result<SegmentManifest>
    where
        T: AsRef<Chunk>,
    {
        self.write_segment_with_wal_highwater(
            registry,
            chunks_by_series,
            WalHighWatermark::default(),
        )
    }

    #[cfg(test)]
    pub fn write_segment_with_wal_highwater<T>(
        &self,
        registry: &SeriesRegistry,
        chunks_by_series: &HashMap<SeriesId, Vec<T>>,
        wal_highwater: WalHighWatermark,
    ) -> Result<SegmentManifest>
    where
        T: AsRef<Chunk>,
    {
        self.try_write_segment(registry, chunks_by_series, wal_highwater)?
            .ok_or_else(super::format::expanded_series_overflow)
    }

    // Both flush and compaction can exceed a metadata limit. Record each
    // published root immediately so the caller can roll back a partial set.
    pub(in crate::engine) fn write_parts<T: AsRef<Chunk>>(
        registry: &SeriesRegistry,
        chunks: HashMap<SeriesId, Vec<T>>,
        published: &mut Vec<PathBuf>,
        mut writer_for_part: impl FnMut(bool) -> Result<(Self, WalHighWatermark)>,
    ) -> Result<()> {
        let mut pending = vec![chunks];
        while let Some(part) = pending.pop() {
            let (writer, checkpoint) = writer_for_part(pending.is_empty())?;
            if writer
                .try_write_segment(registry, &part, checkpoint)?
                .is_some()
            {
                published.push(writer.layout.root);
            } else if part.len() == 1 {
                // A single very long history may need multiple chunk indexes.
                let (id, mut chunks) = part.into_iter().next().unwrap();
                if chunks.len() <= 1 {
                    return Err(super::format::expanded_series_overflow());
                }
                let tail = chunks.split_off(chunks.len() / 2);
                pending.push(HashMap::from([(id, tail)]));
                pending.push(HashMap::from([(id, chunks)]));
            } else {
                // Retry smaller groups before publishing any of this part.
                let mut series = part.into_iter().collect::<Vec<_>>();
                series.sort_unstable_by_key(|(id, _)| *id);
                pending.push(series.drain(series.len() / 2..).collect());
                pending.push(series.into_iter().collect());
            }
        }
        Ok(())
    }

    fn try_write_segment<T: AsRef<Chunk>>(
        &self,
        registry: &SeriesRegistry,
        chunks_by_series: &HashMap<SeriesId, Vec<T>>,
        wal_highwater: WalHighWatermark,
    ) -> Result<Option<SegmentManifest>> {
        ensure_publish_target_clear(&self.layout)?;
        let chunk_count = chunks_by_series.values().map(Vec::len).sum();
        if super::format::chunk_index_len(chunks_by_series.len(), chunk_count)
            > metadata_write_limit()
        {
            return Ok(None);
        }
        let Some(series_data) = build_segment_series_data(registry, chunks_by_series)? else {
            return Ok(None);
        };
        let Some(series_bytes) = build_series_file(&series_data)? else {
            return Ok(None);
        };
        let Some(postings_bytes) = build_postings_file(&series_data)? else {
            return Ok(None);
        };
        let (chunks_bytes, mut chunk_index, chunk_count, point_count, min_ts, max_ts) =
            build_chunks_and_index(self.level, chunks_by_series)?;
        let series_count = series_data.entries.len();
        let chunk_index_bytes = build_chunk_index_file(&mut chunk_index)?;
        let manifest_files = [
            ManifestFileEntry {
                kind: FILE_KIND_CHUNKS,
                file_len: chunks_bytes.len() as u64,
                hash64: hash64(&chunks_bytes),
            },
            ManifestFileEntry {
                kind: FILE_KIND_CHUNK_INDEX,
                file_len: chunk_index_bytes.len() as u64,
                hash64: hash64(&chunk_index_bytes),
            },
            ManifestFileEntry {
                kind: FILE_KIND_SERIES,
                file_len: series_bytes.len() as u64,
                hash64: hash64(&series_bytes),
            },
            ManifestFileEntry {
                kind: FILE_KIND_POSTINGS,
                file_len: postings_bytes.len() as u64,
                hash64: hash64(&postings_bytes),
            },
        ];

        let data_files = [
            (&self.staging_layout.chunks_path, chunks_bytes),
            (&self.staging_layout.chunk_index_path, chunk_index_bytes),
            (&self.staging_layout.series_path, series_bytes),
            (&self.staging_layout.postings_path, postings_bytes),
        ];

        let mut manifest = SegmentManifest {
            content_hash: 0,
            segment_id: self.segment_id,
            level: self.level,
            chunk_count,
            point_count,
            series_count,
            min_ts,
            max_ts,
            wal_highwater,
        };

        let manifest_bytes = build_manifest_file(&manifest, manifest_files)?;
        manifest.content_hash = hash64(&manifest_bytes);
        let staging = &self.staging_layout.root;
        let parent = staging.parent().ok_or_else(|| {
            TsinkError::InvalidConfiguration("segment directory has no parent".into())
        })?;
        create_dir_all_synced(parent)?;
        fs::create_dir(staging).map_err(|source| TsinkError::IoWithPath {
            path: staging.clone(),
            source,
        })?;

        // The whole directory is private until a single rename. The manifest
        // is written last. No individual temporary file needs to be published.
        let result = (|| -> Result<()> {
            #[cfg(test)]
            crate::engine::interruption::hit("flush.created");
            for (path, bytes) in data_files {
                write_staged(path, &bytes)?;
                #[cfg(test)]
                crate::engine::interruption::hit("flush.file_synced");
            }
            write_staged(&self.staging_layout.manifest_path, &manifest_bytes)?;
            #[cfg(test)]
            crate::engine::interruption::hit("flush.manifest");
            sync_dir(staging)?;
            #[cfg(test)]
            crate::engine::interruption::hit("flush.directory_synced");
            ensure_publish_target_clear(&self.layout)?;
            if self.stage_only {
                return Ok(());
            }
            crate::engine::fs_utils::rename_new_path(staging, &self.layout.root)?;
            #[cfg(test)]
            crate::engine::interruption::hit("flush.renamed");
            Ok(())
        })();
        if let Err(err) = result {
            remove_path_if_exists_and_sync_parent(staging)?;
            return Err(err);
        }
        if let Err(err) = sync_dir(parent) {
            let cleanup = if self.stage_only {
                remove_path_if_exists_and_sync_parent(staging)
            } else {
                retire_segment(&self.layout.root)
            };
            if let Err(rollback) = cleanup {
                return Err(TsinkError::Other(format!(
                    "segment publish sync failed: {err}, rollback failed: {rollback}"
                )));
            }
            return Err(err);
        }
        #[cfg(test)]
        crate::engine::interruption::hit("flush.published");
        Ok(Some(manifest))
    }
}

fn write_staged(path: &Path, bytes: &[u8]) -> Result<()> {
    (|| {
        let mut file = fs::File::create_new(path)?;
        #[cfg(test)]
        crate::engine::interruption::Fault::SegmentFull.partial(&mut file, bytes)?;
        file.write_all(bytes)?;
        file.sync_all()
    })()
    .map_err(|source| TsinkError::IoWithPath {
        path: path.into(),
        source,
    })
}

fn ensure_publish_target_clear(layout: &SegmentLayout) -> Result<()> {
    if path_exists_no_follow(&layout.root)? {
        return Err(TsinkError::InvalidConfiguration(format!(
            "segment directory already exists: {}",
            layout.root.display()
        )));
    }
    Ok(())
}

// Both complete and interrupted directories may contain fewer than
// five files. Missing required files are diagnosed by the manifest reader.
// Refuse to recursively delete any file outside this reserved layout.
pub(in crate::engine) fn check_segment_files(root: &Path) -> Result<Vec<std::path::PathBuf>> {
    let known = [
        "manifest.bin",
        "series.bin",
        "postings.bin",
        "chunks.bin",
        "chunk_index.bin",
    ];
    let mut temporary = Vec::new();
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().unwrap_or_default();
        if entry.file_type()?.is_file() {
            if known.contains(&name) {
                continue;
            }
            if crate::engine::fs_utils::tmp_target(name)
                .is_some_and(|target| known.contains(&target))
            {
                temporary.push(entry.path());
                continue;
            }
        }
        return Err(TsinkError::UnsupportedFormat(format!(
            "unexpected segment entry {}",
            entry.path().display()
        )));
    }
    Ok(temporary)
}

/// Never recursively remove a discoverable segment. A crash during removal
/// must leave either a whole input or an ignored staging directory.
pub(crate) fn retire_segment(root: &Path) -> Result<()> {
    if !path_exists_no_follow(root)? {
        return Ok(());
    }
    let (level, id) = super::segment_location(root)?;
    check_segment_files(root)?;
    let staging = root.with_file_name(format!(".tmp-seg-{id:016x}"));
    if path_exists_no_follow(&staging)? {
        return Err(TsinkError::DataCorruption(format!(
            "retirement staging directory for L{level}/seg-{id:016x} already exists"
        )));
    }
    rename_and_sync_parents(root, &staging)?;
    #[cfg(test)]
    crate::engine::interruption::hit("retire.renamed");
    remove_path_if_exists_and_sync_parent(&staging)
}
