use std::collections::BTreeMap;
#[cfg(test)]
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

#[cfg(test)]
use crate::engine::chunk::{Chunk, ChunkHeader};
use crate::engine::index::ChunkIndex;
use crate::engine::series::SeriesId;
use crate::mmap::PlatformMmap;
use crate::{Result, TsinkError};

use super::format::{
    check_series_index, decode_persisted_series, parse_chunk_index_file, parse_manifest,
    parse_postings_file, parse_series_file, segment_manifest_from_parsed,
    validate_chunk_index_against_chunks_file, verify_file_manifest_entry, FILE_KIND_CHUNKS,
    FILE_KIND_CHUNK_INDEX, FILE_KIND_POSTINGS, FILE_KIND_SERIES,
};
use super::postings::SegmentPostingsIndex;
use super::types::{
    IndexedSegment, LoadedSegmentIndexes, PersistedSeries, SegmentLayout, SegmentManifest,
};
#[cfg(test)]
use super::types::{
    LoadedSegment, LoadedSegments, SegmentContentFingerprint, SegmentFileFingerprint,
};
use super::validation::{
    segment_validation_error, segment_validation_error_message, SegmentValidationContext,
};
use super::WalHighWatermark;

fn validation_error(path: &Path, context: SegmentValidationContext, err: TsinkError) -> TsinkError {
    if let Some(reason) = segment_validation_error_message(&err) {
        segment_validation_error(path, context, &reason)
    } else if super::is_not_found_error(&err) {
        segment_validation_error(path, context, "segment disappeared after discovery")
    } else {
        err
    }
}

#[cfg(test)]
pub(crate) fn load_segments(base: impl AsRef<Path>) -> Result<LoadedSegments> {
    let dirs = collect_segment_dirs(base.as_ref(), 0..=2u8)?;

    let mut parsed = Vec::new();
    let mut max_segment_id = 0u64;

    for dir in dirs {
        let segment = load_segment(&dir)
            .map_err(|e| validation_error(&dir, SegmentValidationContext::Compaction, e))?;
        max_segment_id = max_segment_id.max(segment.manifest.segment_id);
        parsed.push(segment);
    }

    parsed.sort_by_key(|segment| (segment.manifest.level, segment.manifest.segment_id));

    let mut series_by_id = BTreeMap::<SeriesId, PersistedSeries>::new();
    let mut chunks_by_series = HashMap::<SeriesId, Vec<Chunk>>::new();

    for segment in parsed {
        merge_persisted_series(&mut series_by_id, &segment.series)?;

        for (series_id, mut chunks) in segment.chunks_by_series {
            chunks_by_series
                .entry(series_id)
                .or_default()
                .append(&mut chunks);
        }
    }

    for chunks in chunks_by_series.values_mut() {
        sort_chunks_by_time(chunks);
    }

    Ok(LoadedSegments {
        next_segment_id: max_segment_id
            .checked_add(1)
            .ok_or_else(|| TsinkError::DataCorruption("segment ID exhausted".into()))?,
        series: series_by_id.into_values().collect(),
        chunks_by_series,
    })
}

pub fn list_segment_dirs(base: impl AsRef<Path>) -> Result<Vec<PathBuf>> {
    collect_segment_dirs(base.as_ref(), 0..=2u8)
}

pub fn load_segment_index(path: impl AsRef<Path>) -> Result<IndexedSegment> {
    load_segment_index_with_series(path, true)
}

#[cfg(test)]
pub(crate) fn load_segment_series_metadata(path: impl AsRef<Path>) -> Result<Vec<PersistedSeries>> {
    let root = path.as_ref();
    let layout = SegmentLayout::from_root(root.to_path_buf());
    let parsed_manifest = checked_manifest(&layout)?;
    let series_bytes =
        read_required_segment_file(root, &layout.series_path, parsed_manifest.files[2].file_len)?;
    verify_file_manifest_entry(&parsed_manifest.files[2], FILE_KIND_SERIES, &series_bytes)?;
    let parsed_series = parse_series_file(&series_bytes)?;
    decode_persisted_series(&parsed_series)
}

#[cfg(test)]
pub fn load_segment_indexes(base: impl AsRef<Path>) -> Result<LoadedSegmentIndexes> {
    load_segment_indexes_from_dirs_strict_with_series(list_segment_dirs(base)?, true)
}

pub(crate) fn load_segment_indexes_from_dirs_strict_with_series(
    dirs: Vec<PathBuf>,
    load_series: bool,
) -> Result<LoadedSegmentIndexes> {
    let mut parsed = Vec::with_capacity(dirs.len());
    let mut max_segment_id = 0;
    let mut max_wal_highwater = WalHighWatermark::default();
    for dir in dirs {
        let segment = load_segment_index_with_series(&dir, load_series)
            .map_err(|err| validation_error(&dir, SegmentValidationContext::Startup, err))?;
        max_segment_id = max_segment_id.max(segment.manifest.segment_id);
        max_wal_highwater = max_wal_highwater.max(segment.manifest.wal_highwater);
        parsed.push(segment);
    }
    finalize_loaded_segment_indexes(parsed, max_segment_id, max_wal_highwater)
}

pub fn read_segment_manifest(path: impl AsRef<Path>) -> Result<SegmentManifest> {
    let root = path.as_ref();
    let layout = SegmentLayout::from_root(root.to_path_buf());
    let parsed_manifest = checked_manifest(&layout)?;
    Ok(segment_manifest_from_parsed(&parsed_manifest))
}

#[cfg(test)]
pub(crate) fn read_segment_manifest_fingerprint(
    path: impl AsRef<Path>,
) -> Result<SegmentContentFingerprint> {
    let root = path.as_ref();
    let layout = SegmentLayout::from_root(root.to_path_buf());
    let parsed_manifest = checked_manifest(&layout)?;
    Ok(segment_fingerprint_from_parsed_manifest(parsed_manifest))
}

#[cfg(test)]
pub(crate) fn verify_segment_fingerprint(
    path: impl AsRef<Path>,
) -> Result<SegmentContentFingerprint> {
    let root = path.as_ref();
    load_segment_index(root)?;
    read_segment_manifest_fingerprint(root)
}

fn finalize_loaded_segment_indexes(
    mut parsed: Vec<IndexedSegment>,
    max_segment_id: u64,
    max_wal_highwater: WalHighWatermark,
) -> Result<LoadedSegmentIndexes> {
    parsed.sort_by_key(|segment| (segment.manifest.level, segment.manifest.segment_id));

    let mut series_by_id = BTreeMap::<SeriesId, PersistedSeries>::new();
    for segment in &parsed {
        merge_persisted_series(&mut series_by_id, &segment.series)?;
    }
    Ok(LoadedSegmentIndexes {
        next_segment_id: max_segment_id
            .checked_add(1)
            .ok_or_else(|| TsinkError::DataCorruption("segment ID exhausted".into()))?,
        series: series_by_id.into_values().collect(),
        indexed_segments: parsed,
        wal_replay_highwater: max_wal_highwater,
        wal_append_floor: max_wal_highwater,
    })
}

#[cfg(test)]
pub(crate) fn load_segments_for_level(
    base: impl AsRef<Path>,
    level: u8,
) -> Result<Vec<LoadedSegment>> {
    let dirs = collect_segment_dirs(base.as_ref(), std::iter::once(level))?;
    let mut out = Vec::with_capacity(dirs.len());
    for dir in dirs {
        let segment = load_segment(&dir)
            .map_err(|err| validation_error(&dir, SegmentValidationContext::Compaction, err))?;
        out.push(segment);
    }
    out.sort_by_key(|segment| segment.manifest.segment_id);
    Ok(out)
}

#[cfg(test)]
pub fn collect_expired_segment_dirs(
    base: impl AsRef<Path>,
    retention_cutoff: i64,
) -> Result<Vec<PathBuf>> {
    let dirs = collect_segment_dirs(base.as_ref(), 0..=2u8)?;
    let mut expired = Vec::<(u8, u64, PathBuf)>::new();

    for dir in dirs {
        let parsed_manifest = read_segment_manifest(&dir)?;
        let Some(max_ts) = parsed_manifest.max_ts else {
            continue;
        };

        if max_ts < retention_cutoff {
            expired.push((parsed_manifest.level, parsed_manifest.segment_id, dir));
        }
    }

    expired.sort_by_key(|(level, segment_id, _)| (*level, *segment_id));
    Ok(expired
        .into_iter()
        .map(|(_, _, segment_root)| segment_root)
        .collect())
}

fn collect_segment_dirs(base: &Path, levels: impl IntoIterator<Item = u8>) -> Result<Vec<PathBuf>> {
    let metadata = match fs::metadata(base) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err.into()),
    };
    if !metadata.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::NotADirectory,
            format!("segment base is not a directory: {}", base.display()),
        )
        .into());
    }

    let segments_root = base.join("segments");
    let metadata = match fs::metadata(&segments_root) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err.into()),
    };
    if !metadata.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::NotADirectory,
            format!(
                "segment root is not a directory: {}",
                segments_root.display()
            ),
        )
        .into());
    }

    let mut dirs = Vec::new();
    for level in levels {
        let level_root = segments_root.join(format!("L{level}"));
        let read_dir = match fs::read_dir(&level_root) {
            Ok(read_dir) => read_dir,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err.into()),
        };

        for entry in read_dir {
            let entry = match entry {
                Ok(entry) => entry,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            };

            let file_type = match entry.file_type() {
                Ok(file_type) => file_type,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            };

            if !file_type.is_dir() {
                continue;
            }

            let path = entry.path();
            if !path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("seg-"))
            {
                continue;
            }

            dirs.push(path);
        }
    }

    Ok(dirs)
}

fn map_required_segment_file_error(
    segment_root: &Path,
    path: &Path,
    err: std::io::Error,
) -> TsinkError {
    if err.kind() != std::io::ErrorKind::NotFound {
        return err.into();
    }

    match fs::symlink_metadata(segment_root) {
        Ok(metadata) if metadata.is_dir() => {
            let file_name = path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_else(|| path.display().to_string());
            TsinkError::DataCorruption(format!("missing {file_name}"))
        }
        Ok(_) => TsinkError::DataCorruption(format!(
            "segment root is not a directory: {}",
            segment_root.display()
        )),
        Err(root_err) if root_err.kind() == std::io::ErrorKind::NotFound => err.into(),
        Err(root_err) => root_err.into(),
    }
}

fn checked_manifest(layout: &SegmentLayout) -> Result<super::format::ParsedManifest> {
    let mut bytes = Vec::new();
    open_required_segment_file(&layout.root, &layout.manifest_path)?
        .take((super::format::MANIFEST_LEN + 1) as u64)
        .read_to_end(&mut bytes)?;
    let manifest = parse_manifest(&bytes)?;
    let location = super::segment_location(&layout.root)
        .or_else(|_| super::parse_location(&layout.root, ".tmp-seg-"))?;
    if location != (manifest.level, manifest.segment_id) {
        return Err(TsinkError::DataCorruption(format!(
            "segment identity disagrees with path {}",
            layout.root.display()
        )));
    }
    Ok(manifest)
}

fn read_required_segment_file(segment_root: &Path, path: &Path, expected: u64) -> Result<Vec<u8>> {
    let file = open_required_segment_file(segment_root, path)?;
    if file.metadata()?.len() != expected {
        return Err(TsinkError::DataCorruption(format!(
            "segment file length mismatch: {}",
            path.display()
        )));
    }
    crate::engine::binio::read_metadata(file, path)
}

fn check_manifest_index(
    manifest: &super::format::ParsedManifest,
    index: &ChunkIndex,
) -> Result<()> {
    let mut points = 0usize;
    let mut series = 0usize;
    let mut last = None;
    let mut min_ts = None;
    let mut max_ts = None;
    for entry in &index.entries {
        if last != Some(entry.series_id) {
            last = Some(entry.series_id);
            series += 1;
        }
        if entry.level != manifest.level {
            return Err(TsinkError::DataCorruption(
                "chunk level disagrees with manifest".into(),
            ));
        }
        points = points
            .checked_add(entry.point_count as usize)
            .ok_or_else(|| TsinkError::DataCorruption("segment point count overflow".into()))?;
        min_ts = Some(entry.min_ts.min(min_ts.unwrap_or(i64::MAX)));
        max_ts = Some(entry.max_ts.max(max_ts.unwrap_or(i64::MIN)));
    }
    if manifest.chunk_count != index.entries.len()
        || manifest.series_count != series
        || manifest.point_count != points
        || manifest.min_ts != min_ts
        || manifest.max_ts != max_ts
    {
        return Err(TsinkError::DataCorruption(
            "segment manifest disagrees with chunk index".into(),
        ));
    }
    Ok(())
}

/// A validated registry can reproduce missing secondary metadata. Do not
/// replace a mismatched file. Only install bytes identical to the original
/// manifest, including encoding, lengths and content hashes.
pub(crate) fn restore_missing_indexes(
    segment: &IndexedSegment,
    registry: &crate::engine::series::SeriesRegistry,
) -> Result<()> {
    use super::format::{build_postings_file, build_series_file, build_series_from_keys};
    use crate::engine::fs_utils::write_file_atomically_and_sync_parent;
    let layout = SegmentLayout::from_root(segment.root.clone());
    let series_missing = !layout.series_path.try_exists()?;
    let postings_missing = !layout.postings_path.try_exists()?;
    if !series_missing && !postings_missing {
        return Ok(());
    }
    let manifest = checked_manifest(&layout)?;
    let entries = segment
        .chunk_index
        .entries
        .chunk_by(|a, b| a.series_id == b.series_id)
        .map(|group| {
            let entry = &group[0];
            let family = registry
                .series_value_family(entry.series_id)
                .ok_or_else(|| {
                    TsinkError::DataCorruption(format!(
                        "no family for missing series metadata {}",
                        entry.series_id
                    ))
                })?;
            Ok((entry.series_id, entry.lane, family))
        });
    let data = build_series_from_keys(registry, entries)?
        .ok_or_else(super::format::expanded_series_overflow)?;
    let too_large =
        || TsinkError::DataCorruption("restored segment metadata exceeds size limit".into());
    let series = build_series_file(&data)?.ok_or_else(too_large)?;
    let postings = build_postings_file(&data)?.ok_or_else(too_large)?;
    verify_file_manifest_entry(&manifest.files[2], FILE_KIND_SERIES, &series)?;
    verify_file_manifest_entry(&manifest.files[3], FILE_KIND_POSTINGS, &postings)?;
    if series_missing {
        write_file_atomically_and_sync_parent(&layout.series_path, &series)?;
    }
    if postings_missing {
        write_file_atomically_and_sync_parent(&layout.postings_path, &postings)?;
    }
    Ok(())
}

fn open_required_segment_file(segment_root: &Path, path: &Path) -> Result<File> {
    File::open(path).map_err(|err| map_required_segment_file_error(segment_root, path, err))
}

/// Compaction and retention consume the same validated index as readers.
/// Materialize only the encoded payloads, with one owned copy per chunk.
#[cfg(test)]
fn load_segment(path: impl AsRef<Path>) -> Result<LoadedSegment> {
    let indexed = load_segment_index(path)?;
    let mut chunks_by_series = HashMap::with_capacity(indexed.series.len());
    let groups = indexed
        .chunk_index
        .entries
        .chunk_by(|a, b| a.series_id == b.series_id);
    for (series, entries) in indexed.series.iter().zip(groups) {
        let mut chunks = Vec::with_capacity(entries.len());
        for entry in entries {
            let payload = super::chunk_payload_from_record(
                indexed.chunks_mmap.as_slice(),
                entry.chunk_offset,
                entry.chunk_len,
            )?;
            chunks.push(Chunk {
                header: ChunkHeader {
                    series_id: entry.series_id,
                    lane: entry.lane,
                    value_family: Some(series.value_family),
                    point_count: entry.point_count,
                    min_ts: entry.min_ts,
                    max_ts: entry.max_ts,
                    ts_codec: entry.ts_codec,
                    value_codec: entry.value_codec,
                },
                points: Vec::new(),
                encoded_payload: payload.into_owned(),
            });
        }
        sort_chunks_by_time(&mut chunks);
        chunks_by_series.insert(series.series_id, chunks);
    }
    Ok(LoadedSegment {
        root: indexed.root,
        manifest: indexed.manifest,
        series: indexed.series,
        chunks_by_series,
    })
}

pub fn load_segment_index_with_series(
    path: impl AsRef<Path>,
    load_series: bool,
) -> Result<IndexedSegment> {
    let path = path.as_ref();
    let layout = SegmentLayout::from_root(path.to_path_buf());

    let parsed_manifest = checked_manifest(&layout)?;
    let chunk_index_bytes = read_required_segment_file(
        path,
        &layout.chunk_index_path,
        parsed_manifest.files[1].file_len,
    )?;

    let chunks_file = open_required_segment_file(path, &layout.chunks_path)?;
    if chunks_file.metadata()?.len() != parsed_manifest.files[0].file_len {
        return Err(TsinkError::DataCorruption(
            "chunks.bin length mismatch".into(),
        ));
    }
    let length =
        usize::try_from(parsed_manifest.files[0].file_len).map_err(|_| TsinkError::MemoryMap {
            path: layout.chunks_path.clone(),
            details: "segment exceeds address space".into(),
        })?;
    let chunks_mmap =
        PlatformMmap::new(chunks_file, length).map_err(|err| TsinkError::MemoryMap {
            path: layout.chunks_path.clone(),
            details: err.to_string(),
        })?;

    verify_file_manifest_entry(
        &parsed_manifest.files[0],
        FILE_KIND_CHUNKS,
        chunks_mmap.as_slice(),
    )?;
    verify_file_manifest_entry(
        &parsed_manifest.files[1],
        FILE_KIND_CHUNK_INDEX,
        &chunk_index_bytes,
    )?;

    let chunk_index = parse_chunk_index_file(&chunk_index_bytes)?;
    check_manifest_index(&parsed_manifest, &chunk_index)?;
    let mut postings = SegmentPostingsIndex::default();
    let series = if load_series {
        let series_bytes = read_required_segment_file(
            path,
            &layout.series_path,
            parsed_manifest.files[2].file_len,
        )?;
        let postings_bytes = read_required_segment_file(
            path,
            &layout.postings_path,
            parsed_manifest.files[3].file_len,
        )?;
        verify_file_manifest_entry(&parsed_manifest.files[2], FILE_KIND_SERIES, &series_bytes)?;
        verify_file_manifest_entry(
            &parsed_manifest.files[3],
            FILE_KIND_POSTINGS,
            &postings_bytes,
        )?;

        let parsed_series = parse_series_file(&series_bytes)?;
        check_series_index(&parsed_series, &chunk_index)?;
        postings = parse_postings_file(&postings_bytes, &parsed_series)?;
        decode_persisted_series(&parsed_series)?
    } else {
        // The fast path avoids rebuilding posting maps. It still checks
        // every present immutable file and repairs absent secondary files
        // only after the registry fingerprint has been validated.
        for (file, kind, entry) in [
            (
                &layout.series_path,
                FILE_KIND_SERIES,
                &parsed_manifest.files[2],
            ),
            (
                &layout.postings_path,
                FILE_KIND_POSTINGS,
                &parsed_manifest.files[3],
            ),
        ] {
            if file.try_exists()? {
                let bytes = read_required_segment_file(path, file, entry.file_len)?;
                verify_file_manifest_entry(entry, kind, &bytes)?;
            }
        }
        Vec::new()
    };

    validate_chunk_index_against_chunks_file(chunks_mmap.as_slice(), &chunk_index)?;
    if !load_series {
        postings.series_postings = chunk_index
            .entries
            .iter()
            .map(|entry| entry.series_id)
            .collect();
    }

    Ok(IndexedSegment {
        root: path.to_path_buf(),
        manifest: segment_manifest_from_parsed(&parsed_manifest),
        series,
        postings,
        chunk_index,
        chunks_mmap,
    })
}

pub(in crate::engine) fn merge_persisted_series(
    series_by_id: &mut BTreeMap<SeriesId, PersistedSeries>,
    incoming: &[PersistedSeries],
) -> Result<()> {
    for series in incoming {
        match series_by_id.get(&series.series_id) {
            Some(existing) if existing == series => {}
            Some(_) => {
                return Err(TsinkError::DataCorruption(format!(
                    "series id {} conflicts across segments",
                    series.series_id
                )));
            }
            None => {
                series_by_id.insert(series.series_id, series.clone());
            }
        }
    }

    Ok(())
}

#[cfg(test)]
fn sort_chunks_by_time(chunks: &mut [Chunk]) {
    chunks.sort_by(|a, b| {
        (a.header.min_ts, a.header.max_ts, a.header.point_count).cmp(&(
            b.header.min_ts,
            b.header.max_ts,
            b.header.point_count,
        ))
    });
}

#[cfg(test)]
fn segment_fingerprint_from_parsed_manifest(
    parsed_manifest: super::format::ParsedManifest,
) -> SegmentContentFingerprint {
    SegmentContentFingerprint {
        manifest: segment_manifest_from_parsed(&parsed_manifest),
        files: parsed_manifest.files.map(|entry| SegmentFileFingerprint {
            kind: entry.kind,
            file_len: entry.file_len,
            hash64: entry.hash64,
        }),
    }
}
