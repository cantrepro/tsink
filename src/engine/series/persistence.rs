mod pages;

use std::collections::BTreeSet;
use std::fs;
use std::io::{Read, Seek};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize};

use parking_lot::RwLock;

use super::value_family::{
    decode_optional_series_value_family, encode_optional_series_value_family,
};
use super::*;
use crate::engine::binio::{
    append_u16, append_u32, append_u64, metadata_write_limit, read_dictionary_entry, read_metadata,
    read_u16, read_u32, read_u64,
};
use crate::engine::fs_utils::{
    path_exists_no_follow, sync_parent_dir, write_file_atomically_with, MetadataWriter,
};
use crate::{Result, TsinkError};

// Rewrite the private snapshot's references to dense IDs, returning the
// original dictionary entries in file order. Leave the live IDs alone until
// both checkpoint and delta retirement succeed.
fn compact_ids<'a>(
    count: usize,
    ids: impl Iterator<Item = &'a mut DictionaryId>,
) -> Vec<DictionaryId> {
    let mut remap = vec![None; count];
    let mut sources = Vec::new();
    for id in ids {
        let old = *id;
        *id = *remap[old as usize].get_or_insert_with(|| {
            let new = sources.len() as DictionaryId;
            sources.push(old);
            new
        });
    }
    sources
}

impl SeriesRegistry {
    pub fn incremental_dir(snapshot_path: &Path) -> PathBuf {
        snapshot_path
            .parent()
            .map(|parent| parent.join(REGISTRY_INCREMENTAL_DIR_NAME))
            .unwrap_or_else(|| PathBuf::from(REGISTRY_INCREMENTAL_DIR_NAME))
    }

    pub fn load_persisted_state(snapshot_path: &Path) -> Result<Option<LoadedSeriesRegistry>> {
        let incremental = Self::load_incremental_state(snapshot_path)?;
        let snapshot = Self::load_optional_from_path(snapshot_path)?;

        let mut loaded = snapshot.map(|registry| LoadedSeriesRegistry {
            registry,
            delta_series_count: 0,
        });
        if let Some(incremental) = incremental {
            Self::merge_loaded_registry(&mut loaded, incremental)?;
        }

        Ok(loaded)
    }

    pub(crate) fn persist_incremental_to_snapshot_path(&self, snapshot_path: &Path) -> Result<()> {
        if self.is_empty() {
            return Ok(());
        }

        let dir_path = Self::incremental_dir(snapshot_path);
        let created_dir = match fs::symlink_metadata(&dir_path) {
            Ok(metadata) => {
                if !metadata.is_dir() {
                    return Err(TsinkError::UnsupportedFormat(format!(
                        "incremental registry path is not a directory: {}",
                        dir_path.display()
                    )));
                }
                false
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                fs::create_dir_all(&dir_path)?;
                true
            }
            Err(err) => return Err(err.into()),
        };
        if created_dir {
            sync_parent_dir(&dir_path)?;
        }

        let segment_path = self.allocate_incremental_segment_path(&dir_path)?;
        self.persist_to_path(&segment_path)
    }

    pub fn persist_to_path(&self, path: &Path) -> Result<()> {
        self.persist_excluding(path, &BTreeSet::new())
    }

    pub(in crate::engine) fn persist_excluding(
        &self,
        path: &Path,
        excluded: &BTreeSet<SeriesId>,
    ) -> Result<()> {
        write_file_atomically_with(path, |out| self.write_snapshot(out, excluded))
    }

    fn write_snapshot(
        &self,
        out: &mut MetadataWriter,
        excluded: &BTreeSet<SeriesId>,
    ) -> Result<()> {
        // While this registry is shared, dictionaries can only grow.
        // Capture their prefixes after taking the committed definitions so
        // all referenced strings are present without locking across I/O.
        let mut series = self.series_definitions_with_families();
        if !excluded.is_empty() {
            series.retain(|(entry, _)| !excluded.contains(&entry.series_id));
        }
        series.sort_unstable_by_key(|(entry, _)| entry.series_id);
        let next_id = self.next_series_id_value();
        let dictionaries = [
            &self.metric_dict,
            &self.label_name_dict,
            &self.label_value_dict,
        ];
        // A retention checkpoint already visits every definition. Avoid
        // constructing another registry and its postings just to serialize it.
        let sources = if excluded.is_empty() {
            [None, None, None]
        } else {
            let [metrics, names, values] = dictionaries.map(|lock| lock.read().len());
            [
                Some(compact_ids(
                    metrics,
                    series.iter_mut().map(|(s, _)| &mut s.metric_id),
                )),
                Some(compact_ids(
                    names,
                    series
                        .iter_mut()
                        .flat_map(|(s, _)| s.label_pairs.iter_mut().map(|p| &mut p.name_id)),
                )),
                Some(compact_ids(
                    values,
                    series
                        .iter_mut()
                        .flat_map(|(s, _)| s.label_pairs.iter_mut().map(|p| &mut p.value_id)),
                )),
            ]
        };

        // Size the logical v3 index before allocating or compressing it.
        let mut size = 52usize + 4;
        let mut counts = [0; 3];
        for ((lock, source), count) in dictionaries.iter().zip(&sources).zip(&mut counts) {
            let dict = lock.read();
            if let Some(ids) = source {
                for &id in ids {
                    size = size.saturating_add(8 + dict.by_id[id as usize].len());
                }
                *count = ids.len();
            } else {
                for (_, value) in dict.entries() {
                    size = size.saturating_add(8 + value.len());
                }
                *count = dict.len();
            }
        }
        for (entry, _) in &series {
            size = size.saturating_add(16 + 8 * entry.label_pairs.len());
        }
        let mut pages = pages::Writer::new(out, size, metadata_write_limit())?;
        let bytes = pages.record(44)?;
        append_u64(bytes, next_id);
        for count in counts {
            let count = u32::try_from(count).map_err(|_| {
                TsinkError::InvalidConfiguration("registry dictionary count exceeds u32".into())
            })?;
            append_u32(bytes, count);
        }
        append_u64(bytes, series.len() as u64);
        append_u64(bytes, REGISTRY_SECTION_VALUE_FAMILY);
        append_u64(bytes, 0);

        for ((lock, source), count) in dictionaries.into_iter().zip(sources).zip(counts) {
            let mut dict = lock.read();
            for id in 0..count {
                let old = source.as_ref().map_or(id, |ids| ids[id] as usize);
                let length = 8 + dict.by_id[old].len();
                let bytes = if pages.fits(length) {
                    pages.record(length)?
                } else {
                    parking_lot::RwLockReadGuard::unlocked(&mut dict, || pages.record(length))?
                };
                write_dict_entry(bytes, id as u32, &dict.by_id[old])?;
            }
        }

        for (entry, family) in &series {
            let bytes = pages.record(16 + 8 * entry.label_pairs.len())?;
            append_u64(bytes, entry.series_id);
            append_u32(bytes, entry.metric_id);
            let pair_count = u16::try_from(entry.label_pairs.len()).map_err(|_| {
                TsinkError::InvalidConfiguration(
                    "series label pair count exceeds u16 in registry index".to_string(),
                )
            })?;
            append_u16(bytes, pair_count);
            append_u16(bytes, encode_optional_series_value_family(*family));
            for pair in &entry.label_pairs {
                append_u32(bytes, pair.name_id);
                append_u32(bytes, pair.value_id);
            }
        }
        pages.flush_page()
    }

    pub fn load_from_path(path: &Path) -> Result<Self> {
        let load = || {
            let mut file = fs::File::open(path)?;
            let mut header = [0; 8];
            if file.metadata()?.len() < 8 {
                return Err(TsinkError::DataCorruption(
                    "truncated series index header".into(),
                ));
            }
            file.read_exact(&mut header)?;
            if &header == pages::PAGED_HEADER {
                return Self::decode_pages(pages::Reader::paged(&mut file));
            }
            if header[..4] == REGISTRY_INDEX_MAGIC
                && header[4..6] != REGISTRY_INDEX_VERSION.to_le_bytes()
            {
                return Err(TsinkError::UnsupportedFormat(
                    "unknown registry version or flags".into(),
                ));
            }
            file.rewind()?;
            Self::decode_registry(&read_metadata(file, path)?)
        };
        load().map_err(|err| match err {
            TsinkError::Io(source) => TsinkError::IoWithPath {
                path: path.into(),
                source,
            },
            other => other,
        })
    }

    pub(in crate::engine) fn decode_registry(raw_bytes: &[u8]) -> Result<Self> {
        Self::decode_pages(pages::Reader::single(raw_bytes)?)
    }

    fn decode_pages(mut pages: pages::Reader<'_>) -> Result<Self> {
        let (bytes, pos) = pages.record()?;
        let next_series_id = read_u64(bytes, pos)?;
        let metric_count = read_u32(bytes, pos)? as usize;
        let label_name_count = read_u32(bytes, pos)? as usize;
        let label_value_count = read_u32(bytes, pos)? as usize;
        let series_count = usize::try_from(read_u64(bytes, pos)?).map_err(|_| {
            TsinkError::DataCorruption("registry count exceeds platform range".into())
        })?;
        let section_flags = read_u64(bytes, pos)?;
        if section_flags != REGISTRY_SECTION_VALUE_FAMILY {
            return Err(TsinkError::DataCorruption(format!(
                "invalid series index section flags {section_flags:#018x}"
            )));
        }
        if read_u64(bytes, pos)? != 0 || next_series_id == 0 {
            return Err(TsinkError::DataCorruption("invalid registry header".into()));
        }

        let metric_dict = read_dictionary(
            &mut pages,
            metric_count,
            1..=crate::label::MAX_METRIC_NAME_LEN,
            "metric",
        )?;
        let label_name_dict = read_dictionary(
            &mut pages,
            label_name_count,
            1..=crate::label::MAX_LABEL_NAME_LEN,
            "label name",
        )?;
        let label_value_dict = read_dictionary(
            &mut pages,
            label_value_count,
            0..=crate::label::MAX_LABEL_VALUE_LEN,
            "label value",
        )?;

        let invalid =
            || TsinkError::DataCorruption("invalid or duplicate registry definition".into());
        let mut previous = 0;
        let mut definitions = Vec::with_capacity(series_count.min(4096));
        for _ in 0..series_count {
            let (bytes, pos) = pages.record()?;
            let series_id = read_u64(bytes, pos)?;
            let metric_id = read_u32(bytes, pos)?;
            let pair_count = read_u16(bytes, pos)? as usize;
            let value_family = decode_optional_series_value_family(read_u16(bytes, pos)?)?;
            if series_id <= previous
                || series_id >= next_series_id
                || metric_id as usize >= metric_count
                || pair_count > (bytes.len() - *pos) / 8
            {
                return Err(invalid());
            }
            previous = series_id;
            let mut label_pairs = Vec::with_capacity(pair_count);
            for _ in 0..pair_count {
                let name_id = read_u32(bytes, pos)?;
                let value_id = read_u32(bytes, pos)?;
                if name_id as usize >= label_name_count || value_id as usize >= label_value_count {
                    return Err(invalid());
                }
                label_pairs.push(LabelPairId { name_id, value_id });
            }
            label_pairs.sort_unstable();
            if label_pairs.windows(2).any(|w| w[0].name_id == w[1].name_id) {
                return Err(invalid());
            }
            definitions.push((
                SeriesDefinition {
                    series_id,
                    metric_id,
                    label_pairs,
                    provisional: false,
                },
                value_family,
            ));
        }

        pages.finish()?;

        let registry = Self {
            next_series_id: AtomicU64::new(next_series_id),
            occupied_slots: AtomicUsize::new(definitions.len()),
            estimated_total_bytes: Arc::new(AtomicUsize::new(0)),
            postings_generation: AtomicU64::new(0),
            metric_dict: RwLock::new(metric_dict),
            label_name_dict: RwLock::new(label_name_dict),
            label_value_dict: RwLock::new(label_value_dict),
            series_shards: registry_shards(),
            series_id_shards: registry_shards(),
            all_series_shards: registry_shards(),
            metric_postings_shards: registry_shards(),
            label_postings_shards: registry_shards(),
            series_count: AtomicUsize::new(definitions.len()),
        };
        for (definition, value_family) in definitions {
            let series_id = definition.series_id;
            let key = SeriesKeyIds {
                metric_id: definition.metric_id,
                label_pairs: definition.label_pairs.clone(),
            };
            let shard_idx = Self::key_shard_idx_for_key(&key);
            {
                let mut shard = registry.series_shards[shard_idx].write();
                shard.estimated_series_bytes = shard.estimated_series_bytes.saturating_add(
                    Self::series_label_pairs_memory_bytes(&definition.label_pairs),
                );
                if let Some(value_family) = value_family {
                    shard.value_families.insert(series_id, value_family);
                    shard.estimated_series_bytes = shard
                        .estimated_series_bytes
                        .saturating_add(Self::value_family_entry_bytes());
                }
                if shard.by_key.insert(key, series_id).is_some() {
                    return Err(invalid());
                }
                shard.by_id.insert(series_id, definition);
            }
            registry.series_id_shards[Self::series_id_index_shard_idx(series_id)]
                .write()
                .series_id_to_registry_shard
                .insert(series_id, shard_idx);
        }
        registry.rebuild_postings_indexes();
        Ok(registry)
    }

    fn load_optional_from_path(path: &Path) -> Result<Option<Self>> {
        match Self::load_from_path(path) {
            Ok(registry) => Ok(Some(registry)),
            Err(TsinkError::IoWithPath { source, .. })
                if source.kind() == std::io::ErrorKind::NotFound =>
            {
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    pub fn load_incremental_state(snapshot_path: &Path) -> Result<Option<LoadedSeriesRegistry>> {
        let segment_paths = Self::incremental_segment_paths(snapshot_path)?;
        if segment_paths.is_empty() {
            return Ok(None);
        }

        let mut loaded = LoadedSeriesRegistry {
            registry: Self::new(),
            delta_series_count: 0,
        };
        for path in segment_paths {
            let registry = Self::load_from_path(&path)?;
            loaded.delta_series_count = loaded
                .delta_series_count
                .saturating_add(registry.series_count());
            loaded.registry.merge_from(&registry).map_err(|err| {
                TsinkError::DataCorruption(format!(
                    "failed to merge incremental registry segment {}: {err}",
                    path.display()
                ))
            })?;
        }

        Ok(Some(loaded))
    }

    pub(in crate::engine) fn is_incremental_segment(name: &str) -> bool {
        name.strip_prefix(REGISTRY_INCREMENTAL_SEGMENT_PREFIX)
            .and_then(|n| n.strip_suffix(REGISTRY_INCREMENTAL_SEGMENT_SUFFIX))
            .is_some_and(crate::engine::fs_utils::canonical_counter)
    }

    pub(in crate::engine) fn incremental_segment_paths(
        snapshot_path: &Path,
    ) -> Result<Vec<PathBuf>> {
        let dir_path = Self::incremental_dir(snapshot_path);
        match fs::symlink_metadata(&dir_path) {
            Ok(metadata) => {
                if !metadata.is_dir() {
                    return Err(TsinkError::UnsupportedFormat(format!(
                        "incremental registry path is not a directory: {}",
                        dir_path.display()
                    )));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => return Err(err.into()),
        }

        let mut paths = Vec::new();
        for entry in fs::read_dir(&dir_path)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if entry.file_type()?.is_file() {
                if Self::is_incremental_segment(&name) {
                    paths.push(entry.path());
                    continue;
                }
                if crate::engine::fs_utils::tmp_target(&name)
                    .is_some_and(Self::is_incremental_segment)
                {
                    continue;
                }
            }
            return Err(TsinkError::UnsupportedFormat(format!(
                "unexpected file in incremental registry: {}",
                entry.path().display()
            )));
        }
        paths.sort();
        Ok(paths)
    }

    fn allocate_incremental_segment_path(&self, dir_path: &Path) -> Result<PathBuf> {
        // A process-local counter can collide with hundreds of files left
        // by an interrupted run. Start at the registry's monotonic ID.
        let mut nonce = self.next_series_id_value();
        loop {
            let candidate = dir_path.join(format!(
                "{REGISTRY_INCREMENTAL_SEGMENT_PREFIX}{nonce:016x}{REGISTRY_INCREMENTAL_SEGMENT_SUFFIX}"
            ));
            if !path_exists_no_follow(&candidate)? {
                return Ok(candidate);
            }
            nonce = nonce.checked_add(1).ok_or_else(|| {
                TsinkError::InvalidConfiguration("registry delta number exhausted".into())
            })?;
        }
    }

    fn merge_loaded_registry(
        target: &mut Option<LoadedSeriesRegistry>,
        incoming: LoadedSeriesRegistry,
    ) -> Result<()> {
        if let Some(existing) = target.as_mut() {
            existing.registry.merge_from(&incoming.registry)?;
            existing.delta_series_count = existing
                .delta_series_count
                .saturating_add(incoming.delta_series_count);
            return Ok(());
        }

        *target = Some(incoming);
        Ok(())
    }
}

fn write_dict_entry(out: &mut Vec<u8>, id: u32, value: &str) -> Result<()> {
    let value_bytes = value.as_bytes();
    let len = u32::try_from(value_bytes.len()).map_err(|_| {
        TsinkError::InvalidConfiguration("registry dictionary string exceeds u32".to_string())
    })?;
    append_u32(out, id);
    append_u32(out, len);
    out.extend_from_slice(value_bytes);
    Ok(())
}

fn read_dictionary(
    pages: &mut pages::Reader<'_>,
    count: usize,
    allowed: std::ops::RangeInclusive<usize>,
    name: &str,
) -> Result<StringDictionary> {
    let mut dict = StringDictionary::default();
    for expected in 0..count {
        let (bytes, pos) = pages.record()?;
        let value = read_dictionary_entry(bytes, pos, expected, &allowed)?;
        if dict.intern(value, name)? as usize != expected {
            return Err(TsinkError::DataCorruption(format!(
                "duplicate {name} dictionary value at {expected}"
            )));
        }
    }
    Ok(dict)
}
