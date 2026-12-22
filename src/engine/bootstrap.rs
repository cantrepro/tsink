use super::*;
use crate::engine::segment::{LoadedSegmentIndexes, WalHighWatermark};

#[path = "bootstrap/recovery.rs"]
mod recovery;
#[cfg(test)]
#[path = "bootstrap/tests.rs"]
mod tests;

use super::config::StoragePathLayout;

pub(super) fn build_storage(config: Config) -> Result<Arc<ChunkStorage>> {
    open(config, true)
}

/// Staged copies are validated without launching background workers.
pub(super) fn open(config: Config, start_workers: bool) -> Result<Arc<ChunkStorage>> {
    directory::preflight(&config)?;
    let lock = config
        .data_path()
        .map(DataPathProcessLock::acquire)
        .transpose()?;
    let stale = directory::validate_locked(&config)?;

    let paths = StoragePathLayout::from(&config);
    let recovered = recovery::recover(&paths)?;
    let replay_from = recovered.segments.wal_replay_highwater;
    let max_checkpoint = recovered
        .segments
        .indexed_segments
        .iter()
        .map(|s| s.manifest.wal_highwater)
        .max()
        .unwrap_or_default();
    // Neither compaction nor flushing may race with initial hydration and replay.
    let mut options = ChunkStorageOptions::from(&config);
    let background = start_workers && options.background_threads_enabled;
    let defer_maintenance = background && !config.background_fail_fast;
    let compaction_interval = options.compaction_interval;
    options.background_threads_enabled = false;
    let mut storage = ChunkStorage::new_with_data_path_and_options(
        config.chunk_points,
        None,
        paths.numeric_lane_path,
        paths.blob_lane_path,
        recovered.segments.next_segment_id,
        options,
    )?;
    if let Some(lock) = lock {
        storage.install_data_path_process_lock(lock);
    }

    let hydrated = (|| -> Result<()> {
        let reconcile = recovered.registry.is_some();
        if let Some(loaded) = recovered.registry {
            storage.replace_registry_from_persisted_state(
                loaded.registry,
                loaded.delta_series_count,
            )?;
        }
        storage.load_tombstones_index()?;
        // Opening the log can trim an unpublished suffix. Verify all input
        // formats and the deletion store before allowing that or index repairs.
        storage.persisted.wal = open_wal(
            &config,
            paths.wal_path.as_deref(),
            replay_from,
            max_checkpoint,
        )?;
        if !recovered.checkpoint_registry {
            let registry = storage.catalog.registry.read();
            for segment in &recovered.segments.indexed_segments {
                crate::engine::segment::restore_missing_indexes(segment, &registry)?;
            }
        }
        storage.apply_loaded_segment_indexes(recovered.segments, reconcile)?;
        storage.replay_from_wal(replay_from)?;
        // A delta can add a definition but cannot revoke a stale binding.
        // Checkpoint removals before a new write can assign another ID to
        // the same key and leave the next WAL replay with both definitions.
        let pruned = reconcile && storage.retain_recovered_series()?;
        storage.update_visible_segment_count();
        for lane in [
            storage.persisted.numeric_lane_path.as_deref(),
            storage.persisted.blob_lane_path.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            crate::engine::segment::set::initialize(lane)?;
        }
        if let Some(path) = storage.tombstone_path() {
            crate::engine::tombstone::initialize(
                &path,
                &storage.visibility.tombstones.read(),
                &storage.catalog.registry.read(),
            )?;
        }
        directory::record_identity(&config)?;
        directory::clean_staging(stale)?;

        if !defer_maintenance {
            storage.sweep_expired_persisted_segments()?;
            storage.reconcile_live_metadata_indexes()?;
        }
        if recovered.checkpoint_registry || pruned {
            storage.checkpoint_series_registry_index()?;
        } else {
            storage.persist_series_registry_index()?;
        }
        if storage.memory_budget_value() != usize::MAX {
            storage.refresh_memory_usage();
            storage.enforce_memory_budget_if_needed()?;
        }

        Ok(())
    })();
    let storage = Arc::new(storage);
    let opened = hydrated.and_then(|()| {
        if background {
            storage.start_background_flush_thread(DEFAULT_FLUSH_INTERVAL)?;
            storage.start_background_persisted_refresh_thread()?;
            storage.start_background_compaction_thread(compaction_interval)?;
            if defer_maintenance {
                storage.schedule_startup_maintenance();
            }
        }
        Ok(())
    });
    if let Err(err) = opened {
        // Drop must never checkpoint a partially hydrated view over the original.
        storage.stop_workers_and_release()?;
        return Err(err);
    }
    Ok(storage)
}

fn open_wal(
    config: &Config,
    wal_path: Option<&Path>,
    replay_from: WalHighWatermark,
    max_checkpoint: WalHighWatermark,
) -> Result<Option<FramedWal>> {
    let Some(path) = wal_path.filter(|_| config.wal_enabled()) else {
        return Ok(None);
    };
    let wal = FramedWal::open_database_log(
        path,
        config.wal_sync_mode(),
        config.wal_buffer_size,
        max_checkpoint,
    )?;
    wal.ensure_min_highwater(replay_from)?;
    Ok(Some(wal))
}

pub(super) fn merge_loaded_segment_indexes(
    mut numeric: LoadedSegmentIndexes,
    mut blob: LoadedSegmentIndexes,
    numeric_lane_enabled: bool,
    blob_lane_enabled: bool,
) -> Result<LoadedSegmentIndexes> {
    let mut series_by_id = BTreeMap::new();
    for series in numeric.series.drain(..) {
        series_by_id.insert(series.series_id, series);
    }

    for series in blob.series.drain(..) {
        match series_by_id.get(&series.series_id) {
            Some(existing)
                if existing.metric == series.metric && existing.labels == series.labels => {}
            Some(_) => {
                return Err(TsinkError::DataCorruption(format!(
                    "series id {} conflicts across lane segment families",
                    series.series_id
                )));
            }
            None => {
                series_by_id.insert(series.series_id, series);
            }
        }
    }

    let numeric_has_segments = !numeric.indexed_segments.is_empty();
    let blob_has_segments = !blob.indexed_segments.is_empty();

    let mut indexed_segments = numeric.indexed_segments;
    indexed_segments.append(&mut blob.indexed_segments);
    indexed_segments.sort_by_key(|segment| (segment.manifest.level, segment.manifest.segment_id));

    let replay_highwater = match (numeric_lane_enabled, blob_lane_enabled) {
        (true, true) => match (numeric_has_segments, blob_has_segments) {
            (true, true) => numeric.wal_replay_highwater.min(blob.wal_replay_highwater),
            _ => WalHighWatermark::default(),
        },
        (true, false) => numeric.wal_replay_highwater,
        (false, true) => blob.wal_replay_highwater,
        (false, false) => WalHighWatermark::default(),
    };

    Ok(LoadedSegmentIndexes {
        next_segment_id: numeric.next_segment_id.max(blob.next_segment_id).max(1),
        series: series_by_id.into_values().collect(),
        indexed_segments,
        wal_replay_highwater: replay_highwater,
    })
}
