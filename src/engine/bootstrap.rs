use super::*;
use crate::engine::fs_utils::{
    copy_dir_contents, path_exists_no_follow, remove_path_if_exists_and_sync_parent,
    rename_and_sync_parents, stage_dir_path, sync_dir,
};
use crate::engine::segment::{LoadedSegmentIndexes, WalHighWatermark};

#[path = "bootstrap/recovery.rs"]
mod recovery;
#[cfg(test)]
#[path = "bootstrap/tests.rs"]
mod tests;

use super::config::StoragePathLayout;

pub(super) fn build_storage(config: Config) -> Result<Arc<ChunkStorage>> {
    directory::preflight(&config)?;
    let lock = config
        .data_path()
        .map(DataPathProcessLock::acquire)
        .transpose()?;
    directory::validate_locked(&config)?;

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
    let wal = open_wal(&config, &paths, replay_from, max_checkpoint)?;

    // Neither compaction nor flushing may race with initial hydration and replay.
    let mut options = ChunkStorageOptions::from(&config);
    let background = options.background_threads_enabled;
    let compaction_interval = options.compaction_interval;
    options.background_threads_enabled = false;
    let storage = Arc::new(ChunkStorage::new_with_data_path_and_options(
        config.chunk_points,
        wal,
        paths.numeric_lane_path,
        paths.blob_lane_path,
        recovered.segments.next_segment_id,
        options,
    )?);
    if let Some(lock) = lock {
        storage.install_data_path_process_lock(lock);
    }

    let opened = (|| -> Result<()> {
        let reconcile = recovered.registry.is_some();
        if let Some(loaded) = recovered.registry {
            storage.replace_registry_from_persisted_state(
                loaded.registry,
                loaded.delta_series_count,
            )?;
        }
        storage.load_tombstones_index()?;
        storage.apply_loaded_segment_indexes(recovered.segments, reconcile)?;
        storage.replay_from_wal(replay_from)?;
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
        if let Some(root) = config.data_path() {
            directory::clean_staging(root)?;
        }

        let defer_maintenance = background && !config.background_fail_fast;
        if !defer_maintenance {
            storage.sweep_expired_persisted_segments()?;
            storage.reconcile_live_metadata_indexes()?;
        }
        if recovered.checkpoint_registry {
            storage.checkpoint_series_registry_index()?;
        } else {
            storage.persist_series_registry_index()?;
        }
        if storage.memory_budget_value() != usize::MAX {
            storage.refresh_memory_usage();
            storage.enforce_memory_budget_if_needed()?;
        }

        if background {
            storage.start_background_flush_thread(DEFAULT_FLUSH_INTERVAL)?;
            storage.start_background_persisted_refresh_thread()?;
            storage.start_background_compaction_thread(compaction_interval)?;
            if defer_maintenance {
                storage.schedule_startup_maintenance();
            }
        }
        Ok(())
    })();
    if let Err(err) = opened {
        // Drop must never checkpoint a partially hydrated view over the original.
        storage
            .coordination
            .lifecycle
            .store(STORAGE_CLOSED, Ordering::SeqCst);
        storage.notify_background_threads();
        storage.join_background_threads()?;
        return Err(err);
    }
    Ok(storage)
}

fn open_wal(
    config: &Config,
    paths: &StoragePathLayout,
    replay_from: WalHighWatermark,
    max_checkpoint: WalHighWatermark,
) -> Result<Option<FramedWal>> {
    let Some(path) = paths.wal_path.as_ref().filter(|_| config.wal_enabled()) else {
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

pub(super) fn restore_storage_from_snapshot(snapshot_path: &Path, data_path: &Path) -> Result<()> {
    if snapshot_path == data_path {
        return Err(TsinkError::InvalidConfiguration(
            "snapshot and restore paths must differ".to_string(),
        ));
    }

    let snapshot_meta =
        std::fs::symlink_metadata(snapshot_path).map_err(|err| TsinkError::IoWithPath {
            path: snapshot_path.to_path_buf(),
            source: err,
        })?;
    if !snapshot_meta.is_dir() {
        return Err(TsinkError::InvalidConfiguration(format!(
            "snapshot path is not a directory: {}",
            snapshot_path.display()
        )));
    }

    let Some(parent) = data_path.parent() else {
        return Err(TsinkError::InvalidConfiguration(format!(
            "restore target has no parent directory: {}",
            data_path.display()
        )));
    };
    std::fs::create_dir_all(parent)?;

    let staging = stage_dir_path(data_path, "restore-staging")?;
    std::fs::create_dir_all(&staging)?;
    if let Err(err) = copy_dir_contents(snapshot_path, &staging) {
        let _ = remove_path_if_exists_and_sync_parent(&staging);
        return Err(err);
    }

    sync_dir(&staging)?;

    let backup = if path_exists_no_follow(data_path)? {
        Some(stage_dir_path(data_path, "restore-backup")?)
    } else {
        None
    };

    if let Some(backup_path) = backup.as_ref() {
        if let Err(err) = rename_and_sync_parents(data_path, backup_path) {
            let _ = remove_path_if_exists_and_sync_parent(&staging);
            return Err(err);
        }
    }

    if let Err(activate_err) = rename_and_sync_parents(&staging, data_path) {
        let mut rollback_err = None;
        if let Some(backup_path) = backup.as_ref() {
            if let Err(err) = rename_and_sync_parents(backup_path, data_path) {
                rollback_err = Some(err);
            }
        }
        let _ = remove_path_if_exists_and_sync_parent(&staging);

        if let Some(rollback_err) = rollback_err {
            return Err(TsinkError::Other(format!(
                "restore activation failed: {activate_err}; rollback failed: {rollback_err}"
            )));
        }
        return Err(activate_err);
    }

    if let Some(backup_path) = backup {
        if let Err(cleanup_err) = remove_path_if_exists_and_sync_parent(&backup_path) {
            return Err(TsinkError::Other(format!(
                "restore succeeded but failed to remove backup {}: {cleanup_err}",
                backup_path.display()
            )));
        }
    }

    Ok(())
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
