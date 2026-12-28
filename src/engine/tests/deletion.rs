use std::path::Path;

use super::*;
use crate::engine::tombstone::{
    referenced_tombstone_shard_files, TombstoneRange, TOMBSTONES_FILE_NAME,
};

fn clear_persisted_segments_but_keep_tombstones(data_path: &Path) {
    // Model a successful physical purge. A missing committed segment or
    // inventory is now corruption and is tested separately on public open.
    for lane in [NUMERIC_LANE_ROOT, BLOB_LANE_ROOT] {
        let base = data_path.join(lane);
        let roots = crate::engine::segment::list_segment_dirs(&base).unwrap();
        crate::engine::segment::set::publish(&base, &[], &roots).unwrap();
        for root in roots {
            crate::engine::segment::retire_segment(&root).unwrap();
        }
    }
}

fn current_unix_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

fn retention_storage_at_time(root: Option<&Path>, now: i64, retention_window: i64) -> ChunkStorage {
    let mut options = super::base_storage_test_options(TimestampPrecision::Seconds, Some(now));
    options.retention_window = retention_window;
    ChunkStorage::new_with_data_path_and_options(
        1,
        None,
        root.map(|path| path.join(NUMERIC_LANE_ROOT)),
        root.map(|path| path.join(BLOB_LANE_ROOT)),
        1,
        options,
    )
    .unwrap()
}

#[test]
fn mask_series_tombstones_selected_time_range() {
    let storage = builder_at_time(3)
        .with_timestamp_precision(TimestampPrecision::Milliseconds)
        .build()
        .unwrap();
    let labels = vec![Label::new("host", "a")];

    storage
        .insert_rows(&[
            Row::with_labels("cpu_usage", labels.clone(), DataPoint::new(1, 1.0)),
            Row::with_labels("cpu_usage", labels.clone(), DataPoint::new(2, 2.0)),
            Row::with_labels("cpu_usage", labels.clone(), DataPoint::new(3, 3.0)),
        ])
        .unwrap();

    let selection = SeriesSelection::new()
        .with_metric("cpu_usage")
        .with_matcher(SeriesMatcher::equal("host", "a"))
        .with_range(2..4);
    let result = storage
        .mask_series(&selection)
        .expect("mask_series should succeed");
    assert_eq!(result.matched_series, 1);
    assert_eq!(result.tombstones_applied, 1);

    let points = storage.select("cpu_usage", &labels, 0, 10).unwrap();
    assert_eq!(points, vec![DataPoint::new(1, 1.0)]);
}

#[test]
fn concurrent_masks_merge_tombstones_at_the_visibility_boundary() {
    use std::sync::{Arc, Barrier};
    use std::thread;

    let storage = Arc::new(retention_storage_at_time(None, 4, i64::MAX));
    let labels = vec![Label::new("host", "a")];
    storage
        .insert_rows(&[
            Row::with_labels(
                "concurrent_delete_metric",
                labels.clone(),
                DataPoint::new(1, 1.0),
            ),
            Row::with_labels(
                "concurrent_delete_metric",
                labels.clone(),
                DataPoint::new(2, 2.0),
            ),
            Row::with_labels(
                "concurrent_delete_metric",
                labels.clone(),
                DataPoint::new(3, 3.0),
            ),
        ])
        .unwrap();

    let ready = Arc::new(Barrier::new(2));
    storage.set_tombstone_pre_publication_hook({
        let ready = Arc::clone(&ready);
        move || {
            ready.wait();
        }
    });

    let first_storage = Arc::clone(&storage);
    let first = thread::spawn(move || {
        first_storage.mask_series(
            &SeriesSelection::new()
                .with_metric("concurrent_delete_metric")
                .with_range(1..2),
        )
    });
    let second_storage = Arc::clone(&storage);
    let second = thread::spawn(move || {
        second_storage.mask_series(
            &SeriesSelection::new()
                .with_metric("concurrent_delete_metric")
                .with_range(3..4),
        )
    });

    assert_eq!(first.join().unwrap().unwrap().tombstones_applied, 1);
    assert_eq!(second.join().unwrap().unwrap().tombstones_applied, 1);
    storage.clear_tombstone_pre_publication_hook();

    assert_eq!(
        storage
            .select("concurrent_delete_metric", &labels, 0, 5)
            .unwrap(),
        vec![DataPoint::new(2, 2.0)],
        "concurrent delete publications must preserve both disjoint tombstone ranges",
    );
}

#[test]
fn mask_series_without_time_range_tombstones_all_matching_series() {
    let storage = builder_at_time(1)
        .with_timestamp_precision(TimestampPrecision::Milliseconds)
        .build()
        .unwrap();
    let labels_a = vec![Label::new("host", "a")];
    let labels_b = vec![Label::new("host", "b")];

    storage
        .insert_rows(&[
            Row::with_labels(
                "http_requests_total",
                labels_a.clone(),
                DataPoint::new(1, 1.0),
            ),
            Row::with_labels(
                "http_requests_total",
                labels_b.clone(),
                DataPoint::new(1, 2.0),
            ),
            Row::with_labels("other_metric", labels_a.clone(), DataPoint::new(1, 3.0)),
        ])
        .unwrap();

    let selection = SeriesSelection::new().with_metric("http_requests_total");
    let result = storage
        .mask_series(&selection)
        .expect("mask_series should succeed");
    assert_eq!(result.matched_series, 2);

    assert!(storage
        .select("http_requests_total", &labels_a, 0, 10)
        .unwrap()
        .is_empty());
    assert!(storage
        .select("http_requests_total", &labels_b, 0, 10)
        .unwrap()
        .is_empty());
    assert_eq!(
        storage.select("other_metric", &labels_a, 0, 10).unwrap(),
        vec![DataPoint::new(1, 3.0)]
    );
}

#[test]
fn mask_series_reports_zero_tombstones_applied_for_idempotent_matches() {
    let storage = retention_storage_at_time(None, 1, i64::MAX);
    let labels = vec![Label::new("host", "a")];

    storage
        .insert_rows(&[Row::with_labels(
            "idempotent_delete_metric",
            labels.clone(),
            DataPoint::new(1, 1.0),
        )])
        .unwrap();

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing("idempotent_delete_metric", &labels)
        .unwrap()
        .series_id;
    storage
        .refresh_series_visible_timestamp_cache(std::iter::once(series_id))
        .unwrap();

    // Seed an already-covered tombstone without republishing visibility so the selector still
    // matches and the result accounting has to distinguish matches from applied changes.
    storage.visibility.tombstones.write().insert(
        series_id,
        vec![TombstoneRange {
            start: i64::MIN,
            end: i64::MAX,
        }],
    );

    let result = storage
        .mask_series(&SeriesSelection::new().with_metric("idempotent_delete_metric"))
        .unwrap();
    assert_eq!(result.matched_series, 1);
    assert_eq!(result.tombstones_applied, 0);
}

#[test]
fn mask_series_reports_only_changed_tombstones_for_mixed_matches() {
    let storage = retention_storage_at_time(None, 1, i64::MAX);
    let labels_a = vec![Label::new("host", "a")];
    let labels_b = vec![Label::new("host", "b")];

    storage
        .insert_rows(&[
            Row::with_labels(
                "mixed_delete_metric",
                labels_a.clone(),
                DataPoint::new(1, 1.0),
            ),
            Row::with_labels(
                "mixed_delete_metric",
                labels_b.clone(),
                DataPoint::new(1, 2.0),
            ),
        ])
        .unwrap();

    let series_id_a = storage
        .catalog
        .registry
        .read()
        .resolve_existing("mixed_delete_metric", &labels_a)
        .unwrap()
        .series_id;
    let series_id_b = storage
        .catalog
        .registry
        .read()
        .resolve_existing("mixed_delete_metric", &labels_b)
        .unwrap()
        .series_id;
    storage
        .refresh_series_visible_timestamp_cache([series_id_a, series_id_b])
        .unwrap();

    storage.visibility.tombstones.write().insert(
        series_id_a,
        vec![TombstoneRange {
            start: i64::MIN,
            end: i64::MAX,
        }],
    );

    let result = storage
        .mask_series(&SeriesSelection::new().with_metric("mixed_delete_metric"))
        .unwrap();
    assert_eq!(result.matched_series, 2);
    assert_eq!(result.tombstones_applied, 1);
}

#[test]
fn deleting_newest_bounded_sample_repairs_recency_reference() {
    let now = current_unix_seconds();
    let older = now - 16;
    let current = now;
    let future = now + 30 * 24 * 3600;
    let storage = retention_storage_at_time(None, older, 15);

    storage.set_current_time_override(older);
    storage
        .insert_rows(&[Row::new(
            "delete_recency_metric",
            DataPoint::new(older, 1.0),
        )])
        .unwrap();
    storage.set_current_time_override(current);
    storage
        .insert_rows(&[Row::new(
            "delete_recency_metric",
            DataPoint::new(current, 2.0),
        )])
        .unwrap();
    storage
        .insert_rows(&[Row::new(
            "delete_recency_metric",
            DataPoint::new(future, 3.0),
        )])
        .unwrap();

    assert_eq!(
        storage
            .select("delete_recency_metric", &[], older - 1, future + 1)
            .unwrap(),
        vec![DataPoint::new(current, 2.0), DataPoint::new(future, 3.0)]
    );
    assert_eq!(
        storage
            .observability_snapshot()
            .retention
            .recency_reference_timestamp,
        Some(now)
    );

    storage
        .mask_series(
            &SeriesSelection::new()
                .with_metric("delete_recency_metric")
                .with_range(current..current + 1),
        )
        .unwrap();

    assert_eq!(
        storage
            .select("delete_recency_metric", &[], older - 1, future + 1)
            .unwrap(),
        vec![DataPoint::new(future, 3.0)]
    );
    assert_eq!(
        storage
            .observability_snapshot()
            .retention
            .recency_reference_timestamp,
        Some(now)
    );
}

#[test]
fn mask_series_tombstones_persist_across_restart() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];
    let data_path = temp_dir.path().join("data");

    {
        let storage = builder_at_time(2)
            .with_data_path(&data_path)
            .with_timestamp_precision(TimestampPrecision::Milliseconds)
            .build()
            .unwrap();

        storage
            .insert_rows(&[
                Row::with_labels("restart_metric", labels.clone(), DataPoint::new(1, 1.0)),
                Row::with_labels("restart_metric", labels.clone(), DataPoint::new(2, 2.0)),
            ])
            .unwrap();

        storage
            .mask_series(
                &SeriesSelection::new()
                    .with_metric("restart_metric")
                    .with_matcher(SeriesMatcher::equal("host", "a"))
                    .with_range(1..2),
            )
            .unwrap();
        storage.close().unwrap();
    }

    let numeric_tombstones_path = data_path.join(NUMERIC_LANE_ROOT).join(TOMBSTONES_FILE_NAME);
    let blob_tombstones_path = data_path.join(BLOB_LANE_ROOT).join(TOMBSTONES_FILE_NAME);
    assert!(numeric_tombstones_path.exists());
    assert!(!blob_tombstones_path.exists());
    let reopened = builder_at_time(2)
        .with_data_path(&data_path)
        .with_timestamp_precision(TimestampPrecision::Milliseconds)
        .build()
        .unwrap();
    let points = reopened.select("restart_metric", &labels, 0, 10).unwrap();
    assert_eq!(points, vec![DataPoint::new(2, 2.0)]);
    reopened.close().unwrap();
}

#[test]
fn repeated_masks_rewrite_only_changed_tombstone_shards_and_survive_restart() {
    let temp_dir = TempDir::new().unwrap();
    let data_path = temp_dir.path().join("data");
    let labels_a = vec![Label::new("host", "a")];
    let labels_b = vec![Label::new("host", "b")];

    {
        let storage = builder_at_time(4)
            .with_data_path(&data_path)
            .with_timestamp_precision(TimestampPrecision::Milliseconds)
            .build()
            .unwrap();

        storage
            .insert_rows(&[
                Row::with_labels(
                    "repeat_delete_metric",
                    labels_a.clone(),
                    DataPoint::new(1, 1.0),
                ),
                Row::with_labels(
                    "repeat_delete_metric",
                    labels_a.clone(),
                    DataPoint::new(2, 2.0),
                ),
                Row::with_labels(
                    "repeat_delete_metric",
                    labels_b.clone(),
                    DataPoint::new(1, 3.0),
                ),
                Row::with_labels(
                    "repeat_delete_metric",
                    labels_b.clone(),
                    DataPoint::new(2, 4.0),
                ),
            ])
            .unwrap();

        storage
            .mask_series(
                &SeriesSelection::new()
                    .with_metric("repeat_delete_metric")
                    .with_matcher(SeriesMatcher::equal("host", "a"))
                    .with_range(0..3),
            )
            .unwrap();

        let tombstones_path = data_path.join(NUMERIC_LANE_ROOT).join(TOMBSTONES_FILE_NAME);
        let shard_files_after_first = referenced_tombstone_shard_files(&tombstones_path).unwrap();
        let first_touched_shard = shard_files_after_first
            .iter()
            .position(Option::is_some)
            .expect("first delete should materialize exactly one shard");
        assert_eq!(
            shard_files_after_first.iter().flatten().count(),
            1,
            "first delete should only materialize one shard"
        );

        storage
            .mask_series(
                &SeriesSelection::new()
                    .with_metric("repeat_delete_metric")
                    .with_matcher(SeriesMatcher::equal("host", "b"))
                    .with_range(2..3),
            )
            .unwrap();

        let shard_files_after_second = referenced_tombstone_shard_files(&tombstones_path).unwrap();
        let second_touched_shard = shard_files_after_second
            .iter()
            .enumerate()
            .find_map(|(idx, file_name)| {
                (file_name.is_some() && shard_files_after_first[idx].is_none()).then_some(idx)
            })
            .expect("second delete should only touch one additional shard");
        assert_eq!(
            shard_files_after_second.iter().flatten().count(),
            2,
            "second delete should only add the newly touched shard"
        );
        assert_eq!(
            shard_files_after_second[first_touched_shard],
            shard_files_after_first[first_touched_shard],
            "untouched shard should keep the same file"
        );
        assert_ne!(
            shard_files_after_second[second_touched_shard],
            shard_files_after_first[second_touched_shard],
            "newly touched shard should get a new file"
        );

        let repeated = storage
            .mask_series(
                &SeriesSelection::new()
                    .with_metric("repeat_delete_metric")
                    .with_matcher(SeriesMatcher::equal("host", "b"))
                    .with_range(2..3),
            )
            .unwrap();
        assert_eq!(repeated.matched_series, 0);
        assert_eq!(repeated.tombstones_applied, 0);
        assert_eq!(
            referenced_tombstone_shard_files(&tombstones_path).unwrap(),
            shard_files_after_second,
            "repeating an already-covered delete should not rewrite shard files"
        );
        storage.close().unwrap();
    }

    let reopened = builder_at_time(4)
        .with_data_path(&data_path)
        .with_timestamp_precision(TimestampPrecision::Milliseconds)
        .build()
        .unwrap();
    assert!(reopened
        .select("repeat_delete_metric", &labels_a, 0, 10)
        .unwrap()
        .is_empty());
    assert_eq!(
        reopened
            .select("repeat_delete_metric", &labels_b, 0, 10)
            .unwrap(),
        vec![DataPoint::new(1, 3.0)]
    );
    reopened.close().unwrap();
}

#[test]
fn restart_without_registry_snapshot_keeps_tombstoned_series_ids_reserved() {
    let temp_dir = TempDir::new().unwrap();
    let data_path = temp_dir.path().join("data");
    let deleted_labels = vec![Label::new("host", "deleted")];
    let replacement_labels = vec![Label::new("host", "replacement")];

    {
        let storage = builder_at_time(10)
            .with_data_path(&data_path)
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_durability(crate::Durability::NoWal)
            .build()
            .unwrap();

        storage
            .insert_rows(&[Row::with_labels(
                "deleted_identity_metric",
                deleted_labels.clone(),
                DataPoint::new(10, 1.0),
            )])
            .unwrap();
        storage
            .mask_series(
                &SeriesSelection::new()
                    .with_metric("deleted_identity_metric")
                    .with_matcher(SeriesMatcher::equal("host", "deleted")),
            )
            .unwrap();
        storage.close().unwrap();
    }

    let numeric_tombstones_path = data_path.join(NUMERIC_LANE_ROOT).join(TOMBSTONES_FILE_NAME);
    assert!(numeric_tombstones_path.exists());
    clear_persisted_segments_but_keep_tombstones(&data_path);
    let checkpoint_path = data_path.join(SERIES_INDEX_FILE_NAME);
    let delta_dir = SeriesRegistry::incremental_dir(&checkpoint_path);
    let _ = std::fs::remove_file(&checkpoint_path);
    let _ = std::fs::remove_dir_all(&delta_dir);

    let replacement = deleted_labels.clone();
    let reopened = builder_at_time(11)
        .with_data_path(&data_path)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_durability(crate::Durability::NoWal)
        .build()
        .unwrap();
    assert!(matches!(
        reopened.insert_rows(&[Row::with_labels(
            "deleted_identity_metric",
            replacement.clone(),
            DataPoint::new(10, 3.0),
        )]),
        Err(TsinkError::RangeMasked { timestamp: 10 })
    ));
    assert!(reopened
        .select("deleted_identity_metric", &replacement, 0, 20)
        .unwrap()
        .is_empty());
    reopened
        .insert_rows(&[Row::with_labels(
            "replacement_identity_metric",
            replacement_labels.clone(),
            DataPoint::new(11, 2.0),
        )])
        .unwrap();

    assert_eq!(
        reopened
            .select("replacement_identity_metric", &replacement_labels, 0, 20)
            .unwrap(),
        vec![DataPoint::new(11, 2.0)]
    );
    reopened.close().unwrap();
}

#[test]
fn masked_bounded_anchor_rebuilds_recency_across_restart() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let now = current_unix_seconds();
    let older = now - 16;
    let current = now;
    let future = now + 30 * 24 * 3600;

    {
        let storage = retention_storage_at_time(Some(temp_dir.path()), older, 15);

        storage.set_current_time_override(older);
        storage
            .insert_rows(&[Row::new(
                "restart_delete_recency_metric",
                DataPoint::new(older, 1.0),
            )])
            .unwrap();
        storage.set_current_time_override(current);
        storage
            .insert_rows(&[Row::new(
                "restart_delete_recency_metric",
                DataPoint::new(current, 2.0),
            )])
            .unwrap();
        storage
            .insert_rows(&[Row::new(
                "restart_delete_recency_metric",
                DataPoint::new(future, 3.0),
            )])
            .unwrap();
        storage
            .mask_series(
                &SeriesSelection::new()
                    .with_metric("restart_delete_recency_metric")
                    .with_range(current..current + 1),
            )
            .unwrap();

        assert_eq!(
            storage
                .observability_snapshot()
                .retention
                .recency_reference_timestamp,
            Some(current)
        );
        storage.close().unwrap();
    }

    let reopened = builder_at_time(current)
        .with_data_path(temp_dir.path())
        .with_retention(Duration::from_secs(15))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    assert_eq!(
        reopened
            .select("restart_delete_recency_metric", &[], older - 1, future + 1)
            .unwrap(),
        vec![DataPoint::new(future, 3.0)]
    );
    assert_eq!(
        reopened
            .observability_snapshot()
            .retention
            .recency_reference_timestamp,
        Some(current)
    );
    reopened.close().unwrap();
}

#[test]
fn metadata_queries_reuse_cached_tombstone_liveness_without_persisted_payloads() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];
    let expected_series = MetricSeries {
        name: "cpu_usage".to_string(),
        labels: labels.clone(),
    };
    let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Milliseconds, 1);

    storage
        .insert_rows(&[
            Row::with_labels("cpu_usage", labels.clone(), DataPoint::new(1, 1.0)),
            Row::with_labels("cpu_usage", labels.clone(), DataPoint::new(2, 2.0)),
            Row::with_labels("cpu_usage", labels.clone(), DataPoint::new(3, 3.0)),
        ])
        .unwrap();
    storage.flush_all_active().unwrap();
    assert!(storage.persist_segment().unwrap());

    storage
        .mask_series(
            &SeriesSelection::new()
                .with_metric("cpu_usage")
                .with_matcher(SeriesMatcher::equal("host", "a"))
                .with_range(2..4),
        )
        .unwrap();

    for shard in &storage.chunks.sealed_chunks {
        shard.write().clear();
    }
    storage
        .persisted
        .persisted_index
        .write()
        .segment_maps
        .clear();

    assert_eq!(
        storage.list_metrics().unwrap(),
        vec![expected_series.clone()]
    );
    assert_eq!(
        storage
            .select_series(&SeriesSelection::new().with_metric("cpu_usage"))
            .unwrap(),
        vec![expected_series],
    );
}

#[test]
fn metadata_queries_rebuild_tombstone_liveness_cache_across_restart() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];
    let expected_series = MetricSeries {
        name: "cpu_usage".to_string(),
        labels: labels.clone(),
    };

    {
        let storage =
            persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Milliseconds, 1);

        storage
            .insert_rows(&[
                Row::with_labels("cpu_usage", labels.clone(), DataPoint::new(1, 1.0)),
                Row::with_labels("cpu_usage", labels.clone(), DataPoint::new(2, 2.0)),
                Row::with_labels("cpu_usage", labels.clone(), DataPoint::new(3, 3.0)),
            ])
            .unwrap();
        storage.flush_all_active().unwrap();
        assert!(storage.persist_segment().unwrap());

        storage
            .mask_series(
                &SeriesSelection::new()
                    .with_metric("cpu_usage")
                    .with_matcher(SeriesMatcher::equal("host", "a"))
                    .with_range(2..4),
            )
            .unwrap();
        storage.close().unwrap();
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Milliseconds, 1);
    for shard in &reopened.chunks.sealed_chunks {
        shard.write().clear();
    }
    reopened
        .persisted
        .persisted_index
        .write()
        .segment_maps
        .clear();

    assert_eq!(
        reopened.list_metrics().unwrap(),
        vec![expected_series.clone()]
    );
    assert_eq!(
        reopened
            .select_series(&SeriesSelection::new().with_metric("cpu_usage"))
            .unwrap(),
        vec![expected_series],
    );
    reopened.close().unwrap();
}

#[test]
fn mask_series_blocks_point_queries_until_visibility_refresh_commits() {
    use std::sync::mpsc;
    use std::sync::{Arc, Mutex};
    use std::thread;

    let storage = Arc::new(
        ChunkStorage::new_with_data_path_and_options(
            2,
            None,
            None,
            None,
            1,
            ChunkStorageOptions {
                timestamp_precision: TimestampPrecision::Milliseconds,
                retention_enforced: false,
                background_threads_enabled: false,
                ..ChunkStorageOptions::default()
            },
        )
        .unwrap(),
    );
    let labels = vec![Label::new("host", "a")];
    let expected_series = MetricSeries {
        name: "visibility_delete_metric".to_string(),
        labels: labels.clone(),
    };

    storage
        .insert_rows(&[
            Row::with_labels(
                "visibility_delete_metric",
                labels.clone(),
                DataPoint::new(1, 1.0),
            ),
            Row::with_labels(
                "visibility_delete_metric",
                labels.clone(),
                DataPoint::new(2, 2.0),
            ),
            Row::with_labels(
                "visibility_delete_metric",
                labels.clone(),
                DataPoint::new(3, 3.0),
            ),
        ])
        .unwrap();

    let (delete_entered_tx, delete_entered_rx) = mpsc::channel();
    let (delete_release_tx, delete_release_rx) = mpsc::channel();
    let delete_release_rx = Arc::new(Mutex::new(delete_release_rx));
    storage.set_tombstone_post_swap_pre_visibility_hook(move || {
        delete_entered_tx.send(()).unwrap();
        delete_release_rx.lock().unwrap().recv().unwrap();
    });

    let delete_storage = Arc::clone(&storage);
    let delete_thread = thread::spawn(move || {
        delete_storage.mask_series(&SeriesSelection::new().with_metric("visibility_delete_metric"))
    });

    delete_entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("delete did not reach the tombstone publication hook");

    let point_query_storage = Arc::clone(&storage);
    let point_query_labels = labels.clone();
    let (point_query_tx, point_query_rx) = mpsc::channel();
    let point_query = thread::spawn(move || {
        let result =
            point_query_storage.select("visibility_delete_metric", &point_query_labels, 0, 10);
        point_query_tx.send(result).unwrap();
    });

    let point_query_blocked = point_query_rx
        .recv_timeout(Duration::from_millis(200))
        .is_err();
    assert_eq!(
        storage
            .select_series(&SeriesSelection::new().with_metric("visibility_delete_metric"))
            .unwrap(),
        vec![expected_series],
        "metadata should keep serving the last published visibility snapshot until delete commits",
    );

    delete_release_tx.send(()).unwrap();
    assert!(
        point_query_blocked,
        "point query should wait for tombstone visibility publication",
    );

    let delete_result = delete_thread.join().unwrap().unwrap();
    assert_eq!(delete_result.matched_series, 1);
    assert_eq!(delete_result.tombstones_applied, 1);
    assert_eq!(
        point_query_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap(),
        Vec::<DataPoint>::new(),
    );
    point_query.join().unwrap();

    assert!(storage
        .select_series(&SeriesSelection::new().with_metric("visibility_delete_metric"))
        .unwrap()
        .is_empty());
    storage.clear_tombstone_post_swap_pre_visibility_hook();
}

#[test]
fn mask_series_reconciles_metadata_before_and_after_restart() {
    let temp_dir = TempDir::new().unwrap();
    let deleted_labels = vec![Label::new("host", "deleted")];
    let retained_labels = vec![Label::new("host", "retained")];

    {
        let storage = builder_at_time(1_000)
            .with_data_path(temp_dir.path())
            .with_timestamp_precision(TimestampPrecision::Milliseconds)
            .build()
            .unwrap();

        storage
            .insert_rows(&[
                Row::with_labels("cpu_usage", deleted_labels.clone(), DataPoint::new(0, 1.0)),
                Row::with_labels(
                    "cpu_usage",
                    deleted_labels.clone(),
                    DataPoint::new(1_000, 3.0),
                ),
                Row::with_labels(
                    "memory_usage",
                    retained_labels.clone(),
                    DataPoint::new(0, 5.0),
                ),
            ])
            .unwrap();

        storage
            .mask_series(
                &SeriesSelection::new()
                    .with_metric("cpu_usage")
                    .with_matcher(SeriesMatcher::equal(
                        "host",
                        deleted_labels[0].value.clone(),
                    )),
            )
            .unwrap();

        assert_eq!(
            storage.list_metrics().unwrap(),
            vec![MetricSeries {
                name: "memory_usage".to_string(),
                labels: retained_labels.clone(),
            }]
        );
        assert!(storage
            .select_series(&SeriesSelection::new().with_metric("cpu_usage"))
            .unwrap()
            .is_empty());

        storage.close().unwrap();
    }

    let reopened = builder_at_time(1_000)
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Milliseconds)
        .build()
        .unwrap();

    assert_eq!(
        reopened.list_metrics().unwrap(),
        vec![MetricSeries {
            name: "memory_usage".to_string(),
            labels: retained_labels.clone(),
        }]
    );
    assert!(reopened
        .select_series(&SeriesSelection::new().with_metric("cpu_usage"))
        .unwrap()
        .is_empty());

    reopened.close().unwrap();
}

#[test]
fn mixed_lane_mask_remains_atomic_after_marker_sync_failure() {
    let dir = TempDir::new().unwrap();
    let open = || {
        builder_at_time(2)
            .with_data_path(dir.path())
            .build()
            .unwrap()
    };
    let storage = open();
    storage
        .insert_rows(&[
            Row::new("amount", DataPoint::new(1, 1.0)),
            Row::new("status", DataPoint::new(1, "a")),
            Row::new("amount", DataPoint::new(2, 2.0)),
            Row::new("status", DataPoint::new(2, "b")),
        ])
        .unwrap();
    let lane = dir.path().canonicalize().unwrap().join(NUMERIC_LANE_ROOT);
    let shards = lane.join("tombstones.bin.store/shards");
    crate::engine::fs_utils::create_dir_all_synced(&shards).unwrap();
    let selection = SeriesSelection::new().with_range(1..2);
    {
        let _guard = crate::engine::fs_utils::fail_directory_sync_once(shards, "pre-publication");
        assert!(storage.mask_series(&selection).is_err());
    }
    for metric in ["amount", "status"] {
        assert_eq!(storage.select(metric, &[], 0, 3).unwrap().len(), 2);
    }
    {
        let _guard = crate::engine::fs_utils::fail_directory_sync_once(lane, "post-publication");
        assert!(matches!(
            storage.mask_series(&selection),
            Err(TsinkError::CommitUncertain { .. })
        ));
    }
    let check = |db: &ChunkStorage| {
        assert_eq!(
            db.select("amount", &[], 0, 3).unwrap(),
            [DataPoint::new(2, 2.0)]
        );
        assert_eq!(
            db.select("status", &[], 0, 3).unwrap(),
            [DataPoint::new(2, "b")]
        );
    };
    check(&storage);
    storage.sync().unwrap();
    storage.close().unwrap();
    let reopened = open();
    check(&reopened);
    reopened.close().unwrap();
}

#[test]
fn missing_or_damaged_mask_state_does_not_resurrect_points() {
    let dir = TempDir::new().unwrap();
    let open = || builder_at_time(2).with_data_path(dir.path()).build();
    let storage = open().unwrap();
    storage
        .insert_rows(&[Row::new("hidden", DataPoint::new(1, 1u64))])
        .unwrap();
    storage.mask_series(&SeriesSelection::new()).unwrap();
    storage.close().unwrap();
    let lane = dir.path().join(NUMERIC_LANE_ROOT);
    let path = lane.join(TOMBSTONES_FILE_NAME);
    let name = referenced_tombstone_shard_files(&path)
        .unwrap()
        .into_iter()
        .flatten()
        .next()
        .unwrap();
    let shard = lane.join("tombstones.bin.store/shards").join(name);
    for part in [path, shard] {
        let mut bytes = std::fs::read(&part).unwrap();
        std::fs::remove_file(&part).unwrap();
        assert!(open().is_err());
        assert!(!part.exists());
        bytes[8] ^= 1;
        std::fs::write(&part, &bytes).unwrap();
        assert!(open().is_err());
        assert_eq!(std::fs::read(&part).unwrap(), bytes);
        bytes[8] ^= 1;
        std::fs::write(&part, &bytes).unwrap();
    }
    let reopened = open().unwrap();
    assert!(reopened.select("hidden", &[], 0, 5).unwrap().is_empty());
    reopened.close().unwrap();
}

#[test]
fn exact_mask_resolves_a_reintroduced_key_after_draining_writers() -> crate::Result<()> {
    use std::sync::{mpsc, Mutex};
    for disk in [false, true] {
        let root = TempDir::new()?;
        let mut cfg = Config::new().with_cardinality_limit(1);
        if disk {
            cfg = cfg.with_data_path(root.path());
        }
        let storage = super::super::bootstrap::open(cfg, false)?;
        let db = crate::Database::from_storage(storage.clone());
        let key = MetricSeries {
            name: "m".into(),
            labels: vec![Label::new("a", "")],
        };
        db.insert_labeled("m", &key.labels, 10, 1_i64)?;
        let old = db.query("m").labels(&key.labels).iter()?;

        let timeout = Duration::from_secs(10);
        let (ready, started) = mpsc::channel();
        let (resume, paused) = mpsc::channel();
        let paused = Mutex::new(paused);
        storage.set_tombstone_pre_publication_hook(move || {
            ready.send(()).unwrap();
            paused.lock().unwrap().recv_timeout(timeout).unwrap();
        });
        let masker = db.clone();
        let target = key.clone();
        let task = std::thread::spawn(move || masker.mask_exact(&target, 10..20));
        started.recv_timeout(timeout).unwrap();
        assert_eq!(db.delete_exact(&key, 10..20)?.matched_series, 1);
        assert_eq!(db.stats().series, 0);
        db.insert_labeled("m", &key.labels, 11, "new")?;
        resume.send(()).unwrap();
        assert_eq!(task.join().unwrap()?.matched_series, 1);
        storage.clear_tombstone_pre_publication_hook();

        assert_eq!(db.masked_ranges(&key)?, vec![10..20]);
        assert!(db.query("m").labels(&key.labels).collect()?.is_empty());
        assert!(matches!(
            db.insert_labeled("m", &key.labels, 19, "again"),
            Err(TsinkError::RangeMasked { timestamp: 19 })
        ));
        assert_eq!(
            old.collect::<crate::Result<Vec<_>>>()?,
            [DataPoint::new(10, 1_i64)]
        );
        db.close()?;
    }
    Ok(())
}

#[test]
fn compaction_preserves_masked_identities_without_visible_samples() -> crate::Result<()> {
    let dir = TempDir::new()?;
    let config = Config::new()
        .with_cardinality_limit(3)
        .with_data_path(dir.path());
    let storage = super::super::bootstrap::open(config.clone(), false)?;
    let db = crate::Database::from_storage(Arc::clone(&storage));
    let keys = ["amount", "note"].map(|metric| MetricSeries {
        name: metric.to_owned(),
        labels: vec![Label::new("a", "")],
    });
    for ts in 0..8 {
        db.insert_labeled("amount", &keys[0].labels, ts, ts)?;
        db.insert_labeled("note", &keys[1].labels, ts, "secret")?;
        db.insert("amount", ts, ts)?;
        db.flush()?;
    }
    for key in &keys {
        db.mask_exact(key, 4..8)?;
        db.mask_exact(key, 0..4)?;
    }
    storage.compact_until_settled()?;
    storage.sync_persisted_segments_from_disk_if_dirty()?;
    assert!(db.stats().compactions > 0);
    let verify = |db: &crate::Database| -> crate::Result<()> {
        assert_eq!(db.stats().series, 3);
        assert_eq!(db.series(&SeriesSelection::new())?.len(), 1);
        assert_eq!(
            db.query("amount").collect()?,
            (0..8).map(|ts| DataPoint::new(ts, ts)).collect::<Vec<_>>()
        );
        for key in &keys {
            assert_eq!(db.masked_ranges(key)?, vec![0..8]);
            assert!(matches!(
                db.insert_labeled(&key.name, &key.labels, 7, true),
                Err(TsinkError::RangeMasked { timestamp: 7 })
            ));
        }
        Ok(())
    };
    verify(&db)?;
    db.close()?;
    let reopened = config.open(dir.path())?;
    verify(&reopened)?;
    reopened.close()
}
