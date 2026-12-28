use super::*;

fn summary_needs_exact_scan(
    summary: &super::super::super::state::SeriesVisibilitySummary,
    start: i64,
    end: i64,
) -> bool {
    if summary
        .latest_visible_timestamp
        .is_none_or(|latest| latest < start)
    {
        return false;
    }

    let mut overlaps_coarse = false;
    for range in &summary.ranges {
        if range.max_ts < start || range.min_ts >= end {
            continue;
        }
        if range.exact {
            return false;
        }
        overlaps_coarse = true;
    }

    if overlaps_coarse {
        return true;
    }
    if !summary.truncated_before_floor {
        return false;
    }
    summary
        .exhaustive_floor_inclusive
        .is_none_or(|floor| start < floor)
}

#[test]
fn select_series_time_range_uses_chunk_indexes() {
    let temp_dir = TempDir::new().unwrap();
    let now = 1_000;
    let storage = Config::new()
        .with_current_time_override_for_tests(now)
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(1)
        .build()
        .unwrap();

    storage
        .insert_rows(&[
            Row::with_labels(
                "cpu",
                vec![Label::new("host", "old")],
                DataPoint::new(10, 1.0),
            ),
            Row::with_labels(
                "cpu",
                vec![Label::new("host", "new")],
                DataPoint::new(200, 2.0),
            ),
        ])
        .unwrap();
    storage.close().unwrap();

    let reopened = Config::new()
        .with_current_time_override_for_tests(now)
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(1)
        .build()
        .unwrap();

    let selected = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_range(100..300),
        )
        .unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].name, "cpu");
    assert_eq!(selected[0].labels, vec![Label::new("host", "new")]);

    let _ = reopened.close();
}

#[test]
fn select_series_time_range_uses_visibility_summary_when_visible_cache_entries_are_missing() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let storage = ChunkStorage::new(4, None);
    let labels = vec![Label::new("host", "summary-cache-miss")];

    storage
        .insert_rows(&[
            Row::with_labels("cpu", labels.clone(), DataPoint::new(1, 1.0)),
            Row::with_labels("cpu", labels.clone(), DataPoint::new(2, 2.0)),
            Row::with_labels("cpu", labels.clone(), DataPoint::new(3, 3.0)),
        ])
        .unwrap();

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing("cpu", &labels)
        .unwrap()
        .series_id;
    storage
        .visibility
        .series_visible_max_timestamps
        .write()
        .remove(&series_id);
    storage
        .visibility
        .series_visible_bounded_max_timestamps
        .write()
        .remove(&series_id);

    let summary_uses = Arc::new(AtomicUsize::new(0));
    storage.set_metadata_time_range_summary_hook(count_calls(&summary_uses));

    assert_eq!(
        storage
            .select_series(&SeriesSelection::new().with_metric("cpu").with_range(2..3),)
            .unwrap(),
        vec![MetricSeries {
            name: "cpu".to_string(),
            labels: labels.clone(),
        }],
    );
    assert!(
        summary_uses.load(Ordering::SeqCst) > 0,
        "time-range metadata selection should use maintained visibility summaries even when the visible cache entry is missing",
    );
    assert!(
        storage
            .visibility
            .series_visible_max_timestamps
            .read()
            .get(&series_id)
            .is_none(),
        "cache misses should not require a foreground visibility refresh to answer metadata reads",
    );

    storage.clear_metadata_time_range_summary_hook();
}

#[test]
fn select_series_time_range_uses_visible_timestamp_cache_before_persisted_decode() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);

        storage
            .insert_rows(&[
                Row::with_labels("cpu", labels.clone(), DataPoint::new(100, 1.0)),
                Row::with_labels("cpu", labels.clone(), DataPoint::new(500, 2.0)),
            ])
            .unwrap();
        storage.flush_all_active().unwrap();
        assert!(storage.persist_segment().unwrap());
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);

    reopened
        .mask_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("host", "a"))
                .with_range(500..501),
        )
        .unwrap();

    let persisted_decodes = Arc::new(AtomicUsize::new(0));
    reopened.set_query_persisted_chunk_decode_hook(count_calls(&persisted_decodes));

    assert_eq!(
        reopened
            .select_series(&SeriesSelection::new().with_metric("cpu"))
            .unwrap(),
        vec![MetricSeries {
            name: "cpu".to_string(),
            labels: labels.clone(),
        }],
    );
    assert!(reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_range(200..300),
        )
        .unwrap()
        .is_empty());
    assert_eq!(
        persisted_decodes.load(Ordering::SeqCst),
        0,
        "visible max timestamp cache should reject out-of-range persisted series before decode",
    );

    reopened.clear_query_persisted_chunk_decode_hook();
    let _ = reopened.close();
}

#[test]
fn select_series_time_range_sees_encoded_only_sealed_chunks_before_persistence() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "sealed-only")];
    let storage = live_numeric_storage_with_config(
        temp_dir.path(),
        TimestampPrecision::Seconds,
        4,
        100,
        Duration::from_secs(14 * 24 * 3600),
    );

    storage
        .insert_rows(&[
            Row::with_labels("cpu", labels.clone(), DataPoint::new(10, 1.0)),
            Row::with_labels("cpu", labels.clone(), DataPoint::new(20, 2.0)),
        ])
        .unwrap();
    storage.flush_all_active().unwrap();

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing("cpu", &labels)
        .unwrap()
        .series_id;
    let sealed = storage.chunks.sealed_chunks[ChunkStorage::series_shard_idx(series_id)].read();
    let chunks = sealed.get(&series_id).unwrap().values().collect::<Vec<_>>();
    assert_eq!(chunks.len(), 1);
    assert!(chunks[0].points.is_empty());
    assert!(!chunks[0].encoded_payload.is_empty());
    drop(sealed);

    assert_eq!(
        storage
            .select_series(&SeriesSelection::new().with_metric("cpu").with_range(15..25),)
            .unwrap(),
        vec![MetricSeries {
            name: "cpu".to_string(),
            labels,
        }],
    );

    storage.close().unwrap();
}

#[test]
fn select_series_time_range_filters_multiple_encoded_series() {
    let temp_dir = TempDir::new().unwrap();
    let target_labels = vec![Label::new("host", "sealed-target")];
    let other_labels = vec![Label::new("host", "sealed-other")];
    let storage = live_numeric_storage_with_config(
        temp_dir.path(),
        TimestampPrecision::Seconds,
        4,
        100,
        Duration::from_secs(14 * 24 * 3600),
    );

    storage
        .insert_rows(&[
            Row::with_labels("cpu", target_labels.clone(), DataPoint::new(10, 1.0)),
            Row::with_labels("cpu", target_labels.clone(), DataPoint::new(20, 2.0)),
            Row::with_labels("cpu", other_labels, DataPoint::new(200, 3.0)),
        ])
        .unwrap();
    storage.flush_all_active().unwrap();

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing("cpu", &target_labels)
        .unwrap()
        .series_id;
    let sealed = storage.chunks.sealed_chunks[ChunkStorage::series_shard_idx(series_id)].read();
    let chunks = sealed.get(&series_id).unwrap().values().collect::<Vec<_>>();
    assert_eq!(chunks.len(), 1);
    assert!(chunks[0].points.is_empty());
    assert!(!chunks[0].encoded_payload.is_empty());
    drop(sealed);

    let selection = SeriesSelection::new().with_metric("cpu").with_range(15..25);
    assert_eq!(
        storage.select_series(&selection).unwrap(),
        vec![MetricSeries {
            name: "cpu".to_string(),
            labels: target_labels,
        }],
    );

    storage.close().unwrap();
}

#[test]
fn select_series_time_range_keeps_mixed_active_and_sealed_series_visible_across_retention_and_tombstones(
) {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "mixed")];
    let storage = live_numeric_storage_with_config(
        temp_dir.path(),
        TimestampPrecision::Seconds,
        2,
        36,
        Duration::from_secs(5),
    );

    storage
        .insert_rows(&[
            Row::with_labels("cpu", labels.clone(), DataPoint::new(34, 1.0)),
            Row::with_labels("cpu", labels.clone(), DataPoint::new(36, 2.0)),
            Row::with_labels("cpu", labels.clone(), DataPoint::new(39, 3.0)),
        ])
        .unwrap();
    storage.set_current_time_override(40);

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing("cpu", &labels)
        .unwrap()
        .series_id;
    let sealed = storage.chunks.sealed_chunks[ChunkStorage::series_shard_idx(series_id)].read();
    let chunks = sealed.get(&series_id).unwrap().values().collect::<Vec<_>>();
    assert_eq!(chunks.len(), 1);
    assert!(chunks[0].points.is_empty());
    assert!(!chunks[0].encoded_payload.is_empty());
    drop(sealed);

    storage
        .mask_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("host", "mixed"))
                .with_range(39..40),
        )
        .unwrap();

    assert!(storage
        .select_series(&SeriesSelection::new().with_metric("cpu").with_range(0..35),)
        .unwrap()
        .is_empty());
    assert_eq!(
        storage
            .select_series(&SeriesSelection::new().with_metric("cpu").with_range(35..40),)
            .unwrap(),
        vec![MetricSeries {
            name: "cpu".to_string(),
            labels: labels.clone(),
        }],
    );
    assert!(storage
        .select_series(&SeriesSelection::new().with_metric("cpu").with_range(38..40),)
        .unwrap()
        .is_empty());

    storage.close().unwrap();
}

#[test]
fn select_series_time_range_respects_tombstones_exactly_for_persisted_series() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);

        storage
            .insert_rows(&[
                Row::with_labels("cpu", labels.clone(), DataPoint::new(1, 1.0)),
                Row::with_labels("cpu", labels.clone(), DataPoint::new(3, 2.0)),
            ])
            .unwrap();
        storage.flush_all_active().unwrap();
        assert!(storage.persist_segment().unwrap());
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);

    reopened
        .mask_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("host", "a"))
                .with_range(3..4),
        )
        .unwrap();

    assert!(reopened
        .select_series(&SeriesSelection::new().with_metric("cpu").with_range(2..4),)
        .unwrap()
        .is_empty());
    assert_eq!(
        reopened
            .select_series(&SeriesSelection::new().with_metric("cpu").with_range(0..2),)
            .unwrap(),
        vec![MetricSeries {
            name: "cpu".to_string(),
            labels,
        }],
    );

    let _ = reopened.close();
}

#[test]
fn select_series_time_range_respects_retention_cutoff_exactly() {
    let ingest_now = 10;
    let query_now = 40;
    let labels = vec![Label::new("host", "a")];
    let temp_dir = TempDir::new().unwrap();

    {
        let storage = Config::new()
            .with_current_time_override_for_tests(ingest_now)
            .with_data_path(temp_dir.path())
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_retention(Duration::from_secs(5))
            .build()
            .unwrap();

        storage
            .insert_rows(&[Row::with_labels(
                "cpu",
                labels.clone(),
                DataPoint::new(10, 1.0),
            )])
            .unwrap();
        storage
            .insert_rows(&[Row::with_labels(
                "cpu",
                labels.clone(),
                DataPoint::new(40, 2.0),
            )])
            .unwrap();
    }

    let storage = Config::new()
        .with_current_time_override_for_tests(query_now)
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_retention(Duration::from_secs(5))
        .build()
        .unwrap();

    assert!(storage
        .select_series(&SeriesSelection::new().with_metric("cpu").with_range(0..20),)
        .unwrap()
        .is_empty());
    assert_eq!(
        storage
            .select_series(&SeriesSelection::new().with_metric("cpu").with_range(35..45),)
            .unwrap(),
        vec![MetricSeries {
            name: "cpu".to_string(),
            labels,
        }],
    );

    storage.close().unwrap();
}

#[test]
fn select_series_time_range_stays_decode_free_across_many_series_and_segments() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let series_count = 128usize;
    let history_segments = 32usize;

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);

        for segment_offset in 0..history_segments {
            let ts = 10 + segment_offset as i64;
            let rows = (0..series_count)
                .map(|series_idx| {
                    Row::with_labels(
                        "cpu",
                        vec![Label::new("host", format!("host-{series_idx:04}"))],
                        DataPoint::new(ts, series_idx as f64),
                    )
                })
                .collect::<Vec<_>>();
            storage.insert_rows(&rows).unwrap();
            storage.flush_all_active().unwrap();
            assert!(storage.persist_segment().unwrap());
        }

        storage.close().unwrap();
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);

    let persisted_decodes = Arc::new(AtomicUsize::new(0));
    reopened.set_query_persisted_chunk_decode_hook(count_calls(&persisted_decodes));

    assert!(reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_range(10_000..20_000),
        )
        .unwrap()
        .is_empty());
    assert_eq!(
        persisted_decodes.load(Ordering::SeqCst),
        0,
        "long-history metadata queries should reject stale series without persisted timestamp decode",
    );

    reopened.clear_query_persisted_chunk_decode_hook();
    let _ = reopened.close();
}

#[test]
fn one_timestamp_needs_no_search_index_even_with_distinct_values_and_deletions() {
    use crate::engine::tombstone::TombstoneRange;

    let temp_dir = TempDir::new().unwrap();
    let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 8);
    storage
        .insert_rows(&[
            Row::new("cpu", DataPoint::new(10, 1.0)),
            Row::new("cpu", DataPoint::new(10, 2.0)),
        ])
        .unwrap();
    storage.close().unwrap();

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 8);
    {
        let index = reopened.persisted.persisted_index.read();
        let refs = index.chunk_refs.values().next().unwrap();
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].point_count, 2);
        assert!(index.chunk_timestamp_indexes.is_empty());
        let latest = |floor, ceiling, tombstones: &[TombstoneRange]| {
            reopened
                .latest_visible_timestamp_in_persisted_chunk(
                    &index,
                    &refs[0],
                    Some(tombstones),
                    floor,
                    ceiling,
                )
                .unwrap()
        };
        assert_eq!(latest(9, 10, &[]), Some(10));
        assert_eq!(latest(10, 11, &[]), None);
        assert_eq!(latest(8, 9, &[]), None);
        assert_eq!(
            latest(9, 10, &[TombstoneRange { start: 9, end: 10 }]),
            Some(10)
        );
        assert_eq!(
            latest(9, 10, &[TombstoneRange { start: 10, end: 11 }]),
            None
        );
    }
    reopened.close().unwrap();
}

#[test]
fn select_series_time_range_uses_timestamp_search_index_for_partial_persisted_overlap() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "gap")];

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 8);
        storage
            .insert_rows(&[
                Row::with_labels("cpu", labels.clone(), DataPoint::new(10, 1.0)),
                Row::with_labels("cpu", labels.clone(), DataPoint::new(100, 2.0)),
                Row::with_labels("cpu", labels.clone(), DataPoint::new(200, 3.0)),
            ])
            .unwrap();
        storage.flush_all_active().unwrap();
        assert!(storage.persist_segment().unwrap());
        storage.close().unwrap();
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 8);

    let persisted_decodes = Arc::new(AtomicUsize::new(0));
    reopened.set_query_persisted_chunk_decode_hook(count_calls(&persisted_decodes));

    assert!(reopened
        .select_series(&SeriesSelection::new().with_metric("cpu").with_range(50..90),)
        .unwrap()
        .is_empty());
    assert_eq!(
        reopened
            .select_series(
                &SeriesSelection::new()
                    .with_metric("cpu")
                    .with_range(90..101),
            )
            .unwrap(),
        vec![MetricSeries {
            name: "cpu".to_string(),
            labels,
        }],
    );
    assert_eq!(
        persisted_decodes.load(Ordering::SeqCst),
        0,
        "partial overlapping persisted chunks should use the timestamp search index instead of full timestamp decode",
    );

    reopened.clear_query_persisted_chunk_decode_hook();
    reopened.close().unwrap();
}

#[test]
fn reconcile_live_metadata_indexes_uses_timestamp_search_index_for_bounded_overlap() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let now = -800;
    let labels = vec![Label::new("host", "bounded-gap")];
    let open_storage = || {
        ChunkStorage::new_with_data_path_and_options(
            8,
            None,
            Some(temp_dir.path().join(NUMERIC_LANE_ROOT)),
            None,
            1,
            ChunkStorageOptions {
                timestamp_precision: TimestampPrecision::Seconds,
                retention_window: i64::MAX,
                future_skew_window: default_future_skew_window(TimestampPrecision::Seconds),
                retention_enforced: true,
                partition_window: i64::MAX,
                max_active_partition_heads_per_series:
                    crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
                reject_late_writes: false,
                max_writers: 2,
                write_timeout: Duration::from_secs(1),
                memory_budget_bytes: u64::MAX,
                cardinality_limit: usize::MAX,
                wal_size_limit_bytes: u64::MAX,
                admission_poll_interval: DEFAULT_ADMISSION_POLL_INTERVAL,
                compaction_interval: DEFAULT_COMPACTION_INTERVAL,
                background_threads_enabled: false,
                background_fail_fast: false,
                #[cfg(test)]
                current_time_override: Some(now),
            },
        )
        .unwrap()
    };

    {
        let storage = open_storage();
        storage
            .insert_rows(&[
                Row::with_labels("cpu", labels.clone(), DataPoint::new(10, 1.0)),
                Row::with_labels("cpu", labels.clone(), DataPoint::new(100, 2.0)),
                Row::with_labels("cpu", labels.clone(), DataPoint::new(200, 3.0)),
            ])
            .unwrap();
        storage.flush_all_active().unwrap();
        assert!(storage.persist_segment().unwrap());
        storage.close().unwrap();
    }

    let reopened = open_storage();
    reopened.load_tombstones_index().unwrap();
    reopened
        .apply_loaded_segment_indexes(
            load_segment_indexes(temp_dir.path().join(NUMERIC_LANE_ROOT)).unwrap(),
            false,
        )
        .unwrap();

    let persisted_decodes = Arc::new(AtomicUsize::new(0));
    reopened.set_query_persisted_chunk_decode_hook(count_calls(&persisted_decodes));

    reopened.reconcile_live_metadata_indexes().unwrap();
    assert_eq!(
        reopened.bounded_recency_reference_timestamp(),
        Some(100),
        "bounded recency should fall back to the latest timestamp at or below the future-skew cutoff",
    );
    assert_eq!(
        persisted_decodes.load(Ordering::SeqCst),
        0,
        "bounded overlap cache repair should use the timestamp search index instead of full timestamp decode",
    );

    reopened.clear_query_persisted_chunk_decode_hook();
    reopened.close().unwrap();
}

#[test]
fn reconcile_live_metadata_indexes_uses_chunk_bounds_without_persisted_decode() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "bench")];
    let history_segments = 128usize;

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);

        for segment_offset in 0..history_segments {
            storage
                .insert_rows(&[Row::with_labels(
                    "cpu",
                    labels.clone(),
                    DataPoint::new(10 + segment_offset as i64, segment_offset as f64),
                )])
                .unwrap();
            storage.flush_all_active().unwrap();
            assert!(storage.persist_segment().unwrap());
        }

        storage.close().unwrap();
    }

    let reopened = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);
    reopened.load_tombstones_index().unwrap();
    reopened
        .apply_loaded_segment_indexes(
            load_segment_indexes(temp_dir.path().join(NUMERIC_LANE_ROOT)).unwrap(),
            false,
        )
        .unwrap();

    let persisted_decodes = Arc::new(AtomicUsize::new(0));
    reopened.set_query_persisted_chunk_decode_hook(count_calls(&persisted_decodes));

    reopened.reconcile_live_metadata_indexes().unwrap();
    assert_eq!(
        persisted_decodes.load(Ordering::SeqCst),
        0,
        "visible timestamp cache refresh should reuse persisted chunk bounds across long history",
    );

    reopened.clear_query_persisted_chunk_decode_hook();
    reopened.close().unwrap();
}

#[test]
fn select_series_time_range_segment_prune_keeps_overlap_bitmap_bounded_to_candidates() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let total_series = 512usize;
    let matching_series = 4usize;
    let recent_segments = 40usize;
    let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);

    let rows = (0..total_series)
        .map(|series_idx| {
            let tenant = if series_idx < matching_series {
                "tenant-target".to_string()
            } else {
                format!("tenant-{series_idx:04}")
            };
            Row::with_labels(
                "cpu",
                vec![
                    Label::new("host", format!("host-{series_idx:04}")),
                    Label::new("tenant", tenant),
                ],
                DataPoint::new(10, series_idx as f64),
            )
        })
        .collect::<Vec<_>>();
    storage.insert_rows(&rows).unwrap();
    storage.flush_all_active().unwrap();
    assert!(storage.persist_segment().unwrap());

    for segment_offset in 0..recent_segments {
        let ts = 1_000 + (segment_offset as i64 * 10);
        let rows = (0..total_series)
            .map(|series_idx| {
                let tenant = if series_idx < matching_series {
                    "tenant-target".to_string()
                } else {
                    format!("tenant-{series_idx:04}")
                };
                Row::with_labels(
                    "cpu",
                    vec![
                        Label::new("host", format!("host-{series_idx:04}")),
                        Label::new("tenant", tenant),
                    ],
                    DataPoint::new(ts, series_idx as f64),
                )
            })
            .collect::<Vec<_>>();
        storage.insert_rows(&rows).unwrap();
        storage.flush_all_active().unwrap();
        assert!(storage.persist_segment().unwrap());
    }

    let segment_prunes = Arc::new(AtomicUsize::new(0));
    let segment_spills = Arc::new(AtomicUsize::new(0));
    let persisted_exact_scans = Arc::new(AtomicUsize::new(0));
    storage.set_metadata_time_range_segment_prune_hook(count_calls(&segment_prunes));
    storage.set_metadata_time_range_segment_spill_hook(count_calls(&segment_spills));
    storage.set_metadata_time_range_persisted_exact_scan_hook(count_calls(&persisted_exact_scans));

    let mut selected_hosts = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("tenant", "tenant-target"))
                .with_range(0..20),
        )
        .unwrap()
        .into_iter()
        .map(|series| {
            series
                .labels
                .into_iter()
                .find(|label| label.name == "host")
                .unwrap()
                .value
        })
        .collect::<Vec<_>>();
    selected_hosts.sort();

    let expected_hosts = (0..matching_series)
        .map(|series_idx| format!("host-{series_idx:04}"))
        .collect::<Vec<_>>();
    assert_eq!(selected_hosts, expected_hosts);
    assert!(
        segment_prunes.load(Ordering::SeqCst) > 0,
        "time-range pruning should still consult overlapping persisted segments for exact-scan candidates",
    );
    assert_eq!(
        segment_spills.load(Ordering::SeqCst),
        0,
        "time-range pruning should not materialize segment series outside the already-selected candidate subset",
    );
    assert!(
        persisted_exact_scans.load(Ordering::SeqCst) <= matching_series,
        "persisted exact scans should stay bounded by the matched candidate subset",
    );

    storage.clear_metadata_time_range_segment_prune_hook();
    storage.clear_metadata_time_range_segment_spill_hook();
    storage.clear_metadata_time_range_persisted_exact_scan_hook();
}

#[test]
fn select_series_time_range_segment_prunes_persisted_exact_scans_at_high_cardinality() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let total_series = 128usize;
    let matching_series = 4usize;
    let recent_segments = 40usize;

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);

        let old_rows = (0..matching_series)
            .map(|series_idx| {
                Row::with_labels(
                    "cpu",
                    vec![Label::new("host", format!("host-{series_idx:04}"))],
                    DataPoint::new(10, series_idx as f64),
                )
            })
            .collect::<Vec<_>>();
        storage.insert_rows(&old_rows).unwrap();
        storage.flush_all_active().unwrap();
        assert!(storage.persist_segment().unwrap());

        for segment_offset in 0..recent_segments {
            let ts = 1_000 + (segment_offset as i64 * 10);
            let rows = (0..total_series)
                .map(|series_idx| {
                    Row::with_labels(
                        "cpu",
                        vec![Label::new("host", format!("host-{series_idx:04}"))],
                        DataPoint::new(ts, series_idx as f64),
                    )
                })
                .collect::<Vec<_>>();
            storage.insert_rows(&rows).unwrap();
            storage.flush_all_active().unwrap();
            assert!(storage.persist_segment().unwrap());
        }

        storage.close().unwrap();
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);

    let segment_prunes = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_time_range_segment_prune_hook(count_calls(&segment_prunes));
    let persisted_exact_scans = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_time_range_persisted_exact_scan_hook(count_calls(&persisted_exact_scans));

    let mut selected_hosts = reopened
        .select_series(&SeriesSelection::new().with_metric("cpu").with_range(0..20))
        .unwrap()
        .into_iter()
        .map(|series| {
            series
                .labels
                .into_iter()
                .find(|label| label.name == "host")
                .unwrap()
                .value
        })
        .collect::<Vec<_>>();
    selected_hosts.sort();

    let expected_hosts = (0..matching_series)
        .map(|series_idx| format!("host-{series_idx:04}"))
        .collect::<Vec<_>>();
    let exact_scan_candidates = reopened
        .visibility
        .series_visibility_summaries
        .read()
        .values()
        .filter(|summary| summary_needs_exact_scan(summary, 0, 20))
        .count();
    assert_eq!(selected_hosts, expected_hosts);
    assert!(
        segment_prunes.load(Ordering::SeqCst) > 0,
        "time-range metadata reads should consult persisted segment overlap pruning before exact scans (segment_prunes={}, exact_scans={})",
        segment_prunes.load(Ordering::SeqCst),
        persisted_exact_scans.load(Ordering::SeqCst),
    );
    assert!(
        persisted_exact_scans.load(Ordering::SeqCst) < exact_scan_candidates,
        "segment pruning should reduce persisted exact scans below the pre-prune exact-scan candidate count (candidates={}, exact_scans={})",
        exact_scan_candidates,
        persisted_exact_scans.load(Ordering::SeqCst),
    );

    reopened.clear_metadata_time_range_segment_prune_hook();
    reopened.clear_metadata_time_range_persisted_exact_scan_hook();
    reopened.close().unwrap();
}

#[test]
fn select_series_time_range_segment_series_summaries_prune_truncated_old_history() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let total_series = 128usize;
    let matching_series = 4usize;
    let recent_segments = 40usize;

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);

        let mixed_rows = (0..total_series)
            .map(|series_idx| {
                let ts = if series_idx < matching_series {
                    10
                } else {
                    1_000
                };
                Row::with_labels(
                    "cpu",
                    vec![Label::new("host", format!("host-{series_idx:04}"))],
                    DataPoint::new(ts, series_idx as f64),
                )
            })
            .collect::<Vec<_>>();
        storage.insert_rows(&mixed_rows).unwrap();
        storage.flush_all_active().unwrap();
        assert!(storage.persist_segment().unwrap());

        for segment_offset in 0..recent_segments {
            let ts = 2_000 + (segment_offset as i64 * 10);
            let rows = (0..total_series)
                .map(|series_idx| {
                    Row::with_labels(
                        "cpu",
                        vec![Label::new("host", format!("host-{series_idx:04}"))],
                        DataPoint::new(ts, series_idx as f64),
                    )
                })
                .collect::<Vec<_>>();
            storage.insert_rows(&rows).unwrap();
            storage.flush_all_active().unwrap();
            assert!(storage.persist_segment().unwrap());
        }

        storage.close().unwrap();
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);

    let segment_prunes = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_time_range_segment_prune_hook(count_calls(&segment_prunes));
    let persisted_exact_scans = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_time_range_persisted_exact_scan_hook(count_calls(&persisted_exact_scans));

    let mut selected_hosts = reopened
        .select_series(&SeriesSelection::new().with_metric("cpu").with_range(0..20))
        .unwrap()
        .into_iter()
        .map(|series| {
            series
                .labels
                .into_iter()
                .find(|label| label.name == "host")
                .unwrap()
                .value
        })
        .collect::<Vec<_>>();
    selected_hosts.sort();

    let expected_hosts = (0..matching_series)
        .map(|series_idx| format!("host-{series_idx:04}"))
        .collect::<Vec<_>>();
    let exact_scan_candidates = reopened
        .visibility
        .series_visibility_summaries
        .read()
        .values()
        .filter(|summary| summary_needs_exact_scan(summary, 0, 20))
        .count();
    assert_eq!(selected_hosts, expected_hosts);
    assert_eq!(
        exact_scan_candidates, total_series,
        "the maintained summary should still treat the truncated old window as needing exact scans before segment-series pruning runs",
    );
    assert!(
        segment_prunes.load(Ordering::SeqCst) > 0,
        "time-range metadata reads should still consult persisted segment pruning before exact scans (segment_prunes={}, exact_scans={})",
        segment_prunes.load(Ordering::SeqCst),
        persisted_exact_scans.load(Ordering::SeqCst),
    );
    assert_eq!(
        persisted_exact_scans.load(Ordering::SeqCst),
        matching_series,
        "per-series segment summaries should bound exact persisted scans to the truly overlapping series in the mixed old segment",
    );

    reopened.clear_metadata_time_range_segment_prune_hook();
    reopened.clear_metadata_time_range_persisted_exact_scan_hook();
    reopened.close().unwrap();
}

#[test]
fn select_series_time_range_segment_prune_preserves_tombstone_exactness() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "tombstoned")];
    let recent_segments = 40usize;

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);

        storage
            .insert_rows(&[Row::with_labels(
                "cpu",
                labels.clone(),
                DataPoint::new(10, 1.0),
            )])
            .unwrap();
        storage.flush_all_active().unwrap();
        assert!(storage.persist_segment().unwrap());

        for segment_offset in 0..recent_segments {
            storage
                .insert_rows(&[Row::with_labels(
                    "cpu",
                    labels.clone(),
                    DataPoint::new(
                        1_000 + (segment_offset as i64 * 10),
                        2.0 + segment_offset as f64,
                    ),
                )])
                .unwrap();
            storage.flush_all_active().unwrap();
            assert!(storage.persist_segment().unwrap());
        }

        storage.close().unwrap();
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);
    reopened
        .mask_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("host", "tombstoned"))
                .with_range(0..20),
        )
        .unwrap();

    let segment_prunes = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_time_range_segment_prune_hook(count_calls(&segment_prunes));
    let persisted_exact_scans = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_time_range_persisted_exact_scan_hook(count_calls(&persisted_exact_scans));

    assert!(reopened
        .select_series(&SeriesSelection::new().with_metric("cpu").with_range(0..20),)
        .unwrap()
        .is_empty());
    assert!(
        segment_prunes.load(Ordering::SeqCst) > 0,
        "segment pruning should still run before persisted exact scans for tombstoned history (segment_prunes={}, exact_scans={})",
        segment_prunes.load(Ordering::SeqCst),
        persisted_exact_scans.load(Ordering::SeqCst),
    );
    assert_eq!(
        persisted_exact_scans.load(Ordering::SeqCst),
        1,
        "series present in overlapping persisted segments must still take the exact tombstone-aware path",
    );

    reopened.clear_metadata_time_range_segment_prune_hook();
    reopened.clear_metadata_time_range_persisted_exact_scan_hook();
    reopened.close().unwrap();
}

#[test]
fn select_series_time_range_segment_prune_respects_retention_cutoff() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let total_series = 64usize;
    let matching_series = 4usize;
    let query_now = 2_000;
    let retention = Duration::from_secs(1_000);

    {
        let storage = live_numeric_storage_with_config(
            temp_dir.path(),
            TimestampPrecision::Seconds,
            1,
            query_now,
            retention,
        );

        let retained_rows = (0..matching_series)
            .map(|series_idx| {
                Row::with_labels(
                    "cpu",
                    vec![Label::new("host", format!("host-{series_idx:04}"))],
                    DataPoint::new(1_004, series_idx as f64),
                )
            })
            .collect::<Vec<_>>();
        storage.insert_rows(&retained_rows).unwrap();
        storage.flush_all_active().unwrap();
        assert!(storage.persist_segment().unwrap());

        for segment_offset in 0..40usize {
            let ts = 1_015 + (segment_offset as i64 * 10);
            let rows = (0..total_series)
                .map(|series_idx| {
                    Row::with_labels(
                        "cpu",
                        vec![Label::new("host", format!("host-{series_idx:04}"))],
                        DataPoint::new(ts, series_idx as f64),
                    )
                })
                .collect::<Vec<_>>();
            storage.insert_rows(&rows).unwrap();
            storage.flush_all_active().unwrap();
            assert!(storage.persist_segment().unwrap());
        }

        storage.close().unwrap();
    }

    let reopened = live_numeric_storage_with_config(
        temp_dir.path(),
        TimestampPrecision::Seconds,
        1,
        query_now,
        retention,
    );
    reopened.load_tombstones_index().unwrap();
    reopened
        .apply_loaded_segment_indexes(
            load_segment_indexes(temp_dir.path().join(NUMERIC_LANE_ROOT)).unwrap(),
            false,
        )
        .unwrap();
    reopened.reconcile_live_metadata_indexes().unwrap();

    let segment_prunes = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_time_range_segment_prune_hook(count_calls(&segment_prunes));
    let persisted_exact_scans = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_time_range_persisted_exact_scan_hook(count_calls(&persisted_exact_scans));

    let mut selected_hosts = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_range(0..1_005),
        )
        .unwrap()
        .into_iter()
        .map(|series| {
            series
                .labels
                .into_iter()
                .find(|label| label.name == "host")
                .unwrap()
                .value
        })
        .collect::<Vec<_>>();
    selected_hosts.sort();

    let expected_hosts = (0..matching_series)
        .map(|series_idx| format!("host-{series_idx:04}"))
        .collect::<Vec<_>>();
    let effective_start = query_now - retention.as_secs() as i64;
    let exact_scan_candidates = reopened
        .visibility
        .series_visibility_summaries
        .read()
        .values()
        .filter(|summary| summary_needs_exact_scan(summary, effective_start, 1_005))
        .count();
    assert_eq!(selected_hosts, expected_hosts);
    assert!(
        segment_prunes.load(Ordering::SeqCst) > 0,
        "retention-aware time-range selection should prune persisted segments using the effective retained range (segment_prunes={}, exact_scans={})",
        segment_prunes.load(Ordering::SeqCst),
        persisted_exact_scans.load(Ordering::SeqCst),
    );
    assert!(
        persisted_exact_scans.load(Ordering::SeqCst) < exact_scan_candidates,
        "retention pruning should reduce persisted exact scans below the pre-prune exact-scan candidate count (candidates={}, exact_scans={})",
        exact_scan_candidates,
        persisted_exact_scans.load(Ordering::SeqCst),
    );

    reopened.clear_metadata_time_range_segment_prune_hook();
    reopened.clear_metadata_time_range_persisted_exact_scan_hook();
    reopened.close().unwrap();
}

#[test]
fn select_series_time_range_bucket_prunes_truncated_gap_history_at_high_cardinality() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let total_series = 128usize;
    let matching_series = 4usize;
    let history_segments = 40usize;

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);

        for segment_offset in 0..history_segments {
            let recent_ts = 1_000 + (segment_offset as i64 * 10);
            let mut rows = Vec::with_capacity(
                total_series
                    .saturating_mul(2)
                    .saturating_add(matching_series),
            );
            for series_idx in 0..total_series {
                let labels = vec![Label::new("host", format!("host-{series_idx:04}"))];
                rows.push(Row::with_labels(
                    "cpu",
                    labels.clone(),
                    DataPoint::new(10, series_idx as f64),
                ));
                rows.push(Row::with_labels(
                    "cpu",
                    labels.clone(),
                    DataPoint::new(recent_ts, series_idx as f64),
                ));
                if series_idx < matching_series {
                    rows.push(Row::with_labels(
                        "cpu",
                        labels,
                        DataPoint::new(500, series_idx as f64),
                    ));
                }
            }

            storage.insert_rows(&rows).unwrap();
            storage.flush_all_active().unwrap();
            assert!(storage.persist_segment().unwrap());
        }

        storage.close().unwrap();
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);

    let segment_prunes = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_time_range_segment_prune_hook(count_calls(&segment_prunes));
    let persisted_exact_scans = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_time_range_persisted_exact_scan_hook(count_calls(&persisted_exact_scans));

    let mut selected_hosts = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_range(500..520),
        )
        .unwrap()
        .into_iter()
        .map(|series| {
            series
                .labels
                .into_iter()
                .find(|label| label.name == "host")
                .unwrap()
                .value
        })
        .collect::<Vec<_>>();
    selected_hosts.sort();

    let expected_hosts = (0..matching_series)
        .map(|series_idx| format!("host-{series_idx:04}"))
        .collect::<Vec<_>>();
    let exact_scan_candidates = reopened
        .visibility
        .series_visibility_summaries
        .read()
        .values()
        .filter(|summary| summary_needs_exact_scan(summary, 500, 520))
        .count();
    assert_eq!(selected_hosts, expected_hosts);
    assert_eq!(
        exact_scan_candidates, total_series,
        "all series should still require persisted exact scans before segment bucket pruning runs",
    );
    assert!(
        segment_prunes.load(Ordering::SeqCst) > 0,
        "truncated gap history should still consult persisted segment pruning before exact scans (segment_prunes={}, exact_scans={})",
        segment_prunes.load(Ordering::SeqCst),
        persisted_exact_scans.load(Ordering::SeqCst),
    );
    assert_eq!(
        persisted_exact_scans.load(Ordering::SeqCst),
        matching_series,
        "segment bucket pruning should bound persisted exact scans to the series that actually have a chunk in the narrow query window",
    );

    reopened.clear_metadata_time_range_segment_prune_hook();
    reopened.clear_metadata_time_range_persisted_exact_scan_hook();
    reopened.close().unwrap();
}

#[test]
fn time_range_selection_survives_compaction_at_the_index_read_boundary() -> crate::Result<()> {
    let dir = TempDir::new()?;
    let storage =
        super::super::super::bootstrap::open(Config::new().with_data_path(dir.path()), false)?;
    let db = crate::Database::from_storage(Arc::clone(&storage));
    for timestamps in [[1, 4, 8], [2, 6, 10]] {
        db.insert_batch(&timestamps.map(|t| Row::new("x", DataPoint::new(t, t))))?;
        db.flush()?;
    }
    // Both chunks span this range. Only the first has a matching timestamp.
    let selection = SeriesSelection::new().with_range(4..5);
    let expected = db.series(&selection)?;
    assert_eq!(expected.len(), 1);
    let weak = Arc::downgrade(&storage);
    storage.set_metadata_time_range_segment_prune_hook(move || {
        let storage = weak.upgrade().unwrap();
        storage.compact_until_settled().unwrap();
        storage
            .sync_persisted_segments_from_disk_if_dirty()
            .unwrap();
    });
    let selected = db.series(&selection);
    storage.clear_metadata_time_range_segment_prune_hook();
    assert!(db.stats().compactions > 0);
    assert_eq!(db.series(&selection)?, expected);
    assert_eq!(selected?, expected);
    db.close()
}

#[test]
fn backfill_after_truncation_preserves_range_selection_and_deletion() -> crate::Result<()> {
    use crate::Database;

    let dir = TempDir::new()?;
    let row = |ts| Row::new("temp", DataPoint::new(ts, ts));
    let key = SeriesSelection::new()
        .with_metric("temp")
        .with_range(10..11);
    for db in [Database::in_memory()?, Database::open(dir.path())?] {
        // The first trim evicts 10 from the summary, leaving 12 as its floor.
        db.insert_batch(&(10_i64..=74).step_by(2).map(row).collect::<Vec<_>>())?;
        assert_eq!(db.series(&key)?.len(), 1);

        // Join 12 and 14, then trim again. The first retained range starts
        // at 5, but absence from the summary still says nothing about 10.
        db.insert_batch(&[row(13), row(1), row(5)])?;
        assert_eq!(
            db.query("temp").range(10..11).collect()?,
            [DataPoint::new(10, 10_i64)]
        );
        assert_eq!(db.series(&key)?.len(), 1);
        assert_eq!(db.delete(&key)?.tombstones_applied, 1);
        assert!(db.query("temp").range(10..11).collect()?.is_empty());
        db.close()?;
    }

    let reopened = Database::open(dir.path())?;
    assert!(reopened.series(&key)?.is_empty());
    assert!(reopened.query("temp").range(10..11).collect()?.is_empty());
    reopened.close()
}
