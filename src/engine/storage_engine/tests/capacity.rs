use super::*;
use crate::engine::series::SeriesKey;

fn new_memory_budget_test_storage(temp_dir: &TempDir, memory_budget_bytes: u64) -> ChunkStorage {
    ChunkStorage::new_with_data_path_and_options(
        2,
        None,
        Some(temp_dir.path().join(NUMERIC_LANE_ROOT)),
        None,
        1,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Nanoseconds,
            retention_window: i64::MAX,
            retention_enforced: false,
            partition_window: i64::MAX,
            max_active_partition_heads_per_series:
                crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
            reject_late_writes: false,
            max_writers: 2,
            write_timeout: Duration::from_secs(1),
            memory_budget_bytes,
            cardinality_limit: usize::MAX,
            wal_size_limit_bytes: u64::MAX,
            admission_poll_interval: DEFAULT_ADMISSION_POLL_INTERVAL,
            compaction_interval: DEFAULT_COMPACTION_INTERVAL,
            background_threads_enabled: false,
            background_fail_fast: false,
            #[cfg(test)]
            current_time_override: None,
        },
    )
    .unwrap()
}

fn registry_growth_estimate_for_rows(storage: &ChunkStorage, rows: &[Row]) -> usize {
    let planned_series = rows
        .iter()
        .map(|row| SeriesKey {
            metric: row.metric().to_string(),
            labels: row.labels().to_vec(),
        })
        .collect::<Vec<_>>();
    storage
        .catalog
        .registry
        .read()
        .estimate_new_series_memory_growth_bytes(&planned_series)
        .unwrap()
}

#[test]
fn memory_budget_spills_to_l0_and_preserves_query_results() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];
    let storage = new_memory_budget_test_storage(&temp_dir, 64 * 1024);

    storage
        .insert_rows(&[
            Row::with_labels("budget_metric", labels.clone(), DataPoint::new(1, 1.0)),
            Row::with_labels("budget_metric", labels.clone(), DataPoint::new(2, 2.0)),
            Row::with_labels("budget_metric", labels.clone(), DataPoint::new(3, 3.0)),
            Row::with_labels("budget_metric", labels.clone(), DataPoint::new(4, 4.0)),
            Row::with_labels("budget_metric", labels.clone(), DataPoint::new(5, 5.0)),
            Row::with_labels("budget_metric", labels.clone(), DataPoint::new(6, 6.0)),
        ])
        .unwrap();
    assert_engine_memory_usage_reconciled(&storage);

    let snapshot = storage.observability_snapshot();
    assert!(
        snapshot.memory.active_and_sealed_bytes > 0,
        "test workload should include budgeted hot chunk state"
    );
    let tightened_budget = snapshot
        .memory
        .budgeted_bytes
        .saturating_sub(snapshot.memory.active_and_sealed_bytes)
        .saturating_add(1);
    storage
        .memory
        .budget_bytes
        .store(tightened_budget as u64, std::sync::atomic::Ordering::SeqCst);
    storage.enforce_memory_budget_if_needed().unwrap();
    assert_engine_memory_usage_reconciled(&storage);

    let lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let l0_segments = load_segments_for_level(&lane_path, 0).unwrap();
    assert!(
        !l0_segments.is_empty(),
        "budget pressure should flush sealed chunks to L0 before close"
    );

    let points = storage.select("budget_metric", &labels, 0, 10).unwrap();
    assert_eq!(
        points,
        vec![
            DataPoint::new(1, 1.0),
            DataPoint::new(2, 2.0),
            DataPoint::new(3, 3.0),
            DataPoint::new(4, 4.0),
            DataPoint::new(5, 5.0),
            DataPoint::new(6, 6.0),
        ]
    );
    assert_eq!(storage.memory_budget(), tightened_budget);
    let post_snapshot = storage.observability_snapshot();
    assert!(
        post_snapshot.memory.active_and_sealed_bytes < snapshot.memory.active_and_sealed_bytes,
        "spill pressure should reduce budgeted hot chunk state even when shared metadata remains"
    );

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing("budget_metric", &labels)
        .unwrap()
        .series_id;
    let sealed = storage.chunks.sealed_chunks[ChunkStorage::series_shard_idx(series_id)].read();
    let sealed_count = sealed
        .get(&series_id)
        .map(|chunks| chunks.len())
        .unwrap_or(0);
    assert!(
        sealed_count < 3,
        "oldest sealed chunks should be evicted after spill"
    );

    storage.close().unwrap();
}

#[test]
fn encoded_sealed_chunks_fit_the_memory_budget() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];
    let storage = new_memory_budget_test_storage(&temp_dir, 64 * 1024);

    storage
        .insert_rows(&[
            Row::with_labels("budget_metric", labels.clone(), DataPoint::new(1, 1.0)),
            Row::with_labels("budget_metric", labels.clone(), DataPoint::new(2, 2.0)),
            Row::with_labels("budget_metric", labels.clone(), DataPoint::new(3, 3.0)),
            Row::with_labels("budget_metric", labels.clone(), DataPoint::new(4, 4.0)),
            Row::with_labels("budget_metric", labels.clone(), DataPoint::new(5, 5.0)),
            Row::with_labels("budget_metric", labels.clone(), DataPoint::new(6, 6.0)),
        ])
        .unwrap();

    let lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let l0_segments = load_segments_for_level(&lane_path, 0).unwrap();
    assert!(
        l0_segments.is_empty(),
        "encoded-only sealed chunks should keep this workload under the configured memory budget"
    );

    assert_eq!(
        storage.select("budget_metric", &labels, 0, 10).unwrap(),
        vec![
            DataPoint::new(1, 1.0),
            DataPoint::new(2, 2.0),
            DataPoint::new(3, 3.0),
            DataPoint::new(4, 4.0),
            DataPoint::new(5, 5.0),
            DataPoint::new(6, 6.0),
        ]
    );
    assert!(storage.memory_used() <= storage.memory_budget());

    storage.close().unwrap();
}

#[test]
fn sparse_series_can_share_a_budget_smaller_than_their_combined_chunk_limits() {
    // Enough for the initial tails but less than one full block per key.
    let budget = 160 * 1024;
    let db = Config::new()
        .with_memory_budget(budget)
        .with_chunk_points(usize::from(u16::MAX))
        .with_write_timeout(Duration::ZERO)
        .build()
        .unwrap();
    let rows: Vec<_> = (0..128)
        .map(|id| {
            Row::with_labels(
                "load",
                vec![Label::new("host", id.to_string())],
                DataPoint::new(0, 0.25),
            )
        })
        .collect();
    db.insert_rows(&rows).unwrap();
    assert_engine_memory_usage_reconciled(&db);
    assert!(db.memory_used() < budget);
    assert_eq!(db.list_metrics().unwrap().len(), rows.len());
    for row in rows {
        assert_eq!(
            db.select(row.metric(), row.labels(), 0, 1).unwrap(),
            [row.data_point().clone()]
        );
    }
    db.close().unwrap();
}

#[test]
fn visibility_accounting_tracks_table_resizes_and_sparse_backfills() -> crate::Result<()> {
    let root = TempDir::new()?;
    let config = Config::new()
        .with_memory_budget(8 * 1024 * 1024)
        .with_data_path(root.path());
    let open = || super::super::bootstrap::open(config.clone(), false);
    let storage = open()?;
    let row = |id: usize, ts: i64| {
        Row::with_labels(
            "meter",
            vec![Label::new("id", id.to_string())],
            DataPoint::new(ts, ts),
        )
    };
    for group in 0..4 {
        let rows: Vec<_> = (0..128).map(|i| row(group * 128 + i, 0)).collect();
        storage.insert_rows(&rows)?;
        assert_engine_memory_usage_reconciled(&storage);
    }
    // Grow selected range vectors past the summary limit, then fill gaps
    // in reverse order so normalization can merge and shrink them.
    for ts in (2..=80).step_by(2).chain((1..80).rev().step_by(2)) {
        let rows: Vec<_> = (0..32).map(|id| row(id, ts)).collect();
        storage.insert_rows(&rows)?;
    }
    assert_engine_memory_usage_reconciled(&storage);
    storage.stop_workers_and_release()?;
    drop(storage);
    let storage = open()?;
    assert_engine_memory_usage_reconciled(&storage);
    storage.edit_rows(Some(&SeriesSelection::new().with_range(0..40)), &[])?;
    assert_engine_memory_usage_reconciled(&storage);
    storage.close()
}

#[test]
fn compacting_sparse_edits_releases_temporary_chunk_references() -> crate::Result<()> {
    let root = TempDir::new()?;
    let config = Config::new()
        .with_memory_budget(4 << 20)
        .with_data_path(root.path());
    let storage = super::super::bootstrap::open(config, false)?;
    let rows: Vec<_> = (0..224)
        .map(|id| {
            Row::with_labels(
                "load",
                vec![Label::new("id", id.to_string())],
                DataPoint::new(1, id),
            )
        })
        .collect();
    for batch in rows.chunks(223) {
        storage.edit_rows(None, batch)?;
    }
    assert_eq!(storage.stats().segments, 2);
    let before = storage.memory_used();
    storage.compact_until_settled()?;
    storage.sync_persisted_segments_from_disk_if_dirty()?;
    assert_eq!(storage.stats().segments, 1);
    assert_engine_memory_usage_reconciled(&storage);
    // Each key still has just one point in one chunk. Installing the new
    // root before retiring its inputs must not leave space for both.
    assert!(storage.memory_used() <= before);
    // Replacing just the first group must also reuse the table while
    // leaving the other series alone.
    for _ in 0..3 {
        storage.edit_rows(None, &rows[..223])?;
        assert_eq!(
            storage.select("load", rows[223].labels(), 1, 2)?,
            [DataPoint::new(1, 223)]
        );
        assert_engine_memory_usage_reconciled(&storage);
        assert!(storage.memory_used() <= before);
    }
    assert_eq!(storage.list_metrics()?.len(), rows.len());
    storage.close()
}

#[test]
fn a_large_batch_does_not_leave_a_point_sized_visibility_index() {
    let storage = Config::new()
        .with_memory_budget(4 * 1024 * 1024)
        .with_chunk_points(512)
        .build()
        .unwrap();
    let rows = (0..4096i64)
        .flat_map(|t| {
            [
                Row::new("dense", DataPoint::new(t, t)),
                Row::new("sparse", DataPoint::new(t * 2, t)),
            ]
        })
        .collect::<Vec<_>>();
    let check = || {
        let summaries = storage.visibility.series_visibility_summaries.read();
        assert_eq!(summaries.len(), 2);
        for summary in summaries.values() {
            assert!(
                summary.ranges.capacity()
                    <= super::super::state::SERIES_VISIBILITY_SUMMARY_MAX_RANGES
            );
        }
        drop(summaries);
        assert_engine_memory_usage_reconciled(&storage);
    };
    storage.insert_rows(&rows).unwrap();
    check();
    storage.flush().unwrap();
    storage
        .edit_rows(Some(&SeriesSelection::new().with_range(100..200)), &[])
        .unwrap();
    check();
    assert_eq!(
        storage.select("dense", &[], 0, 8192).unwrap().len(),
        4096 - 100
    );
    assert_eq!(
        storage.select("sparse", &[], 0, 8192).unwrap().len(),
        4096 - 50
    );
    storage.close().unwrap();
}

#[test]
fn memory_budget_stats_reflect_builder_configuration() {
    let storage = Config::new().with_memory_budget(1234).build().unwrap();
    let snapshot = storage.observability_snapshot();

    assert_eq!(storage.memory_budget(), 1234);
    assert_eq!(storage.memory_used(), snapshot.memory.budgeted_bytes);
}

#[test]
fn memory_budget_guard_rejects_writes_when_in_memory_budget_cannot_be_relaxed() {
    let storage = Config::new()
        .with_durability(crate::Durability::NoWal)
        .with_memory_budget(1)
        .with_write_timeout(Duration::ZERO)
        .with_current_time_override_for_tests(0)
        .build()
        .unwrap();

    let err = storage
        .insert_rows(&[Row::new("memory_guard_metric", DataPoint::new(1, 1.0))])
        .unwrap_err();
    assert!(matches!(
        err,
        TsinkError::MemoryBudgetExceeded { budget: 1, .. }
    ));
    assert!(
        storage
            .select("memory_guard_metric", &[], 0, 10)
            .unwrap()
            .is_empty(),
        "rejected writes must not mutate in-memory state"
    );
}

#[test]
fn memory_budget_rejects_registry_heavy_new_series_before_mutating_registry() {
    let temp_dir = TempDir::new().unwrap();
    let storage = ChunkStorage::new_with_data_path_and_options(
        1,
        None,
        Some(temp_dir.path().join(NUMERIC_LANE_ROOT)),
        None,
        1,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Nanoseconds,
            retention_window: i64::MAX,
            retention_enforced: false,
            partition_window: i64::MAX,
            max_active_partition_heads_per_series:
                crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
            max_writers: 1,
            write_timeout: Duration::ZERO,
            memory_budget_bytes: 2_048,
            cardinality_limit: usize::MAX,
            wal_size_limit_bytes: u64::MAX,
            admission_poll_interval: DEFAULT_ADMISSION_POLL_INTERVAL,
            compaction_interval: DEFAULT_COMPACTION_INTERVAL,
            background_threads_enabled: false,
            background_fail_fast: false,
            ..ChunkStorageOptions::default()
        },
    )
    .unwrap();

    let large_label_value = "x".repeat(4_096);
    let labels = vec![Label::new("host", large_label_value.clone())];
    let rows = vec![Row::with_labels(
        "registry_budget_metric",
        labels.clone(),
        DataPoint::new(1, 1.0),
    )];
    let estimated_registry_growth = registry_growth_estimate_for_rows(&storage, &rows);
    assert!(estimated_registry_growth > 0);
    storage.memory.budget_bytes.store(
        estimated_registry_growth.saturating_sub(1) as u64,
        std::sync::atomic::Ordering::Release,
    );

    let err = storage.insert_rows(&rows).unwrap_err();
    assert!(
        matches!(
            err,
            TsinkError::MemoryBudgetExceeded {
                budget,
                required
            } if budget + 1 == estimated_registry_growth && required > budget
        ),
        "unexpected error: {err:?}"
    );

    let snapshot = storage.observability_snapshot();
    assert_eq!(snapshot.memory.registry_bytes, 0);
    assert_eq!(
        snapshot.memory.active_and_sealed_bytes, 0,
        "admission should reject before active or sealed chunk state is created"
    );
    assert!(storage.catalog.registry.read().is_empty());
    assert!(
        storage
            .select("registry_budget_metric", &labels, 0, 10)
            .unwrap()
            .is_empty(),
        "rejected registry-heavy writes must not ingest points"
    );

    storage.close().unwrap();
}

#[test]
fn memory_budget_rejects_many_new_metrics_before_mutating_registry() {
    let temp_dir = TempDir::new().unwrap();
    let storage = new_memory_budget_test_storage(&temp_dir, usize::MAX as u64);

    let rows = (0..32)
        .map(|idx| {
            Row::with_labels(
                format!("metric_{idx:02}"),
                vec![Label::new("host", "shared")],
                DataPoint::new(1, idx as f64),
            )
        })
        .collect::<Vec<_>>();
    let estimated_registry_growth = registry_growth_estimate_for_rows(&storage, &rows);
    assert!(estimated_registry_growth > 0);
    storage.memory.budget_bytes.store(
        estimated_registry_growth.saturating_sub(1) as u64,
        std::sync::atomic::Ordering::Release,
    );

    let err = storage.insert_rows(&rows).unwrap_err();
    assert!(
        matches!(err, TsinkError::MemoryBudgetExceeded { .. }),
        "unexpected error: {err:?}"
    );

    let snapshot = storage.observability_snapshot();
    assert_eq!(snapshot.memory.registry_bytes, 0);
    assert_eq!(snapshot.memory.active_and_sealed_bytes, 0);
    assert!(storage.catalog.registry.read().is_empty());
    assert!(storage.materialized_series_snapshot().is_empty());

    storage.close().unwrap();
}

#[test]
fn memory_budget_rejects_many_new_label_pairs_before_mutating_registry() {
    let temp_dir = TempDir::new().unwrap();
    let storage = new_memory_budget_test_storage(&temp_dir, usize::MAX as u64);

    let rows = (0..32)
        .map(|idx| {
            Row::with_labels(
                "label_heavy_metric",
                vec![
                    Label::new("host", format!("node-{idx:02}")),
                    Label::new("rack", format!("rack-{}", idx % 8)),
                    Label::new(format!("dynamic_label_{idx:02}"), format!("value_{idx:02}")),
                ],
                DataPoint::new(1, idx as f64),
            )
        })
        .collect::<Vec<_>>();
    let estimated_registry_growth = registry_growth_estimate_for_rows(&storage, &rows);
    assert!(estimated_registry_growth > 0);
    storage.memory.budget_bytes.store(
        estimated_registry_growth.saturating_sub(1) as u64,
        std::sync::atomic::Ordering::Release,
    );

    let err = storage.insert_rows(&rows).unwrap_err();
    assert!(
        matches!(err, TsinkError::MemoryBudgetExceeded { .. }),
        "unexpected error: {err:?}"
    );

    let snapshot = storage.observability_snapshot();
    assert_eq!(snapshot.memory.registry_bytes, 0);
    assert_eq!(snapshot.memory.active_and_sealed_bytes, 0);
    assert!(storage.catalog.registry.read().is_empty());
    assert!(storage.materialized_series_snapshot().is_empty());

    storage.close().unwrap();
}

#[test]
fn restart_memory_reconciliation_counts_persisted_registry_and_index_state() {
    let temp_dir = TempDir::new().unwrap();

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_chunk_points(1)
            .with_durability(crate::Durability::NoWal)
            .with_current_time_override_for_tests(0)
            .build()
            .unwrap();

        for series_idx in 0..64 {
            storage
                .insert_rows(&[Row::with_labels(
                    "reopen_budget_metric",
                    vec![
                        Label::new("host", format!("host-{series_idx}")),
                        Label::new("rack", format!("rack-{}", series_idx % 8)),
                    ],
                    DataPoint::new(1, series_idx as f64),
                )])
                .unwrap();
        }

        storage.close().unwrap();
    }

    let reopened = Config::new()
        .with_data_path(temp_dir.path())
        .with_durability(crate::Durability::NoWal)
        .with_memory_budget(1_000_000)
        .with_current_time_override_for_tests(0)
        .build()
        .unwrap();
    let snapshot = reopened.observability_snapshot();
    let reconciled_used = reopened.memory_used();

    assert_eq!(snapshot.memory.budgeted_bytes, reconciled_used);
    assert!(
        snapshot.memory.registry_bytes > 0,
        "reopened storage should account for persisted registry state"
    );
    assert!(
        snapshot.memory.persisted_index_bytes > 0,
        "reopened storage should account for persisted chunk refs and timestamp indexes"
    );
    assert!(
        snapshot.memory.persisted_mmap_bytes > 0,
        "reopened storage should report segment file lengths separately"
    );

    let tightened_budget = 1;
    reopened.close().unwrap();

    let over_budget = Config::new()
        .with_data_path(temp_dir.path())
        .with_durability(crate::Durability::NoWal)
        .with_memory_budget(tightened_budget)
        .with_current_time_override_for_tests(0)
        .build()
        .unwrap();
    assert!(
        over_budget.memory_used() > over_budget.memory_budget(),
        "restart reconciliation should expose the full persisted footprint even under a tiny budget"
    );
    over_budget.close().unwrap();
}

#[test]
fn restart_query_budget_counts_persisted_indexes_and_rejects_new_writes() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_chunk_points(1)
            .with_durability(crate::Durability::NoWal)
            .with_current_time_override_for_tests(0)
            .build()
            .unwrap();

        storage
            .insert_rows(&[
                Row::with_labels(
                    "restart_query_budget_metric",
                    labels.clone(),
                    DataPoint::new(1, 1.0),
                ),
                Row::with_labels(
                    "restart_query_budget_metric",
                    labels.clone(),
                    DataPoint::new(2, 2.0),
                ),
            ])
            .unwrap();

        storage.close().unwrap();
    }

    let baseline = Config::new()
        .with_data_path(temp_dir.path())
        .with_durability(crate::Durability::NoWal)
        .with_memory_budget(1_000_000)
        .with_current_time_override_for_tests(0)
        .build()
        .unwrap();
    let baseline_snapshot = baseline.observability_snapshot();
    assert!(
        baseline_snapshot.memory.persisted_mmap_bytes > 0,
        "reopened storage should report segment file lengths"
    );
    let tightened_budget = baseline.memory_used().saturating_sub(1).max(1);
    baseline.close().unwrap();

    let reopened = Config::new()
        .with_data_path(temp_dir.path())
        .with_durability(crate::Durability::NoWal)
        .with_memory_budget(tightened_budget)
        .with_write_timeout(Duration::ZERO)
        .with_current_time_override_for_tests(0)
        .build()
        .unwrap();

    assert!(
        reopened.memory_used() > reopened.memory_budget(),
        "persisted indexes should keep the reopened storage over its tightened budget"
    );
    assert_eq!(
        reopened
            .select("restart_query_budget_metric", &labels, 0, 10)
            .unwrap(),
        vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)],
    );

    let err = reopened
        .insert_rows(&[Row::with_labels(
            "restart_query_budget_metric",
            labels.clone(),
            DataPoint::new(3, 3.0),
        )])
        .unwrap_err();
    assert!(
        matches!(
            err,
            TsinkError::MemoryBudgetExceeded { budget, required }
                if budget == tightened_budget && required > budget
        ),
        "unexpected error: {err:?}"
    );
    assert_eq!(
        reopened
            .select("restart_query_budget_metric", &labels, 0, 10)
            .unwrap(),
        vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)],
        "budget rejection after restart/query must not mutate persisted data",
    );

    reopened.close().unwrap();
}

#[test]
fn runtime_persisted_segment_load_updates_memory_budget_accounting() {
    let temp_dir = TempDir::new().unwrap();

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_chunk_points(1)
            .with_durability(crate::Durability::NoWal)
            .with_current_time_override_for_tests(0)
            .build()
            .unwrap();

        for series_idx in 0..16 {
            storage
                .insert_rows(&[Row::with_labels(
                    "refresh_budget_metric",
                    vec![Label::new("host", format!("node-{series_idx}"))],
                    DataPoint::new(1, series_idx as f64),
                )])
                .unwrap();
        }

        storage.close().unwrap();
    }

    let lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let loaded = load_segment_indexes(&lane_path).unwrap();
    let storage = ChunkStorage::new_with_data_path_and_options(
        1,
        None,
        Some(lane_path),
        None,
        loaded.next_segment_id,
        ChunkStorageOptions {
            memory_budget_bytes: 1_000_000,
            background_threads_enabled: false,
            background_fail_fast: false,
            ..ChunkStorageOptions::default()
        },
    )
    .unwrap();

    storage
        .add_persisted_segments_from_loaded(loaded.indexed_segments)
        .unwrap();
    assert_engine_memory_usage_reconciled(&storage);

    let snapshot = storage.observability_snapshot();
    assert!(
        snapshot.memory.persisted_index_bytes > 0,
        "runtime persisted refresh should update budgeted persisted-index bytes"
    );
    assert!(
        snapshot.memory.persisted_mmap_bytes > 0,
        "runtime persisted refresh should update mapped lengths"
    );

    let tightened_budget = storage.memory_used().saturating_sub(1).max(1);
    storage.memory.budget_bytes.store(
        tightened_budget as u64,
        std::sync::atomic::Ordering::Release,
    );
    storage.enforce_memory_budget_if_needed().unwrap();
    assert_engine_memory_usage_reconciled(&storage);
    assert!(
        storage.memory_used() > storage.memory_budget(),
        "persisted-index accounting should remain visible after runtime segment adoption"
    );

    storage.close().unwrap();
}

#[test]
fn delete_series_tombstone_accounting_reconciles_with_full_refresh() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];
    let storage = new_memory_budget_test_storage(&temp_dir, 1_000_000);

    storage
        .insert_rows(&[
            Row::with_labels(
                "delete_budget_metric",
                labels.clone(),
                DataPoint::new(1, 1.0),
            ),
            Row::with_labels(
                "delete_budget_metric",
                labels.clone(),
                DataPoint::new(2, 2.0),
            ),
        ])
        .unwrap();
    assert_engine_memory_usage_reconciled(&storage);

    let deleted = storage
        .mask_series(
            &SeriesSelection::new()
                .with_metric("delete_budget_metric")
                .with_matcher(SeriesMatcher::equal("host", "a")),
        )
        .unwrap();
    assert_eq!(deleted.matched_series, 1);
    assert_eq!(deleted.tombstones_applied, 1);
    assert!(
        storage.observability_snapshot().memory.tombstone_bytes > 0,
        "delete should budget the persisted tombstone footprint",
    );
    assert_engine_memory_usage_reconciled(&storage);

    storage.close().unwrap();
}

#[test]
fn cardinality_limit_rejects_new_series_beyond_limit() {
    let storage = Config::new()
        .with_cardinality_limit(1)
        .with_current_time_override_for_tests(0)
        .build()
        .unwrap();
    let labels_a = vec![Label::new("host", "a")];
    let labels_b = vec![Label::new("host", "b")];

    storage
        .insert_rows(&[Row::with_labels(
            "cardinality_guard_metric",
            labels_a.clone(),
            DataPoint::new(1, 1.0),
        )])
        .unwrap();

    let err = storage
        .insert_rows(&[Row::with_labels(
            "cardinality_guard_metric",
            labels_b.clone(),
            DataPoint::new(1, 2.0),
        )])
        .unwrap_err();
    assert!(matches!(
        err,
        TsinkError::CardinalityLimitExceeded { limit: 1, .. }
    ));

    storage
        .insert_rows(&[Row::with_labels(
            "cardinality_guard_metric",
            labels_a.clone(),
            DataPoint::new(2, 3.0),
        )])
        .unwrap();
    let points_a = storage
        .select("cardinality_guard_metric", &labels_a, 0, 10)
        .unwrap();
    assert_eq!(points_a.len(), 2);
    assert!(storage
        .select("cardinality_guard_metric", &labels_b, 0, 10)
        .unwrap()
        .is_empty());
}

#[test]
fn cardinality_limit_rejection_does_not_grow_string_dictionaries() {
    let storage = ChunkStorage::new_with_data_path_and_options(
        4,
        None,
        None,
        None,
        1,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Nanoseconds,
            retention_window: i64::MAX,
            retention_enforced: false,
            partition_window: i64::MAX,
            max_active_partition_heads_per_series:
                crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
            reject_late_writes: false,
            max_writers: 1,
            write_timeout: Duration::from_secs(1),
            memory_budget_bytes: u64::MAX,
            cardinality_limit: 1,
            wal_size_limit_bytes: u64::MAX,
            admission_poll_interval: DEFAULT_ADMISSION_POLL_INTERVAL,
            compaction_interval: DEFAULT_COMPACTION_INTERVAL,
            background_threads_enabled: false,
            background_fail_fast: false,
            #[cfg(test)]
            current_time_override: None,
        },
    )
    .unwrap();
    let baseline_labels = vec![Label::new("host", "baseline")];

    storage
        .insert_rows(&[Row::with_labels(
            "cardinality_dict_guard_metric",
            baseline_labels.clone(),
            DataPoint::new(1, 1.0),
        )])
        .unwrap();

    let (baseline_metric_len, baseline_label_name_len, baseline_label_value_len) = {
        let registry = storage.catalog.registry.read();
        (
            registry.metric_dictionary_len(),
            registry.label_name_dictionary_len(),
            registry.label_value_dictionary_len(),
        )
    };

    for attempt in 0..16 {
        let err = storage
            .insert_rows(&[Row::with_labels(
                format!("cardinality_dict_leak_metric_{attempt}"),
                vec![Label::new(
                    format!("dict_name_{attempt}"),
                    format!("dict_value_{attempt}"),
                )],
                DataPoint::new(2, attempt as f64),
            )])
            .unwrap_err();
        assert!(matches!(
            err,
            TsinkError::CardinalityLimitExceeded { limit: 1, .. }
        ));
    }

    let (metric_len, label_name_len, label_value_len) = {
        let registry = storage.catalog.registry.read();
        (
            registry.metric_dictionary_len(),
            registry.label_name_dictionary_len(),
            registry.label_value_dictionary_len(),
        )
    };

    assert_eq!(metric_len, baseline_metric_len);
    assert_eq!(label_name_len, baseline_label_name_len);
    assert_eq!(label_value_len, baseline_label_value_len);

    storage.close().unwrap();
}

#[test]
fn memory_budget_reconciles_after_concurrent_ingest_flush_and_queries() {
    const BUDGET: u64 = 64 << 20;
    let temp = TempDir::new().unwrap();
    let storage = Arc::new(new_memory_budget_test_storage(&temp, BUDGET));
    let start = Arc::new(std::sync::Barrier::new(4));
    let (finished, outcomes) = std::sync::mpsc::channel();
    let mut workers = Vec::new();
    for role in 0..4 {
        let storage = Arc::clone(&storage);
        let start = Arc::clone(&start);
        let finished = finished.clone();
        workers.push(std::thread::spawn(move || {
            start.wait();
            match role {
                0 | 1 => {
                    for ts in 1..=100 {
                        storage
                            .insert_rows(&[Row::with_labels(
                                "cpu",
                                vec![Label::new("id", format!("{role}-{}", ts % 8))],
                                DataPoint::new(ts, ts),
                            )])
                            .unwrap();
                    }
                }
                2 => {
                    for _ in 0..12 {
                        storage.background_flush_pipeline_once().unwrap();
                    }
                }
                _ => {
                    for _ in 0..100 {
                        let memory = storage.memory_observability_snapshot();
                        assert!(memory.budgeted_bytes < BUDGET as usize);
                        assert_eq!(
                            memory.budgeted_bytes,
                            memory.active_and_sealed_bytes
                                + memory.registry_bytes
                                + memory.metadata_cache_bytes
                                + memory.persisted_index_bytes
                                + if cfg!(windows) {
                                    memory.persisted_mmap_bytes
                                } else {
                                    0
                                }
                                + memory.tombstone_bytes
                        );
                    }
                }
            }
            finished.send(role).unwrap();
        }));
    }
    drop(finished);
    let mut done = Vec::new();
    while done.len() < workers.len() {
        done.push(
            outcomes
                .recv_timeout(Duration::from_secs(15))
                .unwrap_or_else(|err| panic!("workers completed {done:?}: {err}")),
        );
    }
    for worker in workers {
        worker.join().unwrap();
    }
    assert_engine_memory_usage_reconciled(&storage);
    storage.flush().unwrap();
    assert_engine_memory_usage_reconciled(&storage);
    let id = storage.catalog.registry.read().label_name_id("id").unwrap();
    assert!(storage
        .catalog
        .registry
        .read()
        .missing_label_postings_for_id(id)
        .is_empty());
    assert_engine_memory_usage_reconciled(&storage);
    assert_eq!(storage.stats().series, 16);
    storage.close().unwrap();
}
