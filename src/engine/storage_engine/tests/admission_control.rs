use super::*;

fn wait_for_condition<F>(timeout: Duration, poll_interval: Duration, condition: F) -> bool
where
    F: Fn() -> bool,
{
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if condition() {
            return true;
        }
        std::thread::sleep(poll_interval);
    }
    condition()
}

fn memory_required_for_rejected_write(storage: &ChunkStorage, rows: &[Row]) -> usize {
    storage
        .memory
        .budget_bytes
        .store(1, std::sync::atomic::Ordering::Release);
    match storage.insert_rows(rows) {
        Ok(()) => panic!("expected calibrated admission write to exceed the memory budget"),
        Err(TsinkError::MemoryBudgetExceeded { required, .. }) => required,
        Err(err) => panic!("expected memory budget error during calibration, got {err:?}"),
    }
}

#[test]
fn timestamp_precision_changes_retention_unit_conversion() {
    let seconds_storage = Config::new()
        .with_retention(Duration::from_secs(1))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_current_time_override_for_tests(0)
        .build()
        .unwrap();
    seconds_storage
        .insert_rows(&[Row::new("seconds", DataPoint::new(0, 1.0))])
        .unwrap();
    seconds_storage
        .insert_rows(&[Row::new("seconds", DataPoint::new(2, 2.0))])
        .unwrap();
    seconds_storage.set_current_time_override(2);
    let seconds_points = seconds_storage.select("seconds", &[], 0, 10).unwrap();
    assert_eq!(seconds_points, vec![DataPoint::new(2, 2.0)]);

    let millis_storage = Config::new()
        .with_retention(Duration::from_secs(1))
        .with_timestamp_precision(TimestampPrecision::Milliseconds)
        .with_current_time_override_for_tests(0)
        .build()
        .unwrap();
    millis_storage
        .insert_rows(&[Row::new("millis", DataPoint::new(0, 1.0))])
        .unwrap();
    millis_storage
        .insert_rows(&[Row::new("millis", DataPoint::new(2, 2.0))])
        .unwrap();
    millis_storage.set_current_time_override(2);
    let millis_points = millis_storage.select("millis", &[], 0, 10).unwrap();
    assert_eq!(millis_points.len(), 2);
}

#[test]
fn write_limiter_respects_configured_timeout() {
    let storage = ChunkStorage::new_with_data_path_and_options(
        8,
        None,
        None,
        None,
        1,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Nanoseconds,
            retention_window: i64::MAX,
            future_skew_window: default_future_skew_window(TimestampPrecision::Nanoseconds),
            retention_enforced: false,
            partition_window: i64::MAX,
            max_active_partition_heads_per_series:
                crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
            reject_late_writes: false,
            max_writers: 1,
            write_timeout: Duration::ZERO,
            memory_budget_bytes: u64::MAX,
            cardinality_limit: usize::MAX,
            wal_size_limit_bytes: u64::MAX,
            admission_poll_interval: DEFAULT_ADMISSION_POLL_INTERVAL,
            compaction_interval: DEFAULT_COMPACTION_INTERVAL,
            background_threads_enabled: true,
            background_fail_fast: false,
            #[cfg(test)]
            current_time_override: None,
        },
    )
    .unwrap();

    let _held_permit = storage.runtime.write_limiter.acquire();
    let err = storage
        .insert_rows(&[Row::new("write_timeout_metric", DataPoint::new(1, 1.0))])
        .unwrap_err();
    assert!(matches!(
        err,
        TsinkError::WriteTimeout {
            timeout_ms: 0,
            workers: 1
        }
    ));
}

#[test]
fn wal_pressure_with_busy_writer_permit_returns_limit_error_not_timeout() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path().join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
    let storage = ChunkStorage::new_with_data_path_and_options(
        8,
        Some(wal),
        Some(temp_dir.path().join(NUMERIC_LANE_ROOT)),
        None,
        1,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Nanoseconds,
            retention_window: i64::MAX,
            future_skew_window: default_future_skew_window(TimestampPrecision::Nanoseconds),
            retention_enforced: false,
            partition_window: i64::MAX,
            max_active_partition_heads_per_series:
                crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
            reject_late_writes: false,
            max_writers: 2,
            write_timeout: Duration::from_millis(100),
            memory_budget_bytes: u64::MAX,
            cardinality_limit: usize::MAX,
            wal_size_limit_bytes: 1,
            admission_poll_interval: DEFAULT_ADMISSION_POLL_INTERVAL,
            compaction_interval: DEFAULT_COMPACTION_INTERVAL,
            background_threads_enabled: true,
            background_fail_fast: false,
            #[cfg(test)]
            current_time_override: None,
        },
    )
    .unwrap();

    let _held_permit = storage.runtime.write_limiter.acquire();
    let err = storage
        .insert_rows(&[Row::new(
            "wal_pressure_drain_metric",
            DataPoint::new(1, 1.0),
        )])
        .unwrap_err();
    assert!(matches!(err, TsinkError::WalSizeLimitExceeded { .. }));
    // An empty log cannot hold this batch. Verify rejection without relying
    // on timing or on the scheduler running a background flush.
    let counters = storage.observability_snapshot().flush;
    assert_eq!(counters.admission_backpressure_delays_total, 0);
    assert_eq!(counters.admission_pressure_relief_requests_total, 0);
    assert_eq!(
        storage.persisted.wal.as_ref().unwrap().total_size_bytes(),
        0
    );
    assert_eq!(storage.catalog.registry.read().series_count(), 0);
}

#[test]
fn batch_larger_than_memory_budget_never_waits_for_a_flush() {
    const BUDGET: usize = 128 * 1024;
    let dir = TempDir::new().unwrap();
    let storage = Config::new()
        .with_data_path(dir.path())
        .with_memory_budget(BUDGET)
        .with_write_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let oversized = Row::new("packet", DataPoint::new(1, vec![42_u8; 2 * BUDGET]));
    assert!(matches!(
        storage.insert_rows(&[oversized]),
        Err(TsinkError::MemoryBudgetExceeded { budget: BUDGET, required }) if required >= 2 * BUDGET
    ));
    let counters = storage.observability_snapshot().flush;
    assert_eq!(counters.admission_backpressure_delays_total, 0);
    assert_eq!(counters.admission_pressure_relief_requests_total, 0);
    assert_eq!(storage.stats().wal_bytes, 0);
    assert_eq!(storage.stats().series, 0);

    let retry = DataPoint::new(1, 7_i64);
    storage
        .insert_rows(&[Row::new("packet", retry.clone())])
        .unwrap();
    storage.close().unwrap();
    let reopened = Config::new().with_data_path(dir.path()).build().unwrap();
    assert_eq!(reopened.select("packet", &[], 0, 2).unwrap(), [retry]);
    reopened.close().unwrap();
}

#[test]
fn new_key_and_value_must_fit_together_without_double_charging() -> crate::Result<()> {
    const BUDGET: usize = 64 * 1024;
    let metric = "k".repeat(8 * 1024);
    for disk in [false, true] {
        let dir = TempDir::new()?;
        let mut config = Config::new()
            .with_memory_budget(BUDGET)
            .with_write_timeout(Duration::from_millis(100));
        if disk {
            config = config.with_data_path(dir.path());
        }
        let storage = config.build()?;
        let before = storage.stats();
        let row = Row::new(&metric, DataPoint::new(1, "x".repeat(60 * 1024)));
        assert!(matches!(
            storage.insert_rows(&[row]),
            Err(TsinkError::MemoryBudgetExceeded { budget: BUDGET, required }) if required > BUDGET
        ));
        let counters = storage.observability_snapshot().flush;
        assert_eq!(counters.admission_backpressure_delays_total, 0);
        assert_eq!(counters.admission_pressure_relief_requests_total, 0);
        let after = storage.stats();
        assert_eq!(after.series, 0);
        assert_eq!(after.reserved_write_bytes, 0);
        assert_eq!(after.wal_bytes, 0);
        assert_eq!(after.memory_bytes, before.memory_bytes);
        assert_engine_memory_usage_reconciled(&storage);

        // This fits with one charge for the provisional key but not two.
        let smaller = DataPoint::new(1, "y".repeat(40 * 1024));
        storage.insert_rows(&[Row::new(&metric, smaller.clone())])?;
        assert_eq!(storage.select(&metric, &[], 0, 2)?, [smaller]);
        assert_eq!(storage.stats().reserved_write_bytes, 0);
        assert_engine_memory_usage_reconciled(&storage);
        storage.close()?;
    }
    Ok(())
}

#[test]
fn close_cancels_writer_waiting_for_admission_pressure() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path().join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
    let mut storage = Arc::new(
        ChunkStorage::new_with_data_path_and_options(
            8,
            Some(wal),
            Some(temp_dir.path().join(NUMERIC_LANE_ROOT)),
            None,
            1,
            ChunkStorageOptions {
                timestamp_precision: TimestampPrecision::Nanoseconds,
                retention_window: i64::MAX,
                future_skew_window: default_future_skew_window(TimestampPrecision::Nanoseconds),
                retention_enforced: false,
                partition_window: i64::MAX,
                max_active_partition_heads_per_series:
                    crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
                reject_late_writes: false,
                max_writers: 1,
                write_timeout: Duration::from_secs(2),
                memory_budget_bytes: u64::MAX,
                cardinality_limit: usize::MAX,
                wal_size_limit_bytes: u64::MAX,
                admission_poll_interval: Duration::from_millis(5),
                compaction_interval: DEFAULT_COMPACTION_INTERVAL,
                background_threads_enabled: false,
                background_fail_fast: false,
                #[cfg(test)]
                current_time_override: None,
            },
        )
        .unwrap(),
    );

    // Fill the log so the next batch could fit after a flush. The disabled
    // workers keep that writer waiting until close cancels admission.
    storage
        .insert_rows(&[Row::new(
            "existing_close_admission_pressure_metric",
            DataPoint::new(0, 1.0),
        )])
        .unwrap();
    let occupied = storage.persisted.wal.as_ref().unwrap().total_size_bytes();
    Arc::get_mut(&mut storage)
        .unwrap()
        .runtime
        .wal_size_limit_bytes = occupied;

    let writer_storage = Arc::clone(&storage);
    let writer = std::thread::spawn(move || {
        writer_storage.insert_rows(&[Row::new(
            "close_admission_pressure_metric",
            DataPoint::new(1, 1.0),
        )])
    });
    assert!(wait_for_condition(
        Duration::from_secs(1),
        Duration::from_millis(5),
        || {
            storage
                .observability_snapshot()
                .flush
                .admission_backpressure_delays_total
                > 0
        },
    ));

    let close_started = std::time::Instant::now();
    storage.close().unwrap();
    assert!(
        close_started.elapsed() < Duration::from_secs(1),
        "close should cancel admission backpressure instead of waiting for the write timeout",
    );
    assert!(matches!(
        writer.join().unwrap(),
        Err(TsinkError::StorageClosed)
    ));
}

#[test]
fn memory_pressure_relief_completes_with_busy_writer_permit() {
    let temp_dir = TempDir::new().unwrap();
    let lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let wal = FramedWal::open(temp_dir.path().join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
    let storage = ChunkStorage::new_with_data_path_and_options(
        8,
        Some(wal),
        Some(lane_path.clone()),
        None,
        1,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Nanoseconds,
            retention_window: i64::MAX,
            future_skew_window: default_future_skew_window(TimestampPrecision::Nanoseconds),
            retention_enforced: false,
            partition_window: i64::MAX,
            max_active_partition_heads_per_series:
                crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
            reject_late_writes: false,
            max_writers: 2,
            write_timeout: Duration::from_millis(100),
            memory_budget_bytes: u64::MAX,
            cardinality_limit: usize::MAX,
            wal_size_limit_bytes: u64::MAX,
            admission_poll_interval: DEFAULT_ADMISSION_POLL_INTERVAL,
            compaction_interval: DEFAULT_COMPACTION_INTERVAL,
            background_threads_enabled: true,
            background_fail_fast: false,
            #[cfg(test)]
            current_time_override: None,
        },
    )
    .unwrap();

    storage
        .insert_rows(&[
            Row::new("memory_pressure_drain_metric", DataPoint::new(1, 1.0)),
            Row::new("memory_pressure_drain_metric", DataPoint::new(2, 2.0)),
        ])
        .unwrap();

    storage
        .memory
        .budget_bytes
        .store(1, std::sync::atomic::Ordering::Release);
    storage.refresh_memory_usage();

    let _held_permit = storage.runtime.write_limiter.acquire();
    storage.enforce_memory_budget_if_needed().unwrap();
    assert!(
        !load_segments_for_level(&lane_path, 0).unwrap().is_empty(),
        "memory-pressure relief should still persist data while another writer permit is held",
    );
}

#[test]
fn memory_admission_backpressure_uses_background_flush_without_sealing_current_head() {
    let temp_dir = TempDir::new().unwrap();
    let lane_path = temp_dir.path().join(BLOB_LANE_ROOT);
    let first_blob = "a".repeat(4096);
    let second_blob = "b".repeat(4096);
    let third_blob = "c".repeat(4096);
    let fourth_blob = "d".repeat(4096);
    let build_storage = |root: &TempDir, write_timeout: Duration| {
        let wal = FramedWal::open(root.path().join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
        ChunkStorage::new_with_data_path_and_options(
            8,
            Some(wal),
            None,
            Some(root.path().join(BLOB_LANE_ROOT)),
            1,
            ChunkStorageOptions {
                timestamp_precision: TimestampPrecision::Nanoseconds,
                retention_window: i64::MAX,
                future_skew_window: default_future_skew_window(TimestampPrecision::Nanoseconds),
                retention_enforced: false,
                partition_window: 10,
                max_active_partition_heads_per_series:
                    crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
                reject_late_writes: false,
                max_writers: 1,
                write_timeout,
                memory_budget_bytes: 1_000_000,
                cardinality_limit: usize::MAX,
                wal_size_limit_bytes: u64::MAX,
                admission_poll_interval: Duration::from_millis(5),
                compaction_interval: DEFAULT_COMPACTION_INTERVAL,
                background_threads_enabled: false,
                background_fail_fast: false,
                #[cfg(test)]
                current_time_override: None,
            },
        )
        .unwrap()
    };
    let calibration_dir = TempDir::new().unwrap();
    let calibration = build_storage(&calibration_dir, Duration::ZERO);
    calibration
        .insert_rows(&[
            Row::new(
                "memory_backpressure_head_guard",
                DataPoint::new(1, first_blob.clone()),
            ),
            Row::new(
                "memory_backpressure_head_guard",
                DataPoint::new(11, second_blob.clone()),
            ),
            Row::new(
                "memory_backpressure_head_guard",
                DataPoint::new(21, third_blob.clone()),
            ),
        ])
        .unwrap();
    let fourth_row = Row::new(
        "memory_backpressure_head_guard",
        DataPoint::new(22, fourth_blob.clone()),
    );
    let pre_relief_required =
        memory_required_for_rejected_write(&calibration, std::slice::from_ref(&fourth_row));
    calibration
        .memory
        .budget_bytes
        .store(u64::MAX, std::sync::atomic::Ordering::Release);
    calibration.flush_background_eligible_active().unwrap();
    calibration.persist_segment().unwrap();
    let post_relief_required =
        memory_required_for_rejected_write(&calibration, std::slice::from_ref(&fourth_row));
    assert!(
        post_relief_required < pre_relief_required,
        "background-eligible flush should reduce admission memory requirement: pre={pre_relief_required} post={post_relief_required}",
    );
    let target_budget = pre_relief_required.saturating_sub(1);
    assert!(
        post_relief_required <= target_budget,
        "calibrated post-relief requirement should fit below the pressure budget: budget={target_budget} post={post_relief_required}",
    );

    let storage = std::sync::Arc::new(build_storage(&temp_dir, Duration::from_secs(1)));

    storage
        .insert_rows(&[
            Row::new(
                "memory_backpressure_head_guard",
                DataPoint::new(1, first_blob.clone()),
            ),
            Row::new(
                "memory_backpressure_head_guard",
                DataPoint::new(11, second_blob.clone()),
            ),
            Row::new(
                "memory_backpressure_head_guard",
                DataPoint::new(21, third_blob.clone()),
            ),
        ])
        .unwrap();

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing("memory_backpressure_head_guard", &[])
        .unwrap()
        .series_id;
    let before = storage.observability_snapshot();
    {
        let active = storage.active_shard(series_id).read();
        let state = active.get(&series_id).unwrap();
        assert_eq!(state.partition_head_count(), 3);
        assert_eq!(state.point_count(), 3);
    }

    storage
        .start_background_flush_thread(Duration::from_secs(60))
        .unwrap();
    storage
        .memory
        .budget_bytes
        .store(target_budget as u64, std::sync::atomic::Ordering::Release);

    storage
        .insert_rows(std::slice::from_ref(&fourth_row))
        .unwrap();

    assert!(
        wait_for_condition(Duration::from_secs(1), Duration::from_millis(10), || {
            !load_segments_for_level(&lane_path, 0).unwrap().is_empty()
                && storage
                    .observability_snapshot()
                    .flush
                    .persisted_segments_total
                    > before.flush.persisted_segments_total
        }),
        "background flush should publish a persisted segment while relieving admission pressure",
    );

    let after = storage.observability_snapshot();
    assert!(
        after.flush.admission_backpressure_delays_total
            > before.flush.admission_backpressure_delays_total
    );
    assert!(
        after.flush.admission_pressure_relief_requests_total
            > before.flush.admission_pressure_relief_requests_total
    );
    assert!(
        after.flush.admission_pressure_relief_observed_total
            > before.flush.admission_pressure_relief_observed_total
    );
    assert!(
        after.flush.persisted_segments_total > before.flush.persisted_segments_total,
        "background flush should persist the non-current head instead of fragmenting the live head",
    );
    {
        let active = storage.active_shard(series_id).read();
        let state = active.get(&series_id).unwrap();
        assert_eq!(state.partition_head_count(), 1);
        assert_eq!(
            state.point_count(),
            2,
            "admission pressure must keep the current partial head intact while appending the new point",
        );
    }
    assert_eq!(
        storage
            .select("memory_backpressure_head_guard", &[], 0, 30)
            .unwrap(),
        vec![
            DataPoint::new(1, first_blob),
            DataPoint::new(11, second_blob),
            DataPoint::new(21, third_blob),
            DataPoint::new(22, fourth_blob),
        ]
    );
}

#[test]
fn wal_admission_backpressure_rejects_without_flushing_current_head() {
    let temp_dir = TempDir::new().unwrap();
    let lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let wal = FramedWal::open(temp_dir.path().join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
    let mut storage = ChunkStorage::new_with_data_path_and_options(
        8,
        Some(wal),
        Some(lane_path.clone()),
        None,
        1,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Nanoseconds,
            retention_window: i64::MAX,
            future_skew_window: default_future_skew_window(TimestampPrecision::Nanoseconds),
            retention_enforced: false,
            partition_window: i64::MAX,
            max_active_partition_heads_per_series:
                crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
            reject_late_writes: false,
            max_writers: 1,
            write_timeout: Duration::from_millis(25),
            memory_budget_bytes: u64::MAX,
            cardinality_limit: usize::MAX,
            wal_size_limit_bytes: u64::MAX,
            admission_poll_interval: Duration::from_millis(5),
            compaction_interval: DEFAULT_COMPACTION_INTERVAL,
            background_threads_enabled: false,
            background_fail_fast: false,
            #[cfg(test)]
            current_time_override: None,
        },
    )
    .unwrap();

    storage
        .insert_rows(&[
            Row::new("wal_backpressure_head_guard", DataPoint::new(1, 1.0)),
            Row::new("wal_backpressure_head_guard", DataPoint::new(2, 2.0)),
        ])
        .unwrap();

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing("wal_backpressure_head_guard", &[])
        .unwrap()
        .series_id;
    let before = storage.observability_snapshot();
    let wal_size_limit = storage.persisted.wal.as_ref().unwrap().total_size_bytes();
    storage.runtime.wal_size_limit_bytes = wal_size_limit;

    let err = storage
        .insert_rows(&[Row::new(
            "wal_backpressure_head_guard",
            DataPoint::new(3, 3.0),
        )])
        .unwrap_err();
    assert!(matches!(
        err,
        TsinkError::WalSizeLimitExceeded { limit, required }
            if limit == wal_size_limit && required > limit
    ));

    let after = storage.observability_snapshot();
    assert!(
        after.flush.admission_backpressure_delays_total
            > before.flush.admission_backpressure_delays_total
    );
    assert!(
        after.flush.admission_pressure_relief_requests_total
            > before.flush.admission_pressure_relief_requests_total
    );
    assert_eq!(
        after.flush.admission_pressure_relief_observed_total,
        before.flush.admission_pressure_relief_observed_total,
        "no asynchronous relief should be observed when WAL pressure cannot clear without sealing the live head",
    );
    assert_eq!(
        after.flush.persisted_segments_total, before.flush.persisted_segments_total,
        "WAL backpressure must not persist the current partial head on the foreground write path",
    );
    assert!(
        load_segments_for_level(&lane_path, 0).unwrap().is_empty(),
        "rejected WAL-pressure writes must not publish persisted segments",
    );
    {
        let active = storage.active_shard(series_id).read();
        let state = active.get(&series_id).unwrap();
        assert_eq!(state.partition_head_count(), 1);
        assert_eq!(
            state.point_count(),
            2,
            "rejected WAL-pressure writes must leave the current partial head untouched",
        );
    }
}

#[test]
fn wal_size_limit_rejects_writes_against_many_segment_wals() {
    let temp_dir = TempDir::new().unwrap();
    let wal_dir = temp_dir.path().join(WAL_DIR_NAME);
    let template_definition = SeriesDefinitionFrame {
        series_id: 1,
        metric: "cpu_0000".to_string(),
        labels: vec![Label::new("host", "a")],
    };
    let segment_max_bytes =
        FramedWal::estimate_series_definition_frame_bytes(&template_definition).unwrap();
    let wal =
        FramedWal::open_with_options(&wal_dir, WalSyncMode::PerAppend, 128, segment_max_bytes)
            .unwrap();

    for series_id in 1..=64 {
        wal.append_series_definition(&SeriesDefinitionFrame {
            series_id,
            metric: format!("cpu_{series_id:04}"),
            labels: vec![Label::new("host", "a")],
        })
        .unwrap();
    }

    let wal_size_limit = wal.total_size_bytes();
    let wal_segment_count = wal.segment_count();
    assert!(wal_segment_count >= 32);

    let storage = ChunkStorage::new_with_data_path_and_options(
        8,
        Some(wal),
        None,
        None,
        1,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Nanoseconds,
            retention_window: i64::MAX,
            future_skew_window: default_future_skew_window(TimestampPrecision::Nanoseconds),
            retention_enforced: false,
            partition_window: i64::MAX,
            max_active_partition_heads_per_series:
                crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
            reject_late_writes: false,
            max_writers: 1,
            write_timeout: Duration::ZERO,
            memory_budget_bytes: u64::MAX,
            cardinality_limit: usize::MAX,
            wal_size_limit_bytes: wal_size_limit,
            admission_poll_interval: DEFAULT_ADMISSION_POLL_INTERVAL,
            compaction_interval: DEFAULT_COMPACTION_INTERVAL,
            background_threads_enabled: false,
            background_fail_fast: false,
            #[cfg(test)]
            current_time_override: None,
        },
    )
    .unwrap();

    let wal = storage.persisted.wal.as_ref().unwrap();
    assert_eq!(wal.total_size_bytes(), wal_size_limit);
    assert_eq!(wal.segment_count(), wal_segment_count);

    let err = storage
        .insert_rows(&[Row::new(
            "wal_many_segment_guard_metric",
            DataPoint::new(1, 1.0),
        )])
        .unwrap_err();
    assert!(matches!(
        err,
        TsinkError::WalSizeLimitExceeded { limit, required }
            if limit == wal_size_limit && required > limit
    ));
}

#[test]
fn close_blocks_until_in_flight_writer_releases_permit() {
    use std::sync::mpsc;
    use std::sync::Arc;
    use std::thread;

    let storage = Arc::new(
        ChunkStorage::new_with_data_path_and_options(
            8,
            None,
            None,
            None,
            1,
            ChunkStorageOptions {
                timestamp_precision: TimestampPrecision::Nanoseconds,
                retention_window: i64::MAX,
                future_skew_window: default_future_skew_window(TimestampPrecision::Nanoseconds),
                retention_enforced: false,
                partition_window: i64::MAX,
                max_active_partition_heads_per_series:
                    crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
                reject_late_writes: false,
                max_writers: 1,
                write_timeout: Duration::from_secs(2),
                memory_budget_bytes: u64::MAX,
                cardinality_limit: usize::MAX,
                wal_size_limit_bytes: u64::MAX,
                admission_poll_interval: DEFAULT_ADMISSION_POLL_INTERVAL,
                compaction_interval: DEFAULT_COMPACTION_INTERVAL,
                background_threads_enabled: true,
                background_fail_fast: false,
                #[cfg(test)]
                current_time_override: None,
            },
        )
        .unwrap(),
    );
    let labels = vec![Label::new("host", "a")];

    let held_permit = storage.runtime.write_limiter.acquire();

    let writer_storage = Arc::clone(&storage);
    let writer_labels = labels.clone();
    let (writer_tx, writer_rx) = mpsc::channel();
    let writer = thread::spawn(move || {
        let result = writer_storage.insert_rows(&[Row::with_labels(
            "close_race_metric",
            writer_labels,
            DataPoint::new(1, 1.0),
        )]);
        writer_tx.send(result).unwrap();
    });

    assert!(writer_rx.recv_timeout(Duration::from_millis(100)).is_err());

    let close_storage = Arc::clone(&storage);
    let (close_tx, close_rx) = mpsc::channel();
    let closer = thread::spawn(move || {
        let result = close_storage.close();
        close_tx.send(result).unwrap();
    });

    assert!(close_rx.recv_timeout(Duration::from_millis(100)).is_err());

    drop(held_permit);

    let close_result = close_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(close_result.is_ok());

    let writer_result = writer_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(matches!(writer_result, Err(TsinkError::StorageClosed)));

    writer.join().unwrap();
    closer.join().unwrap();
}

#[test]
fn wal_pressure_can_flush_the_current_head_without_waiting_for_the_timer() -> crate::Result<()> {
    let dir = TempDir::new()?;
    let storage = super::super::bootstrap::open(
        Config::new()
            .with_data_path(dir.path())
            .with_wal_size_limit(6000)
            .with_write_timeout(Duration::from_secs(2)),
        false,
    )?;
    storage.start_background_flush_thread(Duration::from_secs(60))?;
    let db = crate::Database::from_storage(Arc::clone(&storage));
    let row = |t: u8| DataPoint::new(i64::from(t), vec![t; 4096]);
    db.insert_batch(&[Row::new("payload", row(1))])?;
    assert_eq!(db.stats().segments, 0);
    // The two batches cannot coexist in the WAL. Persisting older
    // partitions alone would leave the first batch blocking the second.
    db.insert_batch(&[Row::new("payload", row(2))])?;
    assert_eq!(db.stats().segments, 1);
    db.close()?;
    let reopened = crate::Database::open(dir.path())?;
    assert_eq!(reopened.query("payload").collect()?, [row(1), row(2)]);
    reopened.close()
}

#[test]
fn concurrent_writers_cannot_spend_the_same_memory_reservation() -> crate::Result<()> {
    use std::sync::{mpsc, Mutex};
    let dir = TempDir::new()?;
    let storage = super::super::bootstrap::open(
        Config::new()
            .with_memory_budget(100 * 1024)
            .with_write_timeout(Duration::from_millis(100))
            .with_max_writers(2)
            .with_data_path(dir.path()),
        false,
    )?;
    let first = "first";
    // Pick a disjoint registry transaction shard so the second writer
    // reaches admission while the first writer is paused inside the WAL.
    let second = (0..)
        .map(|n| format!("second-{n}"))
        .find(|metric| {
            ChunkStorage::registry_series_shard_idx(first, &[])
                != ChunkStorage::registry_series_shard_idx(metric, &[])
        })
        .unwrap();
    let (arrived, pending) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    storage.set_ingest_post_samples_hook(move || {
        arrived.send(()).unwrap();
        wait.lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
    });
    let row = |metric: &str| Row::new(metric, DataPoint::new(0, vec![42u8; 64 * 1024]));
    let writer = storage.clone();
    let first_write = std::thread::spawn(move || writer.insert_rows(&[row(first)]));
    pending.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(storage.stats().reserved_write_bytes >= 64 * 1024);
    let result = storage.insert_rows(&[row(&second)]);
    resume.send(()).unwrap();
    first_write.join().unwrap()?;
    storage.clear_ingest_post_samples_hook();
    assert!(matches!(
        result,
        Err(TsinkError::MemoryBudgetExceeded { .. })
    ));
    assert_eq!(storage.stats().reserved_write_bytes, 0);
    assert_eq!(storage.stats().series, 1);
    assert!(storage.stats().memory_bytes <= storage.memory_budget());
    assert_engine_memory_usage_reconciled(&storage);
    storage.close()
}

#[test]
fn many_one_point_partitions_recheck_encoded_growth_before_commit() -> crate::Result<()> {
    let dir = TempDir::new()?;
    let storage = super::super::bootstrap::open(
        Config::new()
            .with_memory_budget(80 * 1024)
            .with_write_timeout(Duration::ZERO)
            .with_chunk_points(1)
            .with_data_path(dir.path()),
        false,
    )?;
    let rows = (0..1500i64)
        .map(|ts| Row::new("s", DataPoint::new(ts, ts)))
        .collect::<Vec<_>>();
    assert!(matches!(
        storage.insert_rows(&rows),
        Err(TsinkError::MemoryBudgetExceeded { .. })
    ));
    assert_eq!(storage.stats().reserved_write_bytes, 0);
    assert_eq!(storage.stats().wal_bytes, 0);
    assert_eq!(storage.stats().series, 0);
    storage.insert_rows(&rows[..1])?;
    assert_eq!(storage.stats().reserved_write_bytes, 0);
    storage.close()?;
    let db = crate::Database::open(dir.path())?;
    assert_eq!(db.query("s").collect()?, [DataPoint::new(0, 0i64)]);
    db.close()
}
