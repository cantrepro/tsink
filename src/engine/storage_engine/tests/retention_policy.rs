use super::*;

fn current_unix_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

fn chunk_storage_at_time(now: i64, retention_window: i64) -> ChunkStorage {
    ChunkStorage::new_with_data_path_and_options(
        8,
        None,
        None,
        None,
        1,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Seconds,
            retention_window,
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
}

#[test]
fn wal_size_limit_rejects_writes_that_cannot_fit_new_frames() {
    let temp_dir = TempDir::new().unwrap();
    let storage = builder_at_time(1)
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_write_timeout(Duration::ZERO)
        .with_wal_size_limit(1)
        .build()
        .unwrap();

    let err = storage
        .insert_rows(&[Row::new("wal_guard_metric", DataPoint::new(1, 1.0))])
        .unwrap_err();
    assert!(matches!(
        err,
        TsinkError::WalSizeLimitExceeded { limit: 1, .. }
    ));
    assert!(
        storage
            .select("wal_guard_metric", &[], 0, 10)
            .unwrap()
            .is_empty(),
        "WAL admission failure must not ingest points"
    );
}

#[test]
fn chunk_storage_default_retention_enforcement_matches_builder_default() {
    let chunk_defaults = ChunkStorageOptions::default();
    let builder_default = Config::new();
    assert_eq!(
        chunk_defaults.retention_enforced,
        builder_default.retention.is_some()
    );
}

#[test]
fn retention_window_hides_points_older_than_now_minus_window() {
    let storage = chunk_storage_at_time(100, 1);

    storage
        .insert_rows(&[Row::new("retention_metric", DataPoint::new(100, 1.0))])
        .unwrap();
    storage.set_current_time_override(102);
    storage
        .insert_rows(&[Row::new("retention_metric", DataPoint::new(102, 2.0))])
        .unwrap();

    let points = storage.select("retention_metric", &[], 0, 200).unwrap();
    assert_eq!(points, vec![DataPoint::new(102, 2.0)]);
}

#[test]
fn default_builder_accepts_historical_backfill_points() {
    let retention_secs = Duration::from_secs(14 * 24 * 3600).as_secs() as i64;
    let storage = builder_at_time(retention_secs + 1)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    storage
        .insert_rows(&[Row::new(
            "default_retention_metric",
            DataPoint::new(retention_secs + 1, 1.0),
        )])
        .unwrap();

    storage
        .insert_rows(&[Row::new("default_retention_metric", DataPoint::new(0, 0.0))])
        .unwrap();

    let points = storage
        .select("default_retention_metric", &[], 0, retention_secs + 2)
        .unwrap();
    assert_eq!(
        points,
        vec![
            DataPoint::new(0, 0.0),
            DataPoint::new(retention_secs + 1, 1.0),
        ]
    );
}

#[test]
fn enabling_two_week_retention_rejects_out_of_window_writes() {
    let retention_secs = Duration::from_secs(14 * 24 * 3600).as_secs() as i64;
    let storage = builder_at_time(retention_secs + 1)
        .with_retention(Duration::from_secs(retention_secs as u64))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    storage
        .insert_rows(&[Row::new(
            "default_retention_metric",
            DataPoint::new(retention_secs + 1, 1.0),
        )])
        .unwrap();

    let err = storage
        .insert_rows(&[Row::new("default_retention_metric", DataPoint::new(0, 0.0))])
        .unwrap_err();
    assert!(matches!(err, TsinkError::OutOfRetention { timestamp: 0 }));
}

#[test]
fn explicitly_setting_default_retention_rejects_out_of_window_writes() {
    let retention = Duration::from_secs(14 * 24 * 3600);
    let storage = builder_at_time(retention.as_secs() as i64 + 1)
        .with_retention(retention)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    storage
        .insert_rows(&[Row::new(
            "explicit_default_retention_metric",
            DataPoint::new(retention.as_secs() as i64 + 1, 1.0),
        )])
        .unwrap();

    let err = storage
        .insert_rows(&[Row::new(
            "explicit_default_retention_metric",
            DataPoint::new(0, 0.0),
        )])
        .unwrap_err();
    assert!(matches!(err, TsinkError::OutOfRetention { timestamp: 0 }));
}

#[test]
fn disabling_retention_enforcement_never_expires_or_rejects_points() {
    let storage = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    storage
        .insert_rows(&[Row::new("no_retention_metric", DataPoint::new(100, 1.0))])
        .unwrap();
    storage
        .insert_rows(&[Row::new("no_retention_metric", DataPoint::new(102, 2.0))])
        .unwrap();
    storage
        .insert_rows(&[Row::new("no_retention_metric", DataPoint::new(0, 0.0))])
        .unwrap();

    let points = storage.select("no_retention_metric", &[], 0, 200).unwrap();
    assert_eq!(
        points,
        vec![
            DataPoint::new(0, 0.0),
            DataPoint::new(100, 1.0),
            DataPoint::new(102, 2.0)
        ]
    );
}

#[test]
fn retention_sweeper_deletes_expired_persisted_segments_across_levels() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let labels = vec![Label::new("host", "a")];
    let registry = SeriesRegistry::new();
    let series_id = registry
        .resolve_or_insert("retention_swept_metric", &labels)
        .unwrap()
        .series_id;

    let mut expired_chunks = HashMap::new();
    expired_chunks.insert(
        series_id,
        vec![make_persisted_numeric_chunk(
            series_id,
            &[(1, 1.0), (2, 2.0)],
        )],
    );
    SegmentWriter::new(&lane_path, 0, 1)
        .unwrap()
        .write_segment(&registry, &expired_chunks)
        .unwrap();
    SegmentWriter::new(&lane_path, 1, 2)
        .unwrap()
        .write_segment(&registry, &expired_chunks)
        .unwrap();

    let mut retained_chunks = HashMap::new();
    retained_chunks.insert(
        series_id,
        vec![make_persisted_numeric_chunk(
            series_id,
            &[(100, 100.0), (101, 101.0)],
        )],
    );
    SegmentWriter::new(&lane_path, 2, 3)
        .unwrap()
        .write_segment(&registry, &retained_chunks)
        .unwrap();

    let storage = builder_at_time(110)
        .with_data_path(temp_dir.path())
        .with_durability(crate::Durability::NoWal)
        .with_retention(Duration::from_secs(10))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    assert!(load_segments_for_level(&lane_path, 0).unwrap().is_empty());
    assert!(load_segments_for_level(&lane_path, 1).unwrap().is_empty());
    let l2 = load_segments_for_level(&lane_path, 2).unwrap();
    assert_eq!(l2.len(), 1);
    assert_eq!(l2[0].manifest.segment_id, 3);

    let points = storage
        .select("retention_swept_metric", &labels, 0, 200)
        .unwrap();
    assert_eq!(
        points,
        vec![DataPoint::new(100, 100.0), DataPoint::new(101, 101.0)]
    );

    storage.close().unwrap();
}

#[test]
fn retention_sweep_reload_failure_keeps_existing_persisted_data_visible() {
    let temp_dir = TempDir::new().unwrap();
    let lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let labels = vec![Label::new("host", "a")];
    let registry = SeriesRegistry::new();
    let series_id = registry
        .resolve_or_insert("retention_reload_visibility_metric", &labels)
        .unwrap()
        .series_id;

    let mut expired_chunks = HashMap::new();
    expired_chunks.insert(
        series_id,
        vec![make_persisted_numeric_chunk(
            series_id,
            &[(1, 1.0), (2, 2.0)],
        )],
    );
    SegmentWriter::new(&lane_path, 0, 1)
        .unwrap()
        .write_segment(&registry, &expired_chunks)
        .unwrap();

    let mut retained_chunks = HashMap::new();
    retained_chunks.insert(
        series_id,
        vec![make_persisted_numeric_chunk(
            series_id,
            &[(100, 100.0), (101, 101.0)],
        )],
    );
    SegmentWriter::new(&lane_path, 2, 2)
        .unwrap()
        .write_segment(&registry, &retained_chunks)
        .unwrap();

    let storage = ChunkStorage::new_with_data_path_and_options(
        8,
        None,
        Some(lane_path.clone()),
        None,
        3,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Nanoseconds,
            retention_window: 10,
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
            current_time_override: Some(110),
        },
    )
    .unwrap();
    storage
        .apply_loaded_segment_indexes(load_segment_indexes(&lane_path).unwrap(), false)
        .unwrap();

    let before = storage
        .select("retention_reload_visibility_metric", &labels, 0, 200)
        .unwrap();
    assert_eq!(
        before,
        vec![DataPoint::new(100, 100.0), DataPoint::new(101, 101.0)]
    );

    // Introduce an on-disk conflict that makes future index reloads fail.
    let conflicting_registry = SeriesRegistry::new();
    conflicting_registry
        .register_series_with_id(series_id, "retention_reload_conflict_metric", &labels)
        .unwrap();
    let mut conflicting_chunks = HashMap::new();
    conflicting_chunks.insert(
        series_id,
        vec![make_persisted_numeric_chunk(series_id, &[(150, 150.0)])],
    );
    SegmentWriter::new(&lane_path, 1, 10)
        .unwrap()
        .write_segment(&conflicting_registry, &conflicting_chunks)
        .unwrap();

    let err = storage.sweep_expired_persisted_segments().unwrap_err();
    assert!(matches!(err, TsinkError::DataCorruption(_)));

    let after = storage
        .select("retention_reload_visibility_metric", &labels, 0, 200)
        .unwrap();
    assert_eq!(
        after,
        vec![DataPoint::new(100, 100.0), DataPoint::new(101, 101.0)]
    );
}

#[test]
fn retention_sweeper_is_disabled_when_retention_enforcement_is_off() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let labels = vec![Label::new("host", "a")];
    let registry = SeriesRegistry::new();
    let series_id = registry
        .resolve_or_insert("retention_unswept_metric", &labels)
        .unwrap()
        .series_id;

    let mut chunks = HashMap::new();
    chunks.insert(
        series_id,
        vec![make_persisted_numeric_chunk(
            series_id,
            &[(1, 1.0), (2, 2.0)],
        )],
    );
    SegmentWriter::new(&lane_path, 0, 1)
        .unwrap()
        .write_segment(&registry, &chunks)
        .unwrap();

    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_durability(crate::Durability::NoWal)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    let l0 = load_segments_for_level(&lane_path, 0).unwrap();
    assert_eq!(l0.len(), 1);
    assert_eq!(l0[0].manifest.segment_id, 1);

    let points = storage
        .select("retention_unswept_metric", &labels, 0, 10)
        .unwrap();
    assert_eq!(points, vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)]);

    storage.close().unwrap();
}

#[test]
fn retention_sweeper_rewrites_mixed_age_segments_and_persists_pruned_state_across_restart() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let labels = vec![Label::new("host", "a")];
    let registry = SeriesRegistry::new();
    let series_id = registry
        .resolve_or_insert("retention_rewrite_metric", &labels)
        .unwrap()
        .series_id;

    write_numeric_segment(
        &lane_path,
        &registry,
        series_id,
        2,
        1,
        &[(1, 1.0), (2, 2.0), (100, 100.0), (101, 101.0)],
    );

    let storage = builder_at_time(110)
        .with_data_path(temp_dir.path())
        .with_retention(Duration::from_secs(10))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_durability(crate::Durability::NoWal)
        .build()
        .unwrap();

    assert_eq!(
        storage
            .select("retention_rewrite_metric", &labels, 0, 200)
            .unwrap(),
        vec![DataPoint::new(100, 100.0), DataPoint::new(101, 101.0)]
    );

    let persisted = load_segments_for_level(&lane_path, 2).unwrap();
    assert_eq!(persisted.len(), 1);
    assert_eq!(persisted[0].manifest.min_ts, Some(100));
    assert_eq!(persisted[0].manifest.max_ts, Some(101));
    assert_eq!(
        persisted_timestamps_for_series(&persisted, series_id),
        vec![100, 101]
    );

    storage.close().unwrap();

    let reopened = builder_at_time(110)
        .with_data_path(temp_dir.path())
        .with_retention(Duration::from_secs(10))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_durability(crate::Durability::NoWal)
        .build()
        .unwrap();

    assert_eq!(
        reopened
            .select("retention_rewrite_metric", &labels, 0, 200)
            .unwrap(),
        vec![DataPoint::new(100, 100.0), DataPoint::new(101, 101.0)]
    );

    let persisted = load_segments_for_level(&lane_path, 2).unwrap();
    assert_eq!(persisted.len(), 1);
    assert_eq!(persisted[0].manifest.min_ts, Some(100));
    assert_eq!(persisted[0].manifest.max_ts, Some(101));
    assert_eq!(
        persisted_timestamps_for_series(&persisted, series_id),
        vec![100, 101]
    );

    reopened.close().unwrap();
}

#[test]
fn retention_pruned_restart_does_not_reuse_tombstoned_series_ids() {
    let temp_dir = TempDir::new().unwrap();
    let data_path = temp_dir.path();
    let deleted_labels = vec![Label::new("host", "deleted")];
    let replacement_labels = vec![Label::new("host", "replacement")];

    {
        let storage = builder_at_time(10)
            .with_data_path(data_path)
            .with_retention(Duration::from_secs(5))
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_durability(crate::Durability::NoWal)
            .build()
            .unwrap();

        storage
            .insert_rows(&[Row::with_labels(
                "retention_deleted_metric",
                deleted_labels.clone(),
                DataPoint::new(10, 1.0),
            )])
            .unwrap();
        storage
            .mask_series(
                &SeriesSelection::new()
                    .with_metric("retention_deleted_metric")
                    .with_matcher(SeriesMatcher::equal("host", "deleted")),
            )
            .unwrap();
        storage.close().unwrap();
    }

    {
        let storage = builder_at_time(30)
            .with_data_path(data_path)
            .with_retention(Duration::from_secs(5))
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_durability(crate::Durability::NoWal)
            .build()
            .unwrap();

        assert!(data_path
            .join(NUMERIC_LANE_ROOT)
            .join(crate::engine::tombstone::TOMBSTONES_FILE_NAME)
            .exists());
        storage.close().unwrap();
    }

    let reopened = builder_at_time(30)
        .with_data_path(data_path)
        .with_retention(Duration::from_secs(5))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_durability(crate::Durability::NoWal)
        .build()
        .unwrap();
    reopened
        .insert_rows(&[Row::with_labels(
            "retention_replacement_metric",
            replacement_labels.clone(),
            DataPoint::new(30, 2.0),
        )])
        .unwrap();

    assert_eq!(
        reopened
            .select("retention_replacement_metric", &replacement_labels, 0, 40)
            .unwrap(),
        vec![DataPoint::new(30, 2.0)]
    );
    reopened.close().unwrap();
}

#[test]
fn retention_sweeper_preserves_cutoff_after_masking_the_newest_point() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let storage = ChunkStorage::new_with_data_path_and_options(
        1,
        None,
        Some(temp_dir.path().join(NUMERIC_LANE_ROOT)),
        None,
        1,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Seconds,
            retention_window: 15,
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
            current_time_override: None,
        },
    )
    .unwrap();
    let now = current_unix_seconds();
    let oldest = now - 30;
    let fallback = now - 20;
    let anchor = now;
    let oldest_labels = vec![Label::new("host", "oldest")];
    let fallback_labels = vec![Label::new("host", "fallback")];
    let anchor_labels = vec![Label::new("host", "anchor")];

    for (labels, timestamp, value) in [
        (oldest_labels.clone(), oldest, 1.0),
        (fallback_labels.clone(), fallback, 2.0),
        (anchor_labels.clone(), anchor, 3.0),
    ] {
        storage.set_current_time_override(timestamp);
        storage
            .insert_rows(&[Row::with_labels(
                "retention_repair_metric",
                labels,
                DataPoint::new(timestamp, value),
            )])
            .unwrap();
        storage.flush_all_active().unwrap();
        assert!(storage.persist_segment().unwrap());
    }
    storage.set_current_time_override(anchor);

    assert!(storage
        .select(
            "retention_repair_metric",
            &oldest_labels,
            oldest - 1,
            anchor + 1
        )
        .unwrap()
        .is_empty());
    assert!(storage
        .select(
            "retention_repair_metric",
            &fallback_labels,
            oldest - 1,
            anchor + 1
        )
        .unwrap()
        .is_empty());
    assert_eq!(storage.active_retention_cutoff(), Some(anchor - 15));

    storage
        .mask_series(
            &SeriesSelection::new()
                .with_metric("retention_repair_metric")
                .with_matcher(SeriesMatcher::equal("host", "anchor")),
        )
        .unwrap();

    assert_eq!(storage.active_retention_cutoff(), Some(anchor - 15));
    assert!(storage
        .select(
            "retention_repair_metric",
            &oldest_labels,
            oldest - 1,
            anchor + 1
        )
        .unwrap()
        .is_empty());
    assert!(storage
        .select(
            "retention_repair_metric",
            &fallback_labels,
            oldest - 1,
            anchor + 1
        )
        .unwrap()
        .is_empty());
    assert!(storage
        .select(
            "retention_repair_metric",
            &anchor_labels,
            oldest - 1,
            anchor + 1
        )
        .unwrap()
        .is_empty());

    assert_eq!(storage.sweep_expired_persisted_segments().unwrap(), 2);
    storage.close().unwrap();

    let reopened = builder_at_time(anchor)
        .with_data_path(temp_dir.path())
        .with_retention(Duration::from_secs(15))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_durability(crate::Durability::NoWal)
        .build()
        .unwrap();

    assert_eq!(reopened.active_retention_cutoff(), Some(anchor - 15));
    assert!(reopened
        .select(
            "retention_repair_metric",
            &oldest_labels,
            oldest - 1,
            anchor + 1
        )
        .unwrap()
        .is_empty());
    assert!(reopened
        .select(
            "retention_repair_metric",
            &fallback_labels,
            oldest - 1,
            anchor + 1
        )
        .unwrap()
        .is_empty());
    assert!(reopened
        .select(
            "retention_repair_metric",
            &anchor_labels,
            oldest - 1,
            anchor + 1
        )
        .unwrap()
        .is_empty());
    reopened.close().unwrap();
}

#[test]
fn future_points_preserve_the_wall_clock_cutoff_across_restart() {
    let temp_dir = TempDir::new().unwrap();
    let metric = "future_restart_metric";
    let now = current_unix_seconds();
    let recent = now - 60;
    let current = now;
    let future = now + 30 * 24 * 3600;

    {
        let storage = builder_at_time(now)
            .with_data_path(temp_dir.path())
            .with_retention(Duration::from_secs(12 * 3600))
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .build()
            .unwrap();

        storage
            .insert_rows(&[
                Row::new(metric, DataPoint::new(future, 3.0)),
                Row::new(metric, DataPoint::new(recent, 1.0)),
                Row::new(metric, DataPoint::new(current, 2.0)),
            ])
            .unwrap();

        assert_eq!(storage.active_retention_cutoff(), Some(now - 12 * 3600));

        storage.close().unwrap();
    }

    let reopened = builder_at_time(now)
        .with_data_path(temp_dir.path())
        .with_retention(Duration::from_secs(12 * 3600))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    assert_eq!(
        reopened
            .select(metric, &[], recent - 1, future + 1)
            .unwrap(),
        vec![
            DataPoint::new(recent, 1.0),
            DataPoint::new(current, 2.0),
            DataPoint::new(future, 3.0),
        ]
    );
    assert_eq!(reopened.active_retention_cutoff(), Some(now - 12 * 3600));

    reopened.close().unwrap();
}

#[test]
fn future_only_writes_still_enforce_retention_against_wall_clock() {
    let now = current_unix_seconds();
    let retention = Duration::from_secs(5 * 60);
    let future = future_timestamp(now);
    let too_old = now - retention.as_secs() as i64 - 1;

    let storage = builder_at_time(now)
        .with_retention(retention)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    storage
        .insert_rows(&[Row::new(
            "future_only_retention_metric",
            DataPoint::new(future, 1.0),
        )])
        .unwrap();

    assert_eq!(storage.active_retention_cutoff(), Some(now - 300));

    let err = storage
        .insert_rows(&[Row::new(
            "future_only_retention_metric",
            DataPoint::new(too_old, 0.0),
        )])
        .unwrap_err();
    assert!(matches!(
        err,
        TsinkError::OutOfRetention { timestamp } if timestamp == too_old
    ));

    assert_eq!(
        storage
            .select("future_only_retention_metric", &[], too_old, future + 1)
            .unwrap(),
        vec![DataPoint::new(future, 1.0)]
    );

    storage.close().unwrap();
}

#[test]
fn future_data_does_not_expire_retained_segments() {
    let data_dir = TempDir::new().unwrap();
    super::identify_fixture(data_dir.path(), TimestampPrecision::Seconds);
    let lane_path = data_dir.path().join(NUMERIC_LANE_ROOT);
    let labels = vec![Label::new("host", "a")];
    let registry = SeriesRegistry::new();
    let series_id = registry
        .resolve_or_insert("future_persisted_metric", &labels)
        .unwrap()
        .series_id;
    let now = current_unix_seconds();

    write_numeric_segment(
        &lane_path,
        &registry,
        series_id,
        2,
        1,
        &[(now - 2 * 3600, 1.0), (now - 2 * 3600 + 1, 2.0)],
    );
    write_numeric_segment(
        &lane_path,
        &registry,
        series_id,
        2,
        2,
        &[(now - 300, 3.0), (now - 299, 4.0)],
    );
    write_numeric_segment(
        &lane_path,
        &registry,
        series_id,
        2,
        3,
        &[
            (future_timestamp(now), 5.0),
            (future_timestamp(now) + 1, 6.0),
        ],
    );

    let storage = builder_at_time(now)
        .with_data_path(data_dir.path())
        .with_retention(Duration::from_secs(7 * 24 * 3600))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_durability(crate::Durability::NoWal)
        .build()
        .unwrap();

    let snapshot = storage.observability_snapshot();
    assert_eq!(snapshot.flush.expired_segments_total, 0);
    assert_eq!(snapshot.flush.segments_visible, 3);
    assert_eq!(storage.active_retention_cutoff(), Some(now - 7 * 24 * 3600));

    let local_l2 = load_segments_for_level(&lane_path, 2).unwrap();
    assert_eq!(local_l2.len(), 3);
    assert!(local_l2
        .iter()
        .any(|segment| segment.manifest.segment_id == 1));
    assert!(local_l2
        .iter()
        .any(|segment| segment.manifest.segment_id == 2));
    assert!(local_l2
        .iter()
        .any(|segment| segment.manifest.segment_id == 3));

    assert_eq!(
        storage
            .select(
                "future_persisted_metric",
                &labels,
                now - 10_000,
                future_timestamp(now) + 2
            )
            .unwrap(),
        vec![
            DataPoint::new(now - 2 * 3600, 1.0),
            DataPoint::new(now - 2 * 3600 + 1, 2.0),
            DataPoint::new(now - 300, 3.0),
            DataPoint::new(now - 299, 4.0),
            DataPoint::new(future_timestamp(now), 5.0),
            DataPoint::new(future_timestamp(now) + 1, 6.0),
        ]
    );

    storage.close().unwrap();
}

fn future_timestamp(now: i64) -> i64 {
    now + 30 * 24 * 3600
}

fn write_numeric_segment(
    lane_path: &std::path::Path,
    registry: &SeriesRegistry,
    series_id: u64,
    level: u8,
    segment_id: u64,
    points: &[(i64, f64)],
) {
    let mut chunks = HashMap::new();
    chunks.insert(
        series_id,
        vec![make_persisted_numeric_chunk(series_id, points)],
    );
    SegmentWriter::new(lane_path, level, segment_id)
        .unwrap()
        .write_segment(registry, &chunks)
        .unwrap();
}

fn persisted_timestamps_for_series(
    segments: &[crate::engine::segment::LoadedSegment],
    series_id: u64,
) -> Vec<i64> {
    segments
        .iter()
        .filter_map(|segment| segment.chunks_by_series.get(&series_id))
        .flat_map(|chunks| chunks.iter())
        .flat_map(|chunk| {
            if !chunk.points.is_empty() {
                return chunk
                    .points
                    .iter()
                    .map(|point| point.ts)
                    .collect::<Vec<_>>();
            }

            Encoder::decode_chunk_points_from_payload(
                chunk.header.lane,
                chunk.header.ts_codec,
                chunk.header.value_codec,
                chunk.header.point_count as usize,
                &chunk.encoded_payload,
            )
            .unwrap()
            .into_iter()
            .map(|point| point.ts)
            .collect::<Vec<_>>()
        })
        .collect()
}

fn open_without_workers(root: &Path, now: i64) -> Arc<ChunkStorage> {
    super::super::bootstrap::open(
        builder_at_time(now)
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_retention(Duration::from_secs(10))
            .with_data_path(root),
        false,
    )
    .unwrap()
}

#[test]
fn masked_points_reject_the_batch_without_moving_the_cutoff() {
    let temp = TempDir::new().unwrap();
    let db = open_without_workers(temp.path(), 100);
    db.insert_rows(&[Row::new("hidden", DataPoint::new(100, true))])
        .unwrap();
    db.mask_series(&SeriesSelection::new().with_metric("hidden"))
        .unwrap();

    let boundary = Row::new("sample", DataPoint::new(90, 42_i64));
    assert!(matches!(
        db.insert_rows(&[
            Row::new("sample", DataPoint::new(89, 41_i64)),
            Row::new("live", DataPoint::new(105, true))
        ]),
        Err(TsinkError::OutOfRetention { timestamp: 89 })
    ));
    assert!(matches!(
        db.insert_rows(&[
            boundary.clone(),
            Row::new("hidden", DataPoint::new(105, true))
        ]),
        Err(TsinkError::RangeMasked { timestamp: 105 })
    ));
    assert!(db.select("sample", &[], 0, 200).unwrap().is_empty());
    assert!(db.select("live", &[], 0, 200).unwrap().is_empty());
    db.insert_rows(&[boundary, Row::new("live", DataPoint::new(105, true))])
        .unwrap();
    assert_eq!(db.active_retention_cutoff(), Some(90));
    db.stop_workers_and_release().unwrap();
    drop(db);

    let db = open_without_workers(temp.path(), 100);
    assert_eq!(db.active_retention_cutoff(), Some(90));
    assert_eq!(
        db.select("sample", &[], 0, 200).unwrap(),
        [DataPoint::new(90, 42_i64)]
    );
    assert!(db.select("hidden", &[], 0, 200).unwrap().is_empty());
    db.close().unwrap();
}

#[test]
fn retention_retries_inventory_and_catalog_sync_without_losing_outputs() {
    use crate::engine::fs_utils::fail_directory_sync_once;
    use crate::engine::segment::list_segment_dirs;
    for catalog in [false, true] {
        let temp = TempDir::new().unwrap();
        let db = open_without_workers(temp.path(), 100);
        let lane = temp.path().join(NUMERIC_LANE_ROOT);
        db.insert_rows(&[95, 100, 105].map(|ts| Row::new("sample", DataPoint::new(ts, ts))))
            .unwrap();
        db.flush_pipeline_once().unwrap();
        let initial = list_segment_dirs(&lane).unwrap();
        assert_eq!(initial.len(), 1);
        db.set_current_time_override(110);
        let target = if catalog {
            temp.path().to_owned()
        } else {
            lane.clone()
        };
        let fault = fail_directory_sync_once(target, "injected retention sync");
        let err = db.sweep_expired_persisted_segments().unwrap_err();
        drop(fault);
        assert!(err.to_string().contains("injected retention sync"), "{err}");
        let during = list_segment_dirs(&lane).unwrap();
        assert_eq!(
            during.len(),
            2,
            "both generations must survive an uncertain publication"
        );
        assert!(initial[0].is_dir());
        let expected = vec![DataPoint::new(100, 100_i64), DataPoint::new(105, 105_i64)];
        assert_eq!(db.select("sample", &[], 0, 200).unwrap(), expected);
        db.sweep_expired_persisted_segments().unwrap();
        assert_eq!(list_segment_dirs(&lane).unwrap().len(), 1);
        assert!(!initial[0].exists());
        assert_eq!(db.select("sample", &[], 0, 200).unwrap(), expected);
        db.close().unwrap();
        // With retention off, a forgotten input would resurrect its old point.
        let db = Config::new()
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .open(temp.path())
            .unwrap();
        assert_eq!(db.query("sample").collect().unwrap(), expected);
        db.close().unwrap();
    }
}

#[test]
fn clock_rollback_while_staging_cancels_a_stale_retention_plan() {
    use std::sync::{mpsc, Mutex};
    let temp = TempDir::new().unwrap();
    let db = open_without_workers(temp.path(), 100);
    db.insert_rows(&[92, 100].map(|ts| Row::new("sample", DataPoint::new(ts, ts))))
        .unwrap();
    db.flush_pipeline_once().unwrap();
    db.insert_rows(&[Row::new("anchor", DataPoint::new(105, true))])
        .unwrap();
    assert_eq!(db.active_retention_cutoff(), Some(90));
    // The future sample alone must not cause a physical rewrite.
    assert_eq!(db.sweep_expired_persisted_segments().unwrap(), 0);
    db.set_current_time_override(105);
    assert_eq!(db.active_retention_cutoff(), Some(95));
    let (tx, ready) = mpsc::sync_channel(1);
    let (resume, rx) = mpsc::sync_channel(1);
    let rx = Mutex::new(rx);
    db.set_post_flush_maintenance_stage_hook(move || {
        tx.send(()).unwrap();
        rx.lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
    });
    let worker = Arc::clone(&db);
    let handle = std::thread::spawn(move || worker.sweep_expired_persisted_segments());
    ready.recv_timeout(Duration::from_secs(5)).unwrap();
    db.set_current_time_override(100);
    db.mask_series(&SeriesSelection::new().with_metric("anchor"))
        .unwrap();
    assert_eq!(db.active_retention_cutoff(), Some(90));
    resume.send(()).unwrap();
    assert_eq!(handle.join().unwrap().unwrap(), 0);
    db.clear_post_flush_maintenance_stage_hook();
    let expected = vec![DataPoint::new(92, 92_i64), DataPoint::new(100, 100_i64)];
    assert_eq!(db.select("sample", &[], 0, 200).unwrap(), expected);
    db.close().unwrap();
    let db = open_without_workers(temp.path(), 100);
    assert_eq!(db.select("sample", &[], 0, 200).unwrap(), expected);
    db.close().unwrap();
}

#[test]
fn a_log_batch_after_retiring_the_final_segment_keeps_its_series_identity() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let db = open_without_workers(dir, 100);
    db.insert_rows(&[Row::new("sensor", DataPoint::new(100, 10_i64))])
        .unwrap();
    db.flush_pipeline_once().unwrap();
    db.set_current_time_override(120);
    assert_eq!(db.sweep_expired_persisted_segments().unwrap(), 1);
    db.insert_rows(&[Row::new("sensor", DataPoint::new(120, 20_i64))])
        .unwrap();
    // Stop before flushing. Only the committed WAL and registry remain.
    db.stop_workers_and_release().unwrap();
    drop(db);
    let reopened = open_without_workers(dir, 120);
    assert_eq!(
        reopened.select("sensor", &[], 0, 150).unwrap(),
        [DataPoint::new(120, 20_i64)]
    );
    reopened.close().unwrap();
}

#[test]
fn a_new_batch_recovers_after_retention_even_without_registry_files() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let db = open_without_workers(dir, 100);
    let labels = [Label::new("host", "lab")];
    let row = |t| Row::with_labels("sensor", labels.to_vec(), DataPoint::new(t, t));
    db.insert_rows(&[row(100)]).unwrap();
    db.flush_pipeline_once().unwrap();
    db.set_current_time_override(120);
    assert_eq!(db.sweep_expired_persisted_segments().unwrap(), 1);
    db.insert_rows(&[row(120), row(121)]).unwrap();
    let writes = db
        .persisted
        .wal
        .as_ref()
        .unwrap()
        .replay_committed_writes()
        .unwrap();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].series_definitions.len(), 1);
    db.stop_workers_and_release().unwrap();
    drop(db);
    let checkpoint = dir.join(SERIES_INDEX_FILE_NAME);
    std::fs::remove_file(&checkpoint).unwrap();
    // The retirement checkpoint already discarded the old registry deltas.
    assert!(!SeriesRegistry::incremental_dir(&checkpoint)
        .try_exists()
        .unwrap());
    let reopened = open_without_workers(dir, 120);
    assert_eq!(
        reopened.select("sensor", &labels, 0, 150).unwrap(),
        [DataPoint::new(120, 120_i64), DataPoint::new(121, 121_i64)]
    );
    reopened.close().unwrap();
}

#[test]
fn replay_resolves_stored_series_ids_before_registry_pruning() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let db = open_without_workers(dir, 100);
    db.insert_rows(&[Row::new("sensor", DataPoint::new(100, 10_i64))])
        .unwrap();
    db.flush_pipeline_once().unwrap();
    db.set_current_time_override(120);
    // A writer can still log the resolved ID after its last segment expires.
    // Hold its permit until the legacy sample-only record is published.
    let writer = db.runtime.write_limiter.acquire();
    assert_eq!(db.sweep_expired_persisted_segments().unwrap(), 1);
    assert!(db.retention_prune_pending());
    let id = db
        .catalog
        .registry
        .read()
        .resolve_existing("sensor", &[])
        .unwrap()
        .series_id;
    let sample = SamplesBatchFrame::from_points(
        id,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 120,
            value: Value::I64(20),
        }],
    )
    .unwrap();
    db.persisted
        .wal
        .as_ref()
        .unwrap()
        .append_samples(&[sample])
        .unwrap();
    drop(writer);
    db.stop_workers_and_release().unwrap();
    drop(db);
    let reopened = open_without_workers(dir, 120);
    assert_eq!(
        reopened.select("sensor", &[], 0, 150).unwrap(),
        [DataPoint::new(120, 20_i64)]
    );
    reopened.close().unwrap();
}

#[test]
fn concurrent_write_survives_retention_rewrite_and_log_recovery() {
    use std::sync::{mpsc, Mutex};
    let temp = TempDir::new().unwrap();
    let db = open_without_workers(temp.path(), 100);
    let rows = |ts: i64| Row::new("sample", DataPoint::new(ts, ts));
    db.insert_rows(&[95, 100, 105].map(rows)).unwrap();
    db.flush_pipeline_once().unwrap();
    let handle = crate::Database::from_storage(db.clone());
    let old = handle.query("sample").iter().unwrap();
    db.set_current_time_override(106);
    let (tx, ready) = mpsc::sync_channel(1);
    let (resume, rx) = mpsc::sync_channel(1);
    let rx = Mutex::new(rx);
    let timeout = Duration::from_secs(10);
    db.set_post_flush_maintenance_stage_hook(move || {
        tx.send(()).unwrap();
        rx.lock()
            .unwrap()
            .recv_timeout(timeout)
            .expect("concurrent insert finished");
    });
    let worker = db.clone();
    let sweep = std::thread::spawn(move || worker.sweep_expired_persisted_segments());
    ready.recv_timeout(timeout).expect("retention plan staged");
    handle.insert_batch(&[98, 105, 106].map(rows)).unwrap();
    let expected = [98, 100, 105, 106].map(|ts| DataPoint::new(ts, ts));
    assert_eq!(handle.query("sample").collect().unwrap(), expected);
    resume.send(()).unwrap();
    sweep.join().unwrap().unwrap();
    db.clear_post_flush_maintenance_stage_hook();
    assert_eq!(
        old.collect::<crate::Result<Vec<_>>>().unwrap(),
        [95, 100, 105].map(|t| DataPoint::new(t, t))
    );
    assert_eq!(handle.query("sample").collect().unwrap(), expected);
    db.stop_workers_and_release().unwrap();
    let reopened = open_without_workers(temp.path(), 106);
    assert_eq!(reopened.select("sample", &[], 0, 200).unwrap(), expected);
    reopened.close().unwrap();
}

#[test]
fn expiry_has_the_same_effect_before_and_after_reopen() -> crate::Result<()> {
    use crate::Database;
    let temp = TempDir::new()?;
    let open = |now| {
        let config = builder_at_time(now)
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_retention(Duration::from_secs(60))
            .with_data_path(temp.path());
        super::super::bootstrap::open(config, false)
    };
    let store = open(1000)?;
    let db = Database::from_storage(store.clone());
    db.insert("sample", 1000, 1_i64)?;
    db.insert("future", 1901, 2_i64)?;
    db.flush()?;
    assert_eq!(db.stats().retention_cutoff, Some(940));
    let mut pinned = db.query("sample").iter()?;
    store.set_current_time_override(1061);
    let check = |db: &Database| -> crate::Result<()> {
        // Admission uses the current clock even before the first read.
        assert!(matches!(
            db.insert("backfill", 1000, 3_i64),
            Err(TsinkError::OutOfRetention { timestamp: 1000 })
        ));
        assert_eq!(db.stats().retention_cutoff, Some(1001));
        assert!(db.query("sample").collect()?.is_empty());
        let old = SeriesSelection::new()
            .with_metric("sample")
            .with_range(1000..1001);
        assert!(db.series(&old)?.is_empty());
        assert_eq!(db.delete(&old)?.matched_series, 0);
        Ok(())
    };
    check(&db)?;
    assert_eq!(
        pinned.next().transpose()?,
        Some(DataPoint::new(1000, 1_i64))
    );
    db.close()?;
    let db = Database::from_storage(open(1061)?);
    check(&db)?;
    db.delete(&SeriesSelection::new().with_metric("future"))?;
    assert_eq!(db.query("sample").latest()?, None);
    db.close()
}

#[test]
fn retention_respects_clock_rollback_tombstones_and_gaps() -> crate::Result<()> {
    use crate::Database;
    // Keep all three timestamps in one partition. Exercise a mutable head,
    // a sealed chunk and a persisted chunk with future points.
    for (chunk_points, disk) in [(10, false), (3, false), (3, true)] {
        let temp = TempDir::new()?;
        let mut config = builder_at_time(1000)
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_retention(Duration::from_secs(60))
            .with_chunk_points(chunk_points);
        if disk {
            config = config.with_data_path(temp.path());
        }
        let store = super::super::bootstrap::open(config.clone(), false)?;
        let db = Database::from_storage(store.clone());
        db.insert("old", 1000, 1_i64)?;
        db.insert_batch(&[1000, 1901, 1905].map(|ts| Row::new("anchor", DataPoint::new(ts, ts))))?;
        let (store, db) = if disk {
            db.close()?;
            let reopened = super::super::bootstrap::open(config, false)?;
            (reopened.clone(), Database::from_storage(reopened))
        } else {
            (store, db)
        };
        store.set_current_time_override(1061);
        assert!(db.query("old").latest()?.is_none());
        assert_eq!(db.stats().retention_cutoff, Some(1001));
        store.set_current_time_override(1000);
        assert_eq!(db.stats().retention_cutoff, Some(940));
        assert!(db.query("old").latest()?.is_some());
        let anchor = SeriesSelection::new().with_metric("anchor");
        db.mask(&anchor.clone().with_range(1901..1902))?;
        assert!(matches!(
            db.insert("anchor", 1901, 42_i64),
            Err(TsinkError::RangeMasked { timestamp: 1901 })
        ));
        store.set_current_time_override(1004);
        assert_eq!(db.stats().retention_cutoff, Some(944));
        store.set_current_time_override(1005);
        assert_eq!(
            db.delete(
                &SeriesSelection::new()
                    .with_metric("old")
                    .with_range(900..950)
            )?
            .matched_series,
            0
        );
        assert_eq!(db.stats().retention_cutoff, Some(945));
        db.delete(&anchor.with_range(1905..1906))?;
        assert_eq!(db.stats().retention_cutoff, Some(945));
        assert!(db.query("old").latest()?.is_some());
        db.close()?;
    }
    Ok(())
}

#[test]
fn future_samples_never_move_the_retention_cutoff() -> crate::Result<()> {
    use crate::Database;

    for (reverse, batch) in [(false, false), (true, false), (false, true)] {
        for (mask, all) in [(false, false), (true, false), (false, true)] {
            let dir = TempDir::new()?;
            let config = builder_at_time(1000)
                .with_timestamp_precision(TimestampPrecision::Seconds)
                .with_retention(Duration::from_secs(60))
                .with_memory_budget(4 << 20)
                .with_data_path(dir.path());
            let storage = super::super::bootstrap::open(config.clone(), false)?;
            let db = Database::from_storage(Arc::clone(&storage));
            let mut rows = [
                Row::new("A", DataPoint::new(1000, 1)),
                Row::new("B", DataPoint::new(1120, 2)),
            ];
            if reverse {
                rows.reverse();
            }
            if batch {
                db.insert_batch(&rows)?;
            } else {
                for row in rows {
                    db.insert(
                        row.metric(),
                        row.data_point().timestamp,
                        row.data_point().value.clone(),
                    )?;
                }
            }
            let check = |db: &Database| -> crate::Result<()> {
                assert_eq!(db.stats().retention_cutoff, Some(940));
                assert_eq!(db.query("A").latest()?, Some(DataPoint::new(1000, 1)));
                assert_eq!(db.query("B").latest()?, Some(DataPoint::new(1120, 2)));
                assert!(matches!(
                    db.insert("A", 939, 3),
                    Err(TsinkError::OutOfRetention { timestamp: 939 })
                ));
                Ok(())
            };
            check(&db)?;
            // Recover the batch directly from the WAL before editing it.
            storage.stop_workers_and_release()?;
            drop(db);
            drop(storage);
            let storage = super::super::bootstrap::open(config, false)?;
            let db = Database::from_storage(Arc::clone(&storage));
            check(&db)?;
            let future = SeriesSelection::new().with_metric("B");
            if all {
                assert_eq!(db.delete(&SeriesSelection::new())?.matched_series, 2);
                assert!(db.series(&SeriesSelection::new())?.is_empty());
                assert_eq!(db.query("A").latest()?, None);
            } else {
                let result = if mask {
                    db.mask(&future)?
                } else {
                    db.delete(&future)?
                };
                assert_eq!(result.matched_series, 1);
                assert_eq!(db.stats().retention_cutoff, Some(940));
                assert_eq!(db.query("A").latest()?, Some(DataPoint::new(1000, 1)));
                storage.set_current_time_override(1060);
                assert_eq!(db.query("A").latest()?, Some(DataPoint::new(1000, 1)));
                storage.set_current_time_override(1061);
                assert_eq!(db.query("A").latest()?, None);
            }
            assert_eq!(db.query("B").latest()?, None);
            assert_engine_memory_usage_reconciled(&storage);
            db.close()?;
        }
    }
    Ok(())
}
