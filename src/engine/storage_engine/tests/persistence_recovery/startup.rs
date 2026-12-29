use super::*;

#[test]
fn startup_rejects_manifest_corruption_without_modifying_either_segment() {
    let temp_dir = TempDir::new().unwrap();
    super::super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let labels = vec![Label::new("host", "startup")];
    let healthy_metric = "startup_manifest_healthy";
    write_runtime_refresh_segment(temp_dir.path(), healthy_metric, 1, 1, &[(1, 1.0), (2, 2.0)]);
    let segment_root = write_runtime_refresh_segment(
        temp_dir.path(),
        "startup_manifest_corrupt",
        2,
        2,
        &[(3, 3.0)],
    );
    flip_first_byte(&segment_root.join("manifest.bin"));
    let damaged = segment_root.join("manifest.bin");
    let bytes = std::fs::read(&damaged).unwrap();
    for _ in 0..2 {
        let err = Config::default()
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .open(temp_dir.path())
            .err()
            .expect("corrupt segment accepted");
        assert!(matches!(err, TsinkError::DataCorruption(_)), "{err}");
        assert!(err.to_string().contains("manifest crc32 mismatch"), "{err}");
        assert!(
            err.to_string()
                .contains(&segment_root.canonicalize().unwrap().display().to_string()),
            "{err}"
        );
        assert_eq!(std::fs::read(&damaged).unwrap(), bytes);
    }
    // Repair the single damaged byte and verify both series in the original directory.
    flip_first_byte(&segment_root.join("manifest.bin"));

    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(2)
        .build()
        .unwrap();
    assert_eq!(
        storage.select(healthy_metric, &labels, 0, 10).unwrap(),
        vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)]
    );
    assert_eq!(
        storage
            .select("startup_manifest_corrupt", &labels, 0, 10)
            .unwrap(),
        vec![DataPoint::new(3, 3.0)]
    );
    storage.close().unwrap();
}

#[test]
fn startup_rejects_chunk_index_corruption_without_modifying_either_segment() {
    let temp_dir = TempDir::new().unwrap();
    super::super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let labels = vec![Label::new("host", "startup")];
    let healthy_metric = "startup_index_healthy";
    write_runtime_refresh_segment(temp_dir.path(), healthy_metric, 1, 1, &[(1, 1.0), (2, 2.0)]);
    let segment_root =
        write_runtime_refresh_segment(temp_dir.path(), "startup_index_corrupt", 2, 2, &[(3, 3.0)]);
    flip_first_byte(&segment_root.join("chunk_index.bin"));
    let damaged = segment_root.join("chunk_index.bin");
    let bytes = std::fs::read(&damaged).unwrap();
    for _ in 0..2 {
        let err = Config::default()
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .open(temp_dir.path())
            .err()
            .expect("corrupt segment accepted");
        assert!(matches!(err, TsinkError::DataCorruption(_)), "{err}");
        assert!(
            err.to_string()
                .contains("manifest file hash mismatch for kind 2"),
            "{err}"
        );
        assert!(
            err.to_string()
                .contains(&segment_root.canonicalize().unwrap().display().to_string()),
            "{err}"
        );
        assert_eq!(std::fs::read(&damaged).unwrap(), bytes);
    }
    // Repair the single damaged byte and verify both series in the original directory.
    flip_first_byte(&segment_root.join("chunk_index.bin"));

    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(2)
        .build()
        .unwrap();
    assert_eq!(
        storage.select(healthy_metric, &labels, 0, 10).unwrap(),
        vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)]
    );
    assert_eq!(
        storage
            .select("startup_index_corrupt", &labels, 0, 10)
            .unwrap(),
        vec![DataPoint::new(3, 3.0)]
    );
    storage.close().unwrap();
}

#[test]
fn startup_rejects_chunk_payload_corruption_without_modifying_either_segment() {
    let temp_dir = TempDir::new().unwrap();
    super::super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let labels = vec![Label::new("host", "startup")];
    let healthy_metric = "startup_chunk_healthy";
    write_runtime_refresh_segment(temp_dir.path(), healthy_metric, 1, 1, &[(1, 1.0), (2, 2.0)]);
    let segment_root =
        write_runtime_refresh_segment(temp_dir.path(), "startup_chunk_corrupt", 2, 2, &[(3, 3.0)]);
    flip_last_byte(&segment_root.join("chunks.bin"));
    let damaged = segment_root.join("chunks.bin");
    let bytes = std::fs::read(&damaged).unwrap();
    for _ in 0..2 {
        let err = Config::default()
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .open(temp_dir.path())
            .err()
            .expect("corrupt segment accepted");
        assert!(matches!(err, TsinkError::DataCorruption(_)), "{err}");
        assert!(
            err.to_string()
                .contains("manifest file hash mismatch for kind 1"),
            "{err}"
        );
        assert!(
            err.to_string()
                .contains(&segment_root.canonicalize().unwrap().display().to_string()),
            "{err}"
        );
        assert_eq!(std::fs::read(&damaged).unwrap(), bytes);
    }
    // Repair the single damaged byte and verify both series in the original directory.
    flip_last_byte(&segment_root.join("chunks.bin"));

    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(2)
        .build()
        .unwrap();
    assert_eq!(
        storage.select(healthy_metric, &labels, 0, 10).unwrap(),
        vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)]
    );
    assert_eq!(
        storage
            .select("startup_chunk_corrupt", &labels, 0, 10)
            .unwrap(),
        vec![DataPoint::new(3, 3.0)]
    );
    storage.close().unwrap();
}

#[test]
fn startup_loads_persisted_metadata_without_decoding_chunk_payloads() {
    let temp_dir = TempDir::new().unwrap();
    super::super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let metric = "startup_lazy_metadata";
    let labels = vec![Label::new("host", "startup")];
    let segment_root = write_startup_persisted_segment(temp_dir.path(), metric);
    replace_first_chunk_payload_with_invalid_encoded_payload(&segment_root);

    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(2)
        .build()
        .unwrap();

    storage
        .select_series(&SeriesSelection::new().with_metric(metric))
        .unwrap();

    let err = storage.select(metric, &labels, 0, 10).unwrap_err();
    assert!(matches!(err, TsinkError::DataCorruption(_)), "{err}");
    let err = storage
        .insert_rows(&[Row::with_labels(metric, labels, DataPoint::new(3, 3i64))])
        .unwrap_err();
    match err {
        TsinkError::ValueTypeMismatch { .. } => {}
        other => panic!("expected recovered value family to reject i64 writes, got {other:?}"),
    }

    storage.close().unwrap();
}

#[test]
fn startup_lists_recovered_series_from_the_registry() {
    let temp_dir = TempDir::new().unwrap();
    let numeric_lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let wal_path = temp_dir.path().join(WAL_DIR_NAME);
    let metric = "startup_wal_metric_listing";
    let labels = vec![Label::new("host", "startup")];

    {
        let wal = FramedWal::open(&wal_path, WalSyncMode::PerAppend).unwrap();
        let storage = ChunkStorage::new_with_data_path_and_options(
            2,
            Some(wal),
            Some(numeric_lane_path.clone()),
            None,
            1,
            ChunkStorageOptions {
                retention_enforced: false,
                background_threads_enabled: false,
                ..ChunkStorageOptions::default()
            },
        )
        .unwrap();
        storage
            .insert_rows(&[
                Row::with_labels(metric, labels.clone(), DataPoint::new(1, 1.0)),
                Row::with_labels(metric, labels.clone(), DataPoint::new(2, 2.0)),
            ])
            .unwrap();
    }

    let wal = FramedWal::open(&wal_path, WalSyncMode::PerAppend).unwrap();
    let reopened = ChunkStorage::new_with_data_path_and_options(
        2,
        Some(wal),
        Some(numeric_lane_path.clone()),
        None,
        1,
        ChunkStorageOptions {
            retention_enforced: false,
            background_threads_enabled: false,
            ..ChunkStorageOptions::default()
        },
    )
    .unwrap();
    reopened
        .apply_loaded_segment_indexes(load_segment_indexes(&numeric_lane_path).unwrap(), false)
        .unwrap();
    reopened
        .replay_from_wal(WalHighWatermark::default())
        .unwrap();

    let metrics = reopened.list_metrics().unwrap();
    assert!(metrics
        .iter()
        .any(|series| series.name == metric && series.labels() == labels));
    reopened.close().unwrap();
}

#[test]
fn startup_self_heals_corrupt_registry_checkpoint_after_segment_rebuild() {
    let temp_dir = TempDir::new().unwrap();
    let checkpoint_path = temp_dir.path().join(SERIES_INDEX_FILE_NAME);
    let delta_dir = SeriesRegistry::incremental_dir(&checkpoint_path);
    let metric = "startup_registry_self_heal";
    let labels = vec![Label::new("host", "startup")];
    let expected_points = vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)];
    let now = 100i64;

    {
        let storage = open_recovery_storage(temp_dir.path(), now, 2);
        storage
            .insert_rows(&[
                Row::with_labels(metric, labels.clone(), expected_points[0].clone()),
                Row::with_labels(metric, labels.clone(), expected_points[1].clone()),
            ])
            .unwrap();
        storage.close().unwrap();
    }

    flip_first_byte(&checkpoint_path);
    let corrupt_checkpoint_bytes = std::fs::read(&checkpoint_path).unwrap();
    assert!(
        SeriesRegistry::load_persisted_state(&checkpoint_path).is_err(),
        "corrupted checkpoint should fail persisted registry loading before restart",
    );

    let rebuilt = open_recovery_storage(temp_dir.path(), now, 2);

    assert_eq!(
        rebuilt.select(metric, &labels, 0, 10).unwrap(),
        expected_points
    );
    let healed_checkpoint_bytes = std::fs::read(&checkpoint_path).unwrap();
    assert_ne!(healed_checkpoint_bytes, corrupt_checkpoint_bytes);
    assert!(!delta_dir.exists());
    let loaded_registry = SeriesRegistry::load_persisted_state(&checkpoint_path)
        .unwrap()
        .expect("healed checkpoint should reload without segment rebuild");
    assert_eq!(loaded_registry.delta_series_count, 0);
    assert!(loaded_registry
        .registry
        .resolve_existing(metric, &labels)
        .is_some());
    rebuilt.close().unwrap();

    let checkpoint_before_second_restart = std::fs::read(&checkpoint_path).unwrap();
    let reopened = open_recovery_storage(temp_dir.path(), now, 2);

    assert_eq!(
        reopened.select(metric, &labels, 0, 10).unwrap(),
        expected_points
    );
    assert_eq!(
        std::fs::read(&checkpoint_path).unwrap(),
        checkpoint_before_second_restart
    );
    assert!(!delta_dir.exists());
    reopened.close().unwrap();
}

#[test]
fn startup_repairs_missing_segment_indexes_from_verified_registry_catalog() {
    let temp_dir = TempDir::new().unwrap();
    let checkpoint_path = temp_dir.path().join(SERIES_INDEX_FILE_NAME);
    let catalog_path = super::super::super::registry_catalog::catalog_path(&checkpoint_path);
    let metric = "startup_registry_catalog_fast_path";
    let labels = vec![Label::new("host", "startup")];
    let expected_points = vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)];

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_chunk_points(2)
            .build()
            .unwrap();
        storage
            .insert_rows(&[
                Row::with_labels(metric, labels.clone(), expected_points[0].clone()),
                Row::with_labels(metric, labels.clone(), expected_points[1].clone()),
            ])
            .unwrap();
        storage.close().unwrap();
    }

    let segment_root = load_segments_for_level(temp_dir.path().join(NUMERIC_LANE_ROOT), 0)
        .unwrap()
        .into_iter()
        .next()
        .expect("expected a persisted segment")
        .root;
    assert!(checkpoint_path.exists());
    assert!(catalog_path.exists());

    let original_series = std::fs::read(segment_root.join("series.bin")).unwrap();
    let original_postings = std::fs::read(segment_root.join("postings.bin")).unwrap();
    std::fs::remove_file(segment_root.join("series.bin")).unwrap();
    std::fs::remove_file(segment_root.join("postings.bin")).unwrap();

    let reopened = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(2)
        .build()
        .unwrap();

    assert_eq!(
        reopened.select(metric, &labels, 0, 10).unwrap(),
        expected_points
    );
    assert_eq!(
        reopened
            .select_series(&SeriesSelection::new().with_metric(metric))
            .unwrap()
            .len(),
        1
    );
    let selected = reopened
        .select_series(&SeriesSelection::new().with_metric(metric).with_range(0..10))
        .unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].name, metric);
    assert_eq!(selected[0].labels(), labels);
    assert_eq!(
        std::fs::read(segment_root.join("series.bin")).unwrap(),
        original_series
    );
    assert_eq!(
        std::fs::read(segment_root.join("postings.bin")).unwrap(),
        original_postings
    );
    reopened.close().unwrap();
}

#[test]
fn startup_self_heals_conflicting_registry_snapshot_even_when_catalog_matches_segments() {
    let temp_dir = TempDir::new().unwrap();
    let checkpoint_path = temp_dir.path().join(SERIES_INDEX_FILE_NAME);
    let catalog_path = super::super::super::registry_catalog::catalog_path(&checkpoint_path);
    let delta_dir = SeriesRegistry::incremental_dir(&checkpoint_path);
    let metric = "startup_registry_catalog_conflict";
    let labels = vec![Label::new("host", "startup")];
    let expected_points = vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)];
    let now = 100i64;

    let series_id = {
        let storage = open_recovery_storage(temp_dir.path(), now, 2);
        storage
            .insert_rows(&[
                Row::with_labels(metric, labels.clone(), expected_points[0].clone()),
                Row::with_labels(metric, labels.clone(), expected_points[1].clone()),
            ])
            .unwrap();
        storage.close().unwrap();
        SeriesRegistry::load_persisted_state(&checkpoint_path)
            .unwrap()
            .expect("initial checkpoint should exist")
            .registry
            .resolve_existing(metric, &labels)
            .unwrap()
            .series_id
    };

    assert!(checkpoint_path.exists());
    assert!(catalog_path.exists());

    let conflicting_registry = SeriesRegistry::new();
    conflicting_registry
        .register_series_with_id(
            series_id,
            "startup_registry_catalog_conflict_wrong",
            &[Label::new("host", "wrong")],
        )
        .unwrap();
    conflicting_registry
        .persist_to_path(&checkpoint_path)
        .unwrap();
    let conflicting_checkpoint_bytes = std::fs::read(&checkpoint_path).unwrap();

    let rebuilt = open_recovery_storage(temp_dir.path(), now, 2);

    assert_eq!(
        rebuilt.select(metric, &labels, 0, 10).unwrap(),
        expected_points
    );
    assert_ne!(
        std::fs::read(&checkpoint_path).unwrap(),
        conflicting_checkpoint_bytes
    );
    assert!(!delta_dir.exists());
    let loaded_registry = SeriesRegistry::load_persisted_state(&checkpoint_path)
        .unwrap()
        .expect("healed checkpoint should reload after startup rebuild");
    assert!(loaded_registry
        .registry
        .resolve_existing(metric, &labels)
        .is_some());
    assert!(loaded_registry
        .registry
        .resolve_existing(
            "startup_registry_catalog_conflict_wrong",
            &[Label::new("host", "wrong")]
        )
        .is_none());
    rebuilt.close().unwrap();
}

#[test]
fn startup_recovers_visible_series_when_checkpoint_and_catalog_lag_segments() {
    let temp_dir = TempDir::new().unwrap();
    let checkpoint_path = temp_dir.path().join(SERIES_INDEX_FILE_NAME);
    let catalog_path = super::super::super::registry_catalog::catalog_path(&checkpoint_path);
    let base_metric = "startup_registry_lag_base";
    let base_labels = vec![Label::new("host", "base")];
    let lagged_metric = "startup_registry_lag_new";
    let lagged_labels = vec![Label::new("host", "lagged")];
    let now = 100i64;

    {
        let storage = open_recovery_storage(temp_dir.path(), now, 2);
        storage
            .insert_rows(&[
                Row::with_labels(base_metric, base_labels.clone(), DataPoint::new(1, 1.0)),
                Row::with_labels(base_metric, base_labels.clone(), DataPoint::new(2, 2.0)),
            ])
            .unwrap();
        storage.close().unwrap();
    }

    let stale_checkpoint_bytes = std::fs::read(&checkpoint_path).unwrap();
    let stale_catalog_bytes = std::fs::read(&catalog_path).unwrap();

    {
        let storage = open_recovery_storage(temp_dir.path(), now, 2);
        storage
            .insert_rows(&[
                Row::with_labels(lagged_metric, lagged_labels.clone(), DataPoint::new(3, 3.0)),
                Row::with_labels(lagged_metric, lagged_labels.clone(), DataPoint::new(4, 4.0)),
            ])
            .unwrap();
        storage.close().unwrap();
    }

    assert_ne!(
        std::fs::read(&checkpoint_path).unwrap(),
        stale_checkpoint_bytes
    );
    assert_ne!(std::fs::read(&catalog_path).unwrap(), stale_catalog_bytes);

    std::fs::write(&checkpoint_path, &stale_checkpoint_bytes).unwrap();
    std::fs::write(&catalog_path, &stale_catalog_bytes).unwrap();

    let reopened = open_recovery_storage(temp_dir.path(), now, 2);

    assert_eq!(
        reopened.select(base_metric, &base_labels, 0, 10).unwrap(),
        vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)],
    );
    assert_eq!(
        reopened.select(lagged_metric, &lagged_labels, 0, 10).unwrap(),
        vec![DataPoint::new(3, 3.0), DataPoint::new(4, 4.0)],
        "startup should recover series that were visible in segments even when both registry files lag behind",
    );

    assert_ne!(
        std::fs::read(&checkpoint_path).unwrap(),
        stale_checkpoint_bytes
    );
    assert_ne!(std::fs::read(&catalog_path).unwrap(), stale_catalog_bytes);
    let healed_registry = SeriesRegistry::load_persisted_state(&checkpoint_path)
        .unwrap()
        .expect("healed registry checkpoint should reload after startup recovery");
    assert!(healed_registry
        .registry
        .resolve_existing(base_metric, &base_labels)
        .is_some());
    assert!(healed_registry
        .registry
        .resolve_existing(lagged_metric, &lagged_labels)
        .is_some());

    reopened.close().unwrap();
}

#[test]
fn applying_loaded_segment_indexes_reconciles_stale_registry_series_out_of_materialized_state() {
    let temp_dir = TempDir::new().unwrap();
    let metric = "startup_registry_reconcile_metric";
    let labels = vec![Label::new("host", "persisted")];
    let ghost_metric = "startup_registry_reconcile_ghost";
    let ghost_labels = vec![Label::new("host", "ghost")];
    let expected_points = vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)];
    let checkpoint_path = temp_dir.path().join(SERIES_INDEX_FILE_NAME);

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_chunk_points(2)
            .build()
            .unwrap();
        storage
            .insert_rows(&[
                Row::with_labels(metric, labels.clone(), expected_points[0].clone()),
                Row::with_labels(metric, labels.clone(), expected_points[1].clone()),
            ])
            .unwrap();
        storage.close().unwrap();
    }

    let loaded_registry = SeriesRegistry::load_persisted_state(&checkpoint_path)
        .unwrap()
        .expect("expected persisted registry snapshot");
    loaded_registry
        .registry
        .resolve_or_insert(ghost_metric, &ghost_labels)
        .unwrap();
    loaded_registry
        .registry
        .persist_to_path(&checkpoint_path)
        .unwrap();

    let reopened = open_raw_numeric_storage_with_registry_snapshot_from_data_path(temp_dir.path());

    assert_eq!(
        reopened.select(metric, &labels, 0, 10).unwrap(),
        expected_points
    );
    assert!(reopened
        .select_series(&SeriesSelection::new().with_metric(ghost_metric))
        .unwrap()
        .is_empty());

    let registry = reopened.catalog.registry.read();
    let actual_series_id = registry
        .resolve_existing(metric, &labels)
        .unwrap()
        .series_id;
    assert!(registry
        .resolve_existing(ghost_metric, &ghost_labels)
        .is_none());
    drop(registry);

    assert_eq!(
        reopened.materialized_series_snapshot(),
        vec![actual_series_id]
    );
    reopened.close().unwrap();
}
