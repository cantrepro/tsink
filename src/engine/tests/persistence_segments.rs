use super::*;

#[test]
fn disabling_wal_requires_recovery_and_preserves_previously_logged_samples() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let stale_labels = vec![Label::new("host", "stale")];
    let fresh_labels = vec![Label::new("host", "fresh")];

    let stale_series_id = 1;
    let wal = FramedWal::open(temp_dir.path().join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: stale_series_id,
        metric: "metric".to_string(),
        labels: stale_labels.clone(),
    })
    .unwrap();
    let stale_batch = SamplesBatchFrame::from_points(
        stale_series_id,
        ValueLane::Numeric,
        &[
            ChunkPoint {
                ts: 1,
                value: Value::F64(1.0),
            },
            ChunkPoint {
                ts: 2,
                value: Value::F64(2.0),
            },
        ],
    )
    .unwrap();
    wal.append_samples(&[stale_batch]).unwrap();
    drop(wal);
    let unavailable = Config::new()
        .with_durability(crate::Durability::NoWal)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .open(temp_dir.path());
    assert!(matches!(
        unavailable,
        Err(TsinkError::InvalidConfiguration(_))
    ));
    let recovered = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .open(temp_dir.path())
        .unwrap();
    let pending = vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)];
    assert_eq!(
        recovered
            .query("metric")
            .labels(&stale_labels)
            .collect()
            .unwrap(),
        pending
    );
    recovered.close().unwrap();

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_durability(crate::Durability::NoWal)
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_chunk_points(2)
            .build()
            .unwrap();

        storage
            .insert_rows(&[Row::with_labels(
                "metric",
                fresh_labels.clone(),
                DataPoint::new(10, 10.0),
            )])
            .unwrap();
        storage.close().unwrap();
    }

    let reopened = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(2)
        .build()
        .unwrap();

    let fresh = reopened.select("metric", &fresh_labels, 0, 20).unwrap();
    assert_eq!(fresh, vec![DataPoint::new(10, 10.0)]);
    let stale = reopened.select("metric", &stale_labels, 0, 20).unwrap();
    assert_eq!(stale, pending);

    reopened.close().unwrap();
}

#[test]
fn reopens_from_segment_files_without_wal() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_durability(crate::Durability::NoWal)
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_chunk_points(2)
            .build()
            .unwrap();

        storage
            .insert_rows(&[
                Row::with_labels("seg", labels.clone(), DataPoint::new(1, 1.0)),
                Row::with_labels("seg", labels.clone(), DataPoint::new(2, 2.0)),
                Row::with_labels("seg", labels.clone(), DataPoint::new(3, 3.0)),
            ])
            .unwrap();
        storage.close().unwrap();
    }

    let reopened = Config::new()
        .with_data_path(temp_dir.path())
        .with_durability(crate::Durability::NoWal)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(2)
        .build()
        .unwrap();

    let points = reopened.select("seg", &labels, 0, 10).unwrap();
    assert_eq!(points.len(), 3);
    assert_eq!(points[0], DataPoint::new(1, 1.0));
    assert_eq!(points[2], DataPoint::new(3, 3.0));

    let segments_root = temp_dir
        .path()
        .join(NUMERIC_LANE_ROOT)
        .join("segments")
        .join("L0");
    assert!(
        segments_root.exists(),
        "numeric lane segments should exist at {:?}",
        segments_root
    );
    let mut found_segment = false;
    for entry in std::fs::read_dir(segments_root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found_segment = true;
            assert!(path.join("manifest.bin").exists());
            assert!(path.join("chunks.bin").exists());
            assert!(path.join("chunk_index.bin").exists());
            assert!(path.join("series.bin").exists());
            assert!(path.join("postings.bin").exists());
        }
    }
    assert!(found_segment);

    reopened.close().unwrap();
}

#[test]
fn reopen_rejects_registry_snapshot_that_conflicts_with_segment_series_metadata() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let checkpoint_path = temp_dir.path().join(SERIES_INDEX_FILE_NAME);
    let labels = vec![Label::new("host", "a")];
    let series_id = {
        let storage = ChunkStorage::new_with_data_path_and_options(
            2,
            None,
            Some(temp_dir.path().join(NUMERIC_LANE_ROOT)),
            None,
            1,
            ChunkStorageOptions {
                timestamp_precision: TimestampPrecision::Seconds,
                retention_enforced: false,
                background_threads_enabled: false,
                ..ChunkStorageOptions::default()
            },
        )
        .unwrap();

        storage
            .insert_rows(&[
                Row::with_labels("seg", labels.clone(), DataPoint::new(1, 1.0)),
                Row::with_labels("seg", labels.clone(), DataPoint::new(2, 2.0)),
            ])
            .unwrap();

        let series_id = storage
            .catalog
            .registry
            .read()
            .resolve_existing("seg", &labels)
            .unwrap()
            .series_id;
        storage.close().unwrap();
        series_id
    };

    let conflicting_registry = SeriesRegistry::new();
    conflicting_registry
        .register_series_with_id(series_id, "wrong_metric", &[Label::new("host", "wrong")])
        .unwrap();
    conflicting_registry
        .persist_to_path(&checkpoint_path)
        .unwrap();
    let conflicting_checkpoint_bytes = std::fs::read(&checkpoint_path).unwrap();

    let reopened = Config::new()
        .with_data_path(temp_dir.path())
        .with_durability(crate::Durability::NoWal)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(2)
        .build()
        .unwrap();
    assert_eq!(
        reopened.select("seg", &labels, 0, 10).unwrap(),
        vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)]
    );
    assert_ne!(
        std::fs::read(&checkpoint_path).unwrap(),
        conflicting_checkpoint_bytes
    );
    let loaded_registry = SeriesRegistry::load_persisted_state(&checkpoint_path)
        .unwrap()
        .expect("healed checkpoint should reload after reopen");
    assert!(loaded_registry
        .registry
        .resolve_existing("seg", &labels)
        .is_some());
    assert!(loaded_registry
        .registry
        .resolve_existing("wrong_metric", &[Label::new("host", "wrong")])
        .is_none());
    reopened.close().unwrap();
}

#[test]
fn isolates_numeric_and_blob_segments_and_merges_in_queries() {
    let temp_dir = TempDir::new().unwrap();
    let numeric_labels = vec![Label::new("kind", "numeric")];
    let blob_labels = vec![Label::new("kind", "blob")];

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_durability(crate::Durability::NoWal)
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_chunk_points(2)
            .build()
            .unwrap();

        storage
            .insert_rows(&[
                Row::with_labels("mix", numeric_labels.clone(), DataPoint::new(1, 1.0)),
                Row::with_labels("mix", numeric_labels.clone(), DataPoint::new(2, 2.0)),
                Row::with_labels("mix", blob_labels.clone(), DataPoint::new(1, "a")),
                Row::with_labels("mix", blob_labels.clone(), DataPoint::new(2, "b")),
            ])
            .unwrap();
        storage.close().unwrap();
    }

    let reopened = Config::new()
        .with_data_path(temp_dir.path())
        .with_durability(crate::Durability::NoWal)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(2)
        .build()
        .unwrap();

    let numeric = reopened.select("mix", &numeric_labels, 0, 10).unwrap();
    let blob = reopened.select("mix", &blob_labels, 0, 10).unwrap();
    assert_eq!(numeric.len(), 2);
    assert_eq!(blob.len(), 2);
    assert_eq!(blob[0], DataPoint::new(1, "a"));
    assert_eq!(blob[1], DataPoint::new(2, "b"));

    let all = reopened.select_all("mix", 0, 10).unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].points.len(), 2);
    assert_eq!(all[1].points.len(), 2);

    let numeric_root = temp_dir
        .path()
        .join(NUMERIC_LANE_ROOT)
        .join("segments")
        .join("L0");
    let blob_root = temp_dir
        .path()
        .join(BLOB_LANE_ROOT)
        .join("segments")
        .join("L0");
    assert!(numeric_root.exists());
    assert!(blob_root.exists());

    reopened.close().unwrap();
}

#[test]
fn replay_highwater_is_conservative_when_one_configured_lane_has_no_segments() {
    let temp_dir = TempDir::new().unwrap();
    let numeric_lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let blob_lane_path = temp_dir.path().join(BLOB_LANE_ROOT);
    let labels = vec![Label::new("kind", "numeric")];
    let registry = SeriesRegistry::new();
    let series_id = registry
        .resolve_or_insert("watermark_gap", &labels)
        .unwrap()
        .series_id;

    let mut numeric_chunks = HashMap::new();
    numeric_chunks.insert(
        series_id,
        vec![make_persisted_numeric_chunk(series_id, &[(1, 1.0)])],
    );
    SegmentWriter::new(&numeric_lane_path, 0, 1)
        .unwrap()
        .write_segment_with_wal_highwater(
            &registry,
            &numeric_chunks,
            WalHighWatermark {
                segment: 3,
                frame: 7,
            },
        )
        .unwrap();

    let loaded_numeric = load_segment_indexes(&numeric_lane_path).unwrap();
    let loaded_blob = load_segment_indexes(&blob_lane_path).unwrap();
    let merged = merge_loaded_segment_indexes(loaded_numeric, loaded_blob, true, true).unwrap();
    assert_eq!(merged.wal_replay_highwater, WalHighWatermark::default());
    assert_eq!(
        merged.wal_append_floor,
        WalHighWatermark {
            segment: 3,
            frame: 7
        }
    );
}

#[test]
fn persist_segment_rolls_back_published_lane_when_other_lane_fails() {
    let temp_dir = TempDir::new().unwrap();
    let numeric_lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let blob_lane_path = temp_dir.path().join(BLOB_LANE_ROOT);
    std::fs::write(&blob_lane_path, b"not-a-directory").unwrap();

    let storage = ChunkStorage::new_with_data_path_and_options(
        2,
        None,
        Some(numeric_lane_path.clone()),
        Some(blob_lane_path),
        1,
        ChunkStorageOptions::default(),
    )
    .unwrap();
    let numeric_labels = vec![Label::new("kind", "numeric")];
    let blob_labels = vec![Label::new("kind", "blob")];
    storage
        .insert_rows(&[
            Row::with_labels(
                "lane_atomicity",
                numeric_labels.clone(),
                DataPoint::new(1, 1.0),
            ),
            Row::with_labels(
                "lane_atomicity",
                blob_labels.clone(),
                DataPoint::new(1, "a"),
            ),
        ])
        .unwrap();
    storage.flush_all_active().unwrap();

    assert!(storage.persist_segment().is_err());
    assert!(load_segments_for_level(&numeric_lane_path, 0)
        .unwrap()
        .is_empty());
}

#[test]
fn persist_segment_stamps_wal_highwater_when_wal_is_enabled() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];
    let lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let wal_path = temp_dir.path().join(WAL_DIR_NAME);

    let wal = FramedWal::open(&wal_path, WalSyncMode::PerAppend).unwrap();
    let storage = ChunkStorage::new_with_data_path_and_options(
        8,
        Some(wal),
        Some(lane_path.clone()),
        None,
        1,
        ChunkStorageOptions {
            retention_enforced: false,
            ..ChunkStorageOptions::default()
        },
    )
    .unwrap();

    storage
        .insert_rows(&[Row::with_labels(
            "wal_highwater_persist",
            labels,
            DataPoint::new(1, 1.0),
        )])
        .unwrap();
    storage.flush_all_active().unwrap();
    storage.persist_segment().unwrap();

    let segments = load_segments_for_level(&lane_path, 0).unwrap();
    assert!(!segments.is_empty());
    assert!(
        segments
            .iter()
            .any(|segment| segment.manifest.wal_highwater > WalHighWatermark::default()),
        "persisted segment must include WAL replay highwater when WAL is enabled"
    );

    storage.close().unwrap();
}

#[test]
fn close_reconciles_compacted_segments_before_checkpointing_registry() {
    let temp_dir = TempDir::new().unwrap();
    let lane_path = temp_dir.path().join("lane_numeric");
    let checkpoint_path = temp_dir.path().join(SERIES_INDEX_FILE_NAME);
    let labels = vec![Label::new("host", "bench")];
    let storage = ChunkStorage::new_with_data_path_and_options(
        1,
        None,
        Some(lane_path),
        None,
        1,
        ChunkStorageOptions {
            retention_enforced: false,
            background_threads_enabled: false,
            ..ChunkStorageOptions::default()
        },
    )
    .unwrap();

    for offset in 0..64 {
        storage
            .insert_rows(&[Row::with_labels(
                "close_compaction_checkpoint_metric",
                labels.clone(),
                DataPoint::new(1_000_000_000 + offset, offset as f64),
            )])
            .unwrap();
        storage.flush().unwrap();
    }

    storage
        .insert_rows(&[Row::with_labels(
            "close_compaction_checkpoint_metric",
            labels.clone(),
            DataPoint::new(1_000_000_064, 64.0),
        )])
        .unwrap();
    storage.flush().unwrap();
    storage.close().unwrap();

    let loaded_registry = SeriesRegistry::load_persisted_state(&checkpoint_path)
        .unwrap()
        .expect("close should checkpoint the reconciled registry");
    assert!(loaded_registry
        .registry
        .resolve_existing("close_compaction_checkpoint_metric", &labels)
        .is_some());
}

#[test]
fn background_flush_seals_rotated_partition_before_reaching_chunk_cap() {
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
            partition_window: 1,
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
            background_threads_enabled: true,
            background_fail_fast: false,
            #[cfg(test)]
            current_time_override: None,
        },
    )
    .unwrap();

    let labels = vec![Label::new("host", "a")];
    storage
        .insert_rows(&[
            Row::with_labels("partitioned", labels.clone(), DataPoint::new(1, 1.0)),
            Row::with_labels("partitioned", labels.clone(), DataPoint::new(2, 2.0)),
        ])
        .unwrap();
    storage.flush_background_eligible_active().unwrap();

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing("partitioned", &labels)
        .unwrap()
        .series_id;

    let sealed = storage.chunks.sealed_chunks[ChunkStorage::series_shard_idx(series_id)].read();
    let chunks = sealed.get(&series_id).unwrap().values().collect::<Vec<_>>();
    assert_eq!(
        chunks.len(),
        1,
        "background flush should seal the non-current partition head before chunk cap"
    );
    assert_eq!(chunks[0].header.min_ts, 1);
    assert_eq!(chunks[0].header.max_ts, 1);

    let active = storage.chunks.active_builders[ChunkStorage::series_shard_idx(series_id)].read();
    assert_eq!(active.get(&series_id).unwrap().point_count(), 1);
}

#[test]
fn partial_flush_keeps_wal_until_older_active_rows_in_other_lane_are_persisted() {
    let root = TempDir::new().unwrap();
    super::identify_fixture(root.path(), TimestampPrecision::Nanoseconds);
    let lane = root.path().join(NUMERIC_LANE_ROOT);
    let blobs = root.path().join(BLOB_LANE_ROOT);
    let wal = FramedWal::open(root.path().join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
    let storage = ChunkStorage::new_with_data_path_and_options(
        2,
        Some(wal),
        Some(lane.clone()),
        Some(blobs),
        1,
        ChunkStorageOptions {
            retention_enforced: false,
            background_threads_enabled: false,
            ..Default::default()
        },
    )
    .unwrap();
    storage
        .insert_rows(&[
            Row::new("s", DataPoint::new(0, "earliest".to_string())),
            Row::new("n", DataPoint::new(1, 2_i64)),
        ])
        .unwrap();
    storage
        .insert_rows(&[Row::new("n", DataPoint::new(2, 3_i64))])
        .unwrap();
    assert!(storage.persist_segment().unwrap());
    let wal = storage.persisted.wal.as_ref().unwrap();
    assert_eq!(wal.replay_committed_writes().unwrap().len(), 2);
    let segments = load_segments_for_level(&lane, 0).unwrap();
    assert_eq!(segments.len(), 1);
    assert_eq!(
        segments[0].manifest.wal_highwater,
        WalHighWatermark::default()
    );
    storage.flush().unwrap();
    assert_eq!(wal.total_size_bytes(), 0);
    storage.close().unwrap();
    let reopened = Config::default().open(root.path()).unwrap();
    assert_eq!(
        reopened.query("n").collect().unwrap(),
        [DataPoint::new(1, 2_i64), DataPoint::new(2, 3_i64)]
    );
    assert_eq!(
        reopened.query("s").collect().unwrap(),
        [DataPoint::new(0, "earliest".to_string())]
    );
    reopened.close().unwrap();
}

#[test]
fn split_outputs_preserve_series_and_advance_the_wal_only_on_the_final_part() -> crate::Result<()> {
    use crate::engine::segment::{list_segment_dirs, read_segment_manifest, with_series_limit};
    let dir = TempDir::new()?;
    let config = Config::new()
        .with_data_path(dir.path())
        .with_chunk_points(2);
    let storage = super::super::bootstrap::open(config.clone(), false)?;
    let metric = "shared";
    let labels = |id: u8| vec![Label::new("id", id.to_string())];
    let mut rows = Vec::new();
    for id in 0..8 {
        for ts in 1..=5 {
            rows.push(Row::with_labels(metric, labels(id), DataPoint::new(ts, ts)));
        }
    }
    storage.insert_rows(&rows)?;
    let checkpoint = storage
        .persisted
        .wal
        .as_ref()
        .unwrap()
        .current_durable_highwater();
    assert_ne!(checkpoint, WalHighWatermark::default());
    storage.set_persist_post_publish_hook(move |roots| {
        assert_eq!(roots.len(), 4);
        for (index, root) in roots.iter().enumerate() {
            let manifest = read_segment_manifest(root).unwrap();
            assert_eq!(manifest.series_count, 2);
            assert_eq!(
                manifest.wal_highwater,
                if index == 3 {
                    checkpoint
                } else {
                    WalHighWatermark::default()
                }
            );
        }
    });

    // Two expanded keys fit exactly, even when each has multiple chunks.
    with_series_limit(
        2 * (metric.len() + "id".len() + 1),
        || -> crate::Result<()> {
            storage.flush()?;
            storage.clear_persist_post_publish_hook();
            storage.close()
        },
    )?;

    let roots = list_segment_dirs(dir.path().join(NUMERIC_LANE_ROOT))?;
    assert_eq!(roots.len(), 4);
    for root in roots {
        let manifest = read_segment_manifest(root)?;
        assert!(manifest.level > 0, "compaction did not run");
        assert_eq!(manifest.series_count, 2);
    }
    let reopened = super::super::bootstrap::open(config, false)?;
    for id in 0..8 {
        let expected: Vec<_> = (1..=5).map(|ts| DataPoint::new(ts, ts)).collect();
        assert_eq!(reopened.select(metric, &labels(id), 0, 6)?, expected);
    }
    reopened.close()
}

#[test]
fn failed_split_flush_rolls_back_earlier_parts_and_can_be_retried() -> crate::Result<()> {
    use crate::engine::segment::{list_segment_dirs, with_series_limit};
    let dir = TempDir::new()?;
    let config = Config::new()
        .with_data_path(dir.path())
        .with_durability(crate::Durability::NoWal);
    let storage = super::super::bootstrap::open(config.clone(), false)?;
    let metrics = ["a", "b", "large"];
    for metric in metrics {
        storage.insert_rows(&[Row::new(metric, DataPoint::new(1, 42_i64))])?;
    }
    // The first two parts fit. The last key cannot be split any further.
    let failed = with_series_limit(1, || storage.flush());
    assert!(matches!(failed, Err(TsinkError::InvalidConfiguration(_))));
    assert!(list_segment_dirs(dir.path().join(NUMERIC_LANE_ROOT))?.is_empty());

    storage.flush()?;
    storage.close()?;
    let reopened = super::super::bootstrap::open(config, false)?;
    for metric in metrics {
        assert_eq!(
            reopened.select(metric, &[], 0, 2)?,
            [DataPoint::new(1, 42_i64)]
        );
    }
    reopened.close()
}

#[test]
fn flush_and_compaction_split_on_each_encoded_metadata_limit() -> crate::Result<()> {
    use crate::engine::binio::with_metadata_limit;
    use crate::engine::segment::{list_segment_dirs, read_segment_manifest};
    // Each case needs four parts. The labels fit the expanded key budget.
    // Only the indicated component of a four-series group (or an eight-chunk
    // history) is too large before compression.
    fn check(
        limit: usize,
        keys: usize,
        points: i64,
        labels: fn(usize) -> Vec<Label>,
    ) -> crate::Result<()> {
        let dir = TempDir::new()?;
        let config = Config::new()
            .with_data_path(dir.path())
            .with_chunk_points(2);
        let storage = super::super::bootstrap::open(config.clone(), false)?;
        for id in 0..keys {
            let rows = (1..=points)
                .map(|t| Row::with_labels("m", labels(id), DataPoint::new(t, t)))
                .collect::<Vec<_>>();
            storage.insert_rows(&rows)?;
        }
        let highwater = storage
            .persisted
            .wal
            .as_ref()
            .unwrap()
            .current_durable_highwater();
        storage.set_persist_post_publish_hook(move |roots| {
            assert_eq!(roots.len(), 4, "metadata limit {limit}");
            for (i, root) in roots.iter().enumerate() {
                let expected = if i == 3 {
                    highwater
                } else {
                    WalHighWatermark::default()
                };
                assert_eq!(read_segment_manifest(root).unwrap().wal_highwater, expected);
            }
        });
        with_metadata_limit(limit, || -> crate::Result<()> {
            storage.flush()?;
            storage.clear_persist_post_publish_hook();
            storage.close()
        })?;
        let compacted = list_segment_dirs(dir.path().join(NUMERIC_LANE_ROOT))?;
        assert_eq!(compacted.len(), 4);
        for root in compacted {
            assert!(read_segment_manifest(&root)?.level > 0);
        }
        let reopened = super::super::bootstrap::open(config, false)?;
        for id in 0..keys {
            let expected = (1..=points)
                .map(|t| DataPoint::new(t, t))
                .collect::<Vec<_>>();
            assert_eq!(reopened.select("m", &labels(id), 0, points + 1)?, expected);
        }
        reopened.close()
    }

    check(620, 8, 1, |i| {
        vec![Label::new("sensor", format!("{i:0120}"))]
    })?;
    check(600, 8, 1, |i| {
        ["a", "b", "c"]
            .map(|name| Label::new(name, i.to_string()))
            .to_vec()
    })?;
    check(216, 1, 32, |_| vec![])
}
