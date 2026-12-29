use super::*;

#[test]
fn list_metrics_hides_new_series_until_samples_are_committed() {
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::thread;

    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path().join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
    let storage = Arc::new(ChunkStorage::new(2, Some(wal)));
    let labels = vec![Label::new("host", "a")];
    let metric = "hooked_metric_pre_commit";
    let entered_hook = Arc::new(Barrier::new(2));
    let release_hook = Arc::new(Barrier::new(2));

    storage.set_ingest_post_series_definitions_hook({
        let entered_hook = Arc::clone(&entered_hook);
        let release_hook = Arc::clone(&release_hook);
        move || {
            entered_hook.wait();
            release_hook.wait();
        }
    });

    let writer_storage = Arc::clone(&storage);
    let writer_labels = labels.clone();
    let writer = thread::spawn(move || {
        writer_storage.insert_rows(&[Row::with_labels(
            metric,
            writer_labels,
            DataPoint::new(1, 1.0),
        )])
    });

    entered_hook.wait();

    let has_metric = storage
        .list_metrics()
        .unwrap()
        .into_iter()
        .any(|series| series.name == metric && series.labels() == labels);
    assert!(!has_metric);

    release_hook.wait();
    writer.join().unwrap().unwrap();
    storage.clear_ingest_post_series_definitions_hook();
}

#[test]
fn list_metrics_hides_staged_series_until_memory_ingest_finishes() {
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::thread;

    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path().join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
    let storage = Arc::new(ChunkStorage::new(2, Some(wal)));
    let labels = vec![Label::new("host", "a")];
    let metric = "hooked_metric_pre_publish";
    let entered_hook = Arc::new(Barrier::new(2));
    let release_hook = Arc::new(Barrier::new(2));

    storage.set_ingest_post_samples_hook({
        let entered_hook = Arc::clone(&entered_hook);
        let release_hook = Arc::clone(&release_hook);
        move || {
            entered_hook.wait();
            release_hook.wait();
        }
    });

    let writer_storage = Arc::clone(&storage);
    let writer_labels = labels.clone();
    let writer = thread::spawn(move || {
        writer_storage.insert_rows(&[Row::with_labels(
            metric,
            writer_labels,
            DataPoint::new(1, 1.0),
        )])
    });

    entered_hook.wait();

    let has_metric = storage
        .list_metrics()
        .unwrap()
        .into_iter()
        .any(|series| series.name == metric && series.labels() == labels);
    assert!(!has_metric);

    release_hook.wait();
    writer.join().unwrap().unwrap();
    storage.clear_ingest_post_samples_hook();
}

#[test]
fn listing_uses_live_registry_with_multiple_wal_segments() {
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::thread;

    let temp_dir = TempDir::new().unwrap();
    let baseline_definition = SeriesDefinitionFrame {
        series_id: 1,
        metric: "baseline_metric".to_string(),
        labels: vec![Label::new("host", "seed")],
    };
    let baseline_batch = SamplesBatchFrame::from_points(
        baseline_definition.series_id,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 1,
            value: Value::F64(1.0),
        }],
    )
    .unwrap();
    let segment_max_bytes = FramedWal::estimate_series_definition_frame_bytes(&baseline_definition)
        .unwrap()
        .saturating_add(FramedWal::estimate_samples_frame_bytes(&[baseline_batch]).unwrap())
        .saturating_sub(1)
        .max(1);
    let wal = FramedWal::open_with_options(
        temp_dir.path().join(WAL_DIR_NAME),
        WalSyncMode::PerAppend,
        128,
        segment_max_bytes,
    )
    .unwrap();
    let storage = Arc::new(ChunkStorage::new(2, Some(wal)));

    for idx in 0..4 {
        storage
            .insert_rows(&[Row::with_labels(
                format!("baseline_metric_{idx}"),
                vec![Label::new("host", format!("baseline-{idx}"))],
                DataPoint::new(idx as i64 + 1, idx as f64 + 1.0),
            )])
            .unwrap();
    }

    let warmed = storage.list_metrics().unwrap();
    assert!(
        warmed.len() >= 4,
        "expected baseline series in the live registry"
    );

    let mut wal_segments = std::fs::read_dir(temp_dir.path().join(WAL_DIR_NAME))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "log"))
        .collect::<Vec<_>>();
    wal_segments.sort();
    assert!(
        wal_segments.len() >= 2,
        "expected baseline writes to span multiple WAL segments, got {wal_segments:?}"
    );
    let oldest_segment = wal_segments.first().unwrap().clone();
    let mut oldest_bytes = std::fs::read(&oldest_segment).unwrap();
    oldest_bytes[0] ^= 0xff;
    std::fs::write(&oldest_segment, oldest_bytes).unwrap();

    let labels = vec![Label::new("host", "late")];
    let metric = "cached_after_corruption";
    let entered_hook = Arc::new(Barrier::new(2));
    let release_hook = Arc::new(Barrier::new(2));
    storage.set_ingest_post_samples_hook({
        let entered_hook = Arc::clone(&entered_hook);
        let release_hook = Arc::clone(&release_hook);
        move || {
            entered_hook.wait();
            release_hook.wait();
        }
    });

    let writer_storage = Arc::clone(&storage);
    let writer_labels = labels.clone();
    let writer = thread::spawn(move || {
        writer_storage.insert_rows(&[Row::with_labels(
            metric,
            writer_labels,
            DataPoint::new(10, 10.0),
        )])
    });

    entered_hook.wait();

    let has_metric = storage
        .list_metrics()
        .unwrap()
        .into_iter()
        .any(|series| series.name == metric && series.labels() == labels);
    assert!(!has_metric);

    release_hook.wait();
    writer.join().unwrap().unwrap();
    storage.clear_ingest_post_samples_hook();
}

#[test]
fn list_metrics_racing_revival_write_does_not_prune_materialized_series() {
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::thread;

    let storage = Arc::new(
        ChunkStorage::new_with_data_path_and_options(
            8,
            None,
            None,
            None,
            1,
            ChunkStorageOptions {
                retention_window: 5,
                write_timeout: Duration::from_secs(2),
                ..base_storage_test_options(TimestampPrecision::Seconds, Some(20))
            },
        )
        .unwrap(),
    );
    let metric = "list_metrics_revival_race";
    let labels = vec![Label::new("host", "a")];
    storage
        .insert_rows(&[Row::with_labels(
            metric,
            labels.clone(),
            DataPoint::new(20, 1.0),
        )])
        .unwrap();
    storage.set_current_time_override(30);

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing(metric, &labels)
        .unwrap()
        .series_id;
    assert_eq!(storage.materialized_series_snapshot(), vec![series_id]);

    let entered_hook = Arc::new(Barrier::new(2));
    let release_hook = Arc::new(Barrier::new(2));
    storage.set_metadata_live_series_pre_prune_hook({
        let entered_hook = Arc::clone(&entered_hook);
        let release_hook = Arc::clone(&release_hook);
        move || {
            entered_hook.wait();
            release_hook.wait();
        }
    });

    let reader_storage = Arc::clone(&storage);
    let reader = thread::spawn(move || reader_storage.list_metrics());

    entered_hook.wait();
    // Keep the same ID bound during the sweep. With another admitted
    // writer, the revival must defer retirement without waiting.
    let other = storage.runtime.write_limiter.acquire();
    storage
        .insert_rows(&[Row::with_labels(
            metric,
            labels.clone(),
            DataPoint::new(30, 2.0),
        )])
        .unwrap();
    assert!(storage.retention_prune_pending());
    drop(other);
    release_hook.wait();

    let reader_result = reader.join().unwrap();
    assert!(reader_result.is_ok());
    storage.clear_metadata_live_series_pre_prune_hook();

    assert_eq!(storage.materialized_series_snapshot(), vec![series_id]);
    assert_eq!(
        storage.list_metrics().unwrap(),
        vec![MetricSeries::new(metric, labels)],
    );
}

#[test]
fn concurrent_new_series_writers_wait_for_logical_wal_commit_before_reopen() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::thread;

    let temp_dir = TempDir::new().unwrap();
    super::super::identify_fixture(temp_dir.path(), TimestampPrecision::Nanoseconds);
    let wal = FramedWal::open(temp_dir.path().join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
    let storage = Arc::new(
        ChunkStorage::new_with_data_path_and_options(
            8,
            Some(wal),
            Some(temp_dir.path().join(NUMERIC_LANE_ROOT)),
            Some(temp_dir.path().join(BLOB_LANE_ROOT)),
            1,
            ChunkStorageOptions {
                retention_enforced: false,
                write_timeout: Duration::from_secs(2),
                ..base_storage_test_options(TimestampPrecision::Nanoseconds, None)
            },
        )
        .unwrap(),
    );
    let labels = vec![Label::new("host", "a")];
    let metric_a = "logical_wal_metric_a";
    let metric_a_shard = ChunkStorage::registry_series_shard_idx(metric_a, &labels);
    let metric_b = (0..1024)
        .map(|idx| format!("logical_wal_metric_b_{idx}"))
        .find(|candidate| {
            ChunkStorage::registry_series_shard_idx(candidate, &labels) != metric_a_shard
        })
        .expect("expected to find a metric on a different registry shard");

    let hook_calls = Arc::new(AtomicUsize::new(0));
    let entered_hook = Arc::new(Barrier::new(2));
    let release_hook = Arc::new(Barrier::new(2));
    storage.set_ingest_post_series_definitions_hook({
        let hook_calls = Arc::clone(&hook_calls);
        let entered_hook = Arc::clone(&entered_hook);
        let release_hook = Arc::clone(&release_hook);
        move || {
            if hook_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                entered_hook.wait();
                release_hook.wait();
            }
        }
    });

    let writer_a_storage = Arc::clone(&storage);
    let writer_a_labels = labels.clone();
    let (writer_a_tx, writer_a_rx) = mpsc::channel();
    let writer_a = thread::spawn(move || {
        let result = writer_a_storage.insert_rows(&[Row::with_labels(
            metric_a,
            writer_a_labels,
            DataPoint::new(1, 1.0),
        )]);
        writer_a_tx.send(result).unwrap();
    });

    entered_hook.wait();

    let writer_b_storage = Arc::clone(&storage);
    let writer_b_labels = labels.clone();
    let writer_b_metric = metric_b.clone();
    let (writer_b_tx, writer_b_rx) = mpsc::channel();
    let writer_b = thread::spawn(move || {
        let result = writer_b_storage.insert_rows(&[Row::with_labels(
            writer_b_metric.as_str(),
            writer_b_labels,
            DataPoint::new(1, 2.0),
        )]);
        writer_b_tx.send(result).unwrap();
    });

    let writer_b_early_result = writer_b_rx.recv_timeout(Duration::from_millis(200));

    release_hook.wait();

    assert!(
        writer_b_early_result.is_err(),
        "unrelated writer should wait until the first logical WAL write commits"
    );
    assert!(writer_a_rx
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .is_ok());
    let writer_b_result = match writer_b_early_result {
        Ok(result) => result,
        Err(_) => writer_b_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
    };
    assert!(writer_b_result.is_ok());

    writer_a.join().unwrap();
    writer_b.join().unwrap();
    storage.clear_ingest_post_series_definitions_hook();
    storage.close().unwrap();
    drop(storage);

    let reopened = Config::new()
        .with_data_path(temp_dir.path())
        .with_chunk_points(8)
        .build()
        .unwrap();

    assert_eq!(
        reopened.select(metric_a, &labels, 0, 10).unwrap(),
        vec![DataPoint::new(1, 1.0)]
    );
    assert_eq!(
        reopened.select(metric_b.as_str(), &labels, 0, 10).unwrap(),
        vec![DataPoint::new(1, 2.0)]
    );

    reopened.close().unwrap();
}

#[test]
fn def_only_wal_series_stays_hidden_across_reopen() {
    let temp_dir = TempDir::new().unwrap();
    super::super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let labels = vec![Label::new("host", "a")];
    let metric = "phantom_metric";

    {
        let wal = FramedWal::open(temp_dir.path().join("wal"), WalSyncMode::PerAppend).unwrap();
        wal.append_series_definition(&SeriesDefinitionFrame {
            series_id: 42,
            metric: metric.to_string(),
            labels: labels.clone(),
        })
        .unwrap();
    }

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_chunk_points(2)
            .build()
            .unwrap();

        let has_phantom = storage
            .list_metrics()
            .unwrap()
            .into_iter()
            .any(|series| series.name == metric && series.labels() == labels);
        assert!(!has_phantom);

        storage.close().unwrap();
    }

    let reopened = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(2)
        .build()
        .unwrap();

    let has_phantom = reopened
        .list_metrics()
        .unwrap()
        .into_iter()
        .any(|series| series.name == metric && series.labels() == labels);
    assert!(!has_phantom);

    reopened.close().unwrap();
}
