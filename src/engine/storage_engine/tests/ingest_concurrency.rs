use super::*;

mod snapshots;
mod visibility;

fn concurrent_memory_storage(chunk_points: usize, max_writers: usize) -> ChunkStorage {
    ChunkStorage::new_with_data_path_and_options(
        chunk_points,
        None,
        None,
        None,
        1,
        ChunkStorageOptions {
            retention_enforced: false,
            max_writers,
            write_timeout: Duration::from_secs(2),
            ..base_storage_test_options(TimestampPrecision::Nanoseconds, None)
        },
    )
    .unwrap()
}

#[test]
fn list_metrics_remains_available_while_writer_waits_on_active_lock() {
    use std::sync::mpsc;
    use std::sync::Arc;
    use std::thread;

    let storage = Arc::new(
        ChunkStorage::new_with_data_path_and_options(
            128,
            None,
            None,
            None,
            1,
            ChunkStorageOptions {
                retention_enforced: false,
                write_timeout: Duration::from_secs(2),
                background_threads_enabled: true,
                ..base_storage_test_options(TimestampPrecision::Nanoseconds, None)
            },
        )
        .unwrap(),
    );

    let active_read_guards = storage
        .chunks
        .active_builders
        .iter()
        .map(|shard| shard.read())
        .collect::<Vec<_>>();

    let writer_storage = Arc::clone(&storage);
    let (writer_tx, writer_rx) = mpsc::channel();
    let writer = thread::spawn(move || {
        let result = writer_storage
            .insert_rows(&[Row::new("read_concurrency_metric", DataPoint::new(1, 1.0))]);
        writer_tx.send(result).unwrap();
    });

    thread::sleep(Duration::from_millis(75));

    let reader_storage = Arc::clone(&storage);
    let (reader_tx, reader_rx) = mpsc::channel();
    let reader = thread::spawn(move || {
        let result = reader_storage.list_metrics();
        reader_tx.send(result).unwrap();
    });

    let reader_result = reader_rx
        .recv_timeout(Duration::from_millis(500))
        .expect("list_metrics should not block on in-flight WAL/ingest work");
    assert!(reader_result.is_ok());

    drop(active_read_guards);

    let writer_result = writer_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(writer_result.is_ok());

    writer.join().unwrap();
    reader.join().unwrap();
}

#[test]
fn writer_waiting_on_one_series_shard_does_not_block_other_series_shards_for_same_metric() {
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
                retention_enforced: false,
                write_timeout: Duration::from_secs(2),
                background_threads_enabled: true,
                ..base_storage_test_options(TimestampPrecision::Nanoseconds, None)
            },
        )
        .unwrap(),
    );
    let metric = "registry_shard_metric";
    let labels_a = vec![Label::new("host", "a")];
    let series_a_registry_shard = ChunkStorage::registry_series_shard_idx(metric, &labels_a);
    let labels_b = (0..1024usize)
        .map(|idx| vec![Label::new("host", format!("b-{idx}"))])
        .find(|candidate| {
            ChunkStorage::registry_series_shard_idx(metric, candidate.as_slice())
                != series_a_registry_shard
        })
        .expect("expected to find a labelset mapped to a different registry write shard");

    storage
        .insert_rows(&[Row::with_labels(
            metric,
            labels_a.clone(),
            DataPoint::new(1, 1.0),
        )])
        .unwrap();
    storage
        .insert_rows(&[Row::with_labels(
            metric,
            labels_b.clone(),
            DataPoint::new(1, 1.0),
        )])
        .unwrap();

    let series_a = storage
        .catalog
        .registry
        .read()
        .resolve_existing(metric, &labels_a)
        .unwrap()
        .series_id;
    let series_b = storage
        .catalog
        .registry
        .read()
        .resolve_existing(metric, &labels_b)
        .unwrap()
        .series_id;
    let active_shard_a = ChunkStorage::series_shard_idx(series_a);
    assert_ne!(active_shard_a, ChunkStorage::series_shard_idx(series_b));
    let active_read_guard = storage.chunks.active_builders[active_shard_a].read();

    let writer_a_storage = Arc::clone(&storage);
    let writer_a_labels = labels_a.clone();
    let writer_metric = metric.to_string();
    let (writer_a_tx, writer_a_rx) = mpsc::channel();
    let writer_a = thread::spawn(move || {
        let result = writer_a_storage.insert_rows(&[Row::with_labels(
            writer_metric.as_str(),
            writer_a_labels,
            DataPoint::new(2, 2.0),
        )]);
        writer_a_tx.send(result).unwrap();
    });

    thread::sleep(Duration::from_millis(75));

    let writer_b_storage = Arc::clone(&storage);
    let writer_b_labels = labels_b.clone();
    let writer_b_metric = metric.to_string();
    let (writer_b_tx, writer_b_rx) = mpsc::channel();
    let writer_b = thread::spawn(move || {
        let result = writer_b_storage.insert_rows(&[Row::with_labels(
            writer_b_metric.as_str(),
            writer_b_labels,
            DataPoint::new(2, 2.0),
        )]);
        writer_b_tx.send(result).unwrap();
    });

    let writer_b_result = writer_b_rx
        .recv_timeout(Duration::from_millis(500))
        .expect("writer on a different series shard should not block");
    assert!(writer_b_result.is_ok());
    assert!(writer_a_rx
        .recv_timeout(Duration::from_millis(100))
        .is_err());

    drop(active_read_guard);

    let writer_a_result = writer_a_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(writer_a_result.is_ok());

    writer_a.join().unwrap();
    writer_b.join().unwrap();
}

#[test]
fn concurrent_same_metric_new_series_writers_create_one_series() {
    use std::sync::mpsc;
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
                retention_enforced: false,
                write_timeout: Duration::from_secs(2),
                background_threads_enabled: true,
                ..base_storage_test_options(TimestampPrecision::Nanoseconds, None)
            },
        )
        .unwrap(),
    );
    let metric = "concurrent_same_metric_new_series";
    let labels = vec![Label::new("host", "a"), Label::new("series", "0")];
    let start = Arc::new(Barrier::new(3));
    let (tx, rx) = mpsc::channel();
    let mut handles = Vec::new();

    for ts in [1i64, 2i64] {
        let writer_storage = Arc::clone(&storage);
        let writer_labels = labels.clone();
        let writer_start = Arc::clone(&start);
        let writer_tx = tx.clone();
        handles.push(thread::spawn(move || {
            writer_start.wait();
            let result = writer_storage.insert_rows(&[Row::with_labels(
                metric,
                writer_labels,
                DataPoint::new(ts, ts as f64),
            )]);
            writer_tx.send(result).unwrap();
        }));
    }

    start.wait();

    assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap().is_ok());
    assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap().is_ok());

    for handle in handles {
        handle.join().unwrap();
    }

    let series_ids = storage
        .catalog
        .registry
        .read()
        .series_ids_for_metric(metric);
    assert_eq!(series_ids.len(), 1);
    assert_eq!(
        storage.select(metric, &labels, 0, 10).unwrap(),
        vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)]
    );
}

#[test]
fn concurrent_distinct_new_series_writers_same_metric_create_all_series() {
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::thread;

    const WRITERS: usize = 8;
    const SERIES_PER_WRITER: usize = 8;

    let storage = Arc::new(concurrent_memory_storage(8, WRITERS));
    let metric = "concurrent_distinct_new_series_same_metric";
    let start = Arc::new(Barrier::new(WRITERS + 1));
    let mut handles = Vec::with_capacity(WRITERS);

    for writer_id in 0..WRITERS {
        let writer_storage = Arc::clone(&storage);
        let writer_start = Arc::clone(&start);
        handles.push(thread::spawn(move || {
            let rows = (0..SERIES_PER_WRITER)
                .map(|series_idx| {
                    Row::with_labels(
                        metric,
                        vec![
                            Label::new("writer", format!("w{writer_id}")),
                            Label::new("series", format!("s{series_idx}")),
                        ],
                        DataPoint::new(1, writer_id as f64),
                    )
                })
                .collect::<Vec<_>>();
            writer_start.wait();
            writer_storage.insert_rows(&rows)
        }));
    }

    start.wait();

    for handle in handles {
        handle.join().unwrap().unwrap();
    }

    assert_eq!(
        storage
            .catalog
            .registry
            .read()
            .series_ids_for_metric(metric)
            .len(),
        WRITERS * SERIES_PER_WRITER
    );
    for writer_id in 0..WRITERS {
        for series_idx in 0..SERIES_PER_WRITER {
            let labels = vec![
                Label::new("writer", format!("w{writer_id}")),
                Label::new("series", format!("s{series_idx}")),
            ];
            assert_eq!(
                storage.select(metric, &labels, 0, 10).unwrap(),
                vec![DataPoint::new(1, writer_id as f64)]
            );
        }
    }
}

#[test]
fn concurrent_distinct_new_series_writers_across_metrics_create_all_series() {
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::thread;

    const WRITERS: usize = 8;
    const SERIES_PER_WRITER: usize = 8;

    let storage = Arc::new(concurrent_memory_storage(8, WRITERS));
    let start = Arc::new(Barrier::new(WRITERS + 1));
    let mut handles = Vec::with_capacity(WRITERS);

    for writer_id in 0..WRITERS {
        let writer_storage = Arc::clone(&storage);
        let writer_start = Arc::clone(&start);
        handles.push(thread::spawn(move || {
            let rows = (0..SERIES_PER_WRITER)
                .map(|series_idx| {
                    let metric = format!("concurrent_distinct_metric_{writer_id}");
                    Row::with_labels(
                        metric.as_str(),
                        vec![Label::new("series", format!("s{series_idx}"))],
                        DataPoint::new(1, series_idx as f64),
                    )
                })
                .collect::<Vec<_>>();
            writer_start.wait();
            writer_storage.insert_rows(&rows)
        }));
    }

    start.wait();

    for handle in handles {
        handle.join().unwrap().unwrap();
    }

    for writer_id in 0..WRITERS {
        let metric = format!("concurrent_distinct_metric_{writer_id}");
        assert_eq!(
            storage
                .catalog
                .registry
                .read()
                .series_ids_for_metric(metric.as_str())
                .len(),
            SERIES_PER_WRITER
        );
        for series_idx in 0..SERIES_PER_WRITER {
            let labels = vec![Label::new("series", format!("s{series_idx}"))];
            assert_eq!(
                storage.select(metric.as_str(), &labels, 0, 10).unwrap(),
                vec![DataPoint::new(1, series_idx as f64)]
            );
        }
    }
}

#[test]
fn cached_missing_label_selector_sees_concurrent_new_series() {
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::thread;

    const WRITERS: usize = 6;

    let storage = Arc::new(concurrent_memory_storage(8, WRITERS));
    let metric = "cached_missing_label_selector";
    storage
        .insert_rows(&[
            Row::with_labels(
                metric,
                vec![Label::new("host", "seed-a"), Label::new("job", "api")],
                DataPoint::new(1, 1.0),
            ),
            Row::with_labels(
                metric,
                vec![Label::new("host", "seed-b")],
                DataPoint::new(1, 1.0),
            ),
        ])
        .unwrap();

    let missing_selection = SeriesSelection::new()
        .with_metric(metric)
        .with_matcher(SeriesMatcher::equal("job", ""));
    let missing_before = storage.select_series(&missing_selection).unwrap();
    assert_eq!(missing_before.len(), 1);

    let start = Arc::new(Barrier::new(WRITERS + 1));
    let mut handles = Vec::with_capacity(WRITERS);
    let mut expected_missing = 1usize;
    for writer_id in 0..WRITERS {
        let writer_storage = Arc::clone(&storage);
        let writer_start = Arc::clone(&start);
        let without_job = writer_id % 2 == 0;
        if without_job {
            expected_missing += 1;
        }
        handles.push(thread::spawn(move || {
            let mut labels = vec![Label::new("host", format!("writer-{writer_id}"))];
            if !without_job {
                labels.push(Label::new("job", format!("worker-{writer_id}")));
            }
            writer_start.wait();
            writer_storage.insert_rows(&[Row::with_labels(
                metric,
                labels,
                DataPoint::new(2 + writer_id as i64, writer_id as f64),
            )])
        }));
    }

    start.wait();
    for handle in handles {
        handle.join().unwrap().unwrap();
    }

    let missing_after = storage.select_series(&missing_selection).unwrap();
    assert_eq!(missing_after.len(), expected_missing);
    assert!(missing_after
        .iter()
        .all(|series| series.name == metric
            && series.labels().iter().all(|label| label.name != "job")));
}

#[test]
fn existing_series_fanout_writers_do_not_block_on_registry_readers() {
    use std::sync::mpsc;
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::thread;

    const WRITERS: usize = 8;
    const SERIES_PER_WRITER: usize = 8;

    let storage = Arc::new(concurrent_memory_storage(8, WRITERS));

    let writer_rows = (0..WRITERS)
        .map(|writer_id| {
            (0..SERIES_PER_WRITER)
                .map(|series_idx| {
                    let metric = format!("registry_reader_fanout_metric_{}", writer_id % 2);
                    let labels = vec![
                        Label::new("writer", format!("w{writer_id}")),
                        Label::new("series", format!("s{series_idx}")),
                    ];
                    storage
                        .insert_rows(&[Row::with_labels(
                            metric.as_str(),
                            labels.clone(),
                            DataPoint::new(1, 1.0),
                        )])
                        .unwrap();
                    (metric, labels)
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();

    let registry_reader = storage.catalog.registry.read();
    let start = Arc::new(Barrier::new(WRITERS + 1));
    let (tx, rx) = mpsc::channel();
    let mut handles = Vec::with_capacity(WRITERS);

    for (writer_id, rows_for_writer) in writer_rows.into_iter().enumerate() {
        let writer_storage = Arc::clone(&storage);
        let writer_start = Arc::clone(&start);
        let writer_tx = tx.clone();
        handles.push(thread::spawn(move || {
            let rows = rows_for_writer
                .into_iter()
                .enumerate()
                .map(|(series_idx, (metric, labels))| {
                    Row::with_labels(
                        metric.as_str(),
                        labels,
                        DataPoint::new(10 + series_idx as i64, writer_id as f64),
                    )
                })
                .collect::<Vec<_>>();
            writer_start.wait();
            let result = writer_storage.insert_rows(&rows);
            writer_tx.send(result).unwrap();
        }));
    }

    start.wait();

    for _ in 0..WRITERS {
        assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap().is_ok());
    }

    drop(registry_reader);

    for handle in handles {
        handle.join().unwrap();
    }

    for writer_id in 0..WRITERS {
        for series_idx in 0..SERIES_PER_WRITER {
            let metric = format!("registry_reader_fanout_metric_{}", writer_id % 2);
            let labels = vec![
                Label::new("writer", format!("w{writer_id}")),
                Label::new("series", format!("s{series_idx}")),
            ];
            assert_eq!(
                storage.select(metric.as_str(), &labels, 0, 20).unwrap(),
                vec![
                    DataPoint::new(1, 1.0),
                    DataPoint::new(10 + series_idx as i64, writer_id as f64),
                ]
            );
        }
    }
}

#[test]
fn concurrent_lane_mismatch_does_not_log_failed_write_to_wal() {
    use std::sync::mpsc;
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::thread;
    use std::time::Instant;

    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path().join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
    let storage = Arc::new(
        ChunkStorage::new_with_data_path_and_options(
            8,
            Some(wal),
            None,
            None,
            1,
            ChunkStorageOptions {
                retention_enforced: false,
                write_timeout: Duration::from_secs(2),
                background_threads_enabled: true,
                ..base_storage_test_options(TimestampPrecision::Nanoseconds, None)
            },
        )
        .unwrap(),
    );
    let labels = vec![Label::new("host", "a")];
    let start = Arc::new(Barrier::new(3));
    let (tx, rx) = mpsc::channel();

    let active_read_guards = storage
        .chunks
        .active_builders
        .iter()
        .map(|shard| shard.read())
        .collect::<Vec<_>>();

    let thread_storage = Arc::clone(&storage);
    let thread_labels = labels.clone();
    let thread_start = Arc::clone(&start);
    let thread_tx = tx.clone();
    let numeric_writer = thread::spawn(move || {
        thread_start.wait();
        let result = thread_storage.insert_rows(&[Row::with_labels(
            "lane_race_metric",
            thread_labels,
            DataPoint::new(1, 1.0),
        )]);
        thread_tx.send(result).unwrap();
    });

    let thread_storage = Arc::clone(&storage);
    let thread_labels = labels.clone();
    let thread_start = Arc::clone(&start);
    let blob_writer = thread::spawn(move || {
        thread_start.wait();
        let result = thread_storage.insert_rows(&[Row::with_labels(
            "lane_race_metric",
            thread_labels,
            DataPoint::new(2, "blob"),
        )]);
        tx.send(result).unwrap();
    });

    start.wait();

    let mut pre_release_sample_batches = 0usize;
    let deadline = Instant::now() + Duration::from_millis(250);
    while Instant::now() < deadline {
        pre_release_sample_batches = storage
            .persisted
            .wal
            .as_ref()
            .unwrap()
            .replay_frames()
            .unwrap()
            .into_iter()
            .map(|frame| match frame {
                ReplayFrame::Samples(batches) => batches.len(),
                ReplayFrame::SeriesDefinition(_) => 0,
            })
            .sum();
        if pre_release_sample_batches > 0 {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }

    assert_eq!(pre_release_sample_batches, 0);

    drop(active_read_guards);

    let first = rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let second = rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let mut ok_count = 0usize;
    let mut mismatch_count = 0usize;
    for result in [first, second] {
        match result {
            Ok(()) => ok_count += 1,
            Err(TsinkError::ValueTypeMismatch { .. }) => mismatch_count += 1,
            Err(other) => panic!("unexpected insert result: {other}"),
        }
    }
    assert_eq!(ok_count, 1);
    assert_eq!(mismatch_count, 1);

    numeric_writer.join().unwrap();
    blob_writer.join().unwrap();

    let final_sample_batches: usize = storage
        .persisted
        .wal
        .as_ref()
        .unwrap()
        .replay_frames()
        .unwrap()
        .into_iter()
        .map(|frame| match frame {
            ReplayFrame::Samples(batches) => batches.len(),
            ReplayFrame::SeriesDefinition(_) => 0,
        })
        .sum();
    assert_eq!(final_sample_batches, 1);
}

#[test]
fn concurrent_current_and_late_writers_reject_late_overflow_without_churning_current_head() {
    use std::sync::atomic::{AtomicUsize, Ordering};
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
                retention_enforced: false,
                partition_window: 100,
                max_active_partition_heads_per_series: 4,
                reject_late_writes: true,
                write_timeout: Duration::from_secs(2),
                ..base_storage_test_options(TimestampPrecision::Nanoseconds, None)
            },
        )
        .unwrap(),
    );
    let metric = "mixed_partition_fanout";
    let labels = vec![Label::new("host", "a")];
    let current_partition_timestamp = 5_000i64;

    storage
        .insert_rows(&[Row::with_labels(
            metric,
            labels.clone(),
            DataPoint::new(current_partition_timestamp, 1.0),
        )])
        .unwrap();

    let current_writer_storage = Arc::clone(&storage);
    let current_writer_labels = labels.clone();
    let current_writer = thread::spawn(move || {
        for offset in 1..=50i64 {
            current_writer_storage
                .insert_rows(&[Row::with_labels(
                    metric,
                    current_writer_labels.clone(),
                    DataPoint::new(current_partition_timestamp + offset, offset as f64),
                )])
                .unwrap();
        }
    });

    let late_writer_storage = Arc::clone(&storage);
    let late_writer_labels = labels.clone();
    let late_rejections = Arc::new(AtomicUsize::new(0));
    let late_rejections_for_thread = Arc::clone(&late_rejections);
    let late_writer = thread::spawn(move || {
        for partition in (0..50i64).rev() {
            match late_writer_storage.insert_rows(&[Row::with_labels(
                metric,
                late_writer_labels.clone(),
                DataPoint::new(partition * 100, (partition + 100) as f64),
            )]) {
                Ok(()) => {}
                Err(TsinkError::LateWritePartitionFanoutExceeded { .. }) => {
                    late_rejections_for_thread.fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => panic!("unexpected late-writer error: {err}"),
            }
        }
    });

    current_writer.join().unwrap();
    late_writer.join().unwrap();
    assert!(late_rejections.load(Ordering::Relaxed) > 0);

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing(metric, &labels)
        .unwrap()
        .series_id;

    let active = storage.chunks.active_builders[ChunkStorage::series_shard_idx(series_id)].read();
    let state = active.get(&series_id).unwrap();
    assert!(state.partition_head_count() <= 4);
    assert!(state.contains_partition_head(50));
    drop(active);

    let points = storage.select(metric, &labels, 0, 5_100).unwrap();
    assert_eq!(points.len(), 54);
    assert!(points
        .windows(2)
        .all(|window| window[0].timestamp <= window[1].timestamp));
}

#[test]
fn corrections_and_masks_cannot_overtake_an_admitted_write() -> crate::Result<()> {
    let storage = Config::new()
        .with_write_timeout(Duration::ZERO)
        .with_max_writers(2)
        .build()?;
    let db = crate::Database::from_storage(storage.clone());
    let all = SeriesSelection::new();
    db.insert("t", 1, 30)?;
    {
        // With one permit still held and one available, an ordinary
        // writer can proceed but edits must wait for the full drain.
        let _writer = storage.runtime.write_limiter.acquire();
        let batch = [Row::new("t", DataPoint::new(1, 22))];
        for result in [
            db.mask(&all),
            db.delete(&all),
            db.replace_range(&all, &batch),
        ] {
            assert!(matches!(result, Err(TsinkError::WriteTimeout { .. })));
        }
        assert!(matches!(
            db.upsert_batch(&batch),
            Err(TsinkError::WriteTimeout { .. })
        ));
        db.insert("t", 2, 25)?;
    }
    assert_eq!(
        db.query("t").collect()?,
        [DataPoint::new(1, 30), DataPoint::new(2, 25)]
    );
    db.delete(&all)?;
    db.insert("t", 1, 22)?;
    db.mask(&all)?;
    assert!(matches!(
        db.insert("t", 1, 20),
        Err(TsinkError::RangeMasked { .. })
    ));
    db.close()
}
