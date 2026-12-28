use super::*;

#[test]
fn slow_merge_query_releases_same_shard_writes_and_flushes() {
    use std::sync::mpsc;
    use std::sync::{Arc, Mutex};
    use std::thread;

    let temp_dir = TempDir::new().unwrap();
    let storage = Arc::new(
        ChunkStorage::new_with_data_path_and_options(
            8,
            None,
            Some(temp_dir.path().join(NUMERIC_LANE_ROOT)),
            None,
            1,
            ChunkStorageOptions {
                retention_enforced: false,
                write_timeout: Duration::from_secs(2),
                ..base_storage_test_options(TimestampPrecision::Nanoseconds, None)
            },
        )
        .unwrap(),
    );

    let query_metric = "merge_query_lock_query_metric";
    let query_labels = vec![Label::new("host", "query")];
    storage
        .insert_rows(&[
            Row::with_labels(query_metric, query_labels.clone(), DataPoint::new(1, 1.0)),
            Row::with_labels(query_metric, query_labels.clone(), DataPoint::new(2, 2.0)),
            Row::with_labels(query_metric, query_labels.clone(), DataPoint::new(3, 3.0)),
        ])
        .unwrap();
    storage.flush_all_active().unwrap();
    storage
        .insert_rows(&[Row::with_labels(
            query_metric,
            vec![Label::new("host", "gone")],
            DataPoint::new(4, 4.0),
        )])
        .unwrap();
    storage
        .mask_series(
            &SeriesSelection::new()
                .with_metric(query_metric)
                .with_matcher(SeriesMatcher::equal("host", "gone"))
                .with_range(0..10),
        )
        .unwrap();

    let query_series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing(query_metric, &query_labels)
        .unwrap()
        .series_id;
    let target_shard = ChunkStorage::series_shard_idx(query_series_id);

    let writer_metric = "merge_query_lock_writer_metric";
    let writer_labels = (0..256usize)
        .find_map(|idx| {
            let labels = vec![Label::new("host", format!("writer-{idx}"))];
            storage
                .insert_rows(&[Row::with_labels(
                    writer_metric,
                    labels.clone(),
                    DataPoint::new(10, 10.0),
                )])
                .unwrap();
            let series_id = storage
                .catalog
                .registry
                .read()
                .resolve_existing(writer_metric, &labels)
                .unwrap()
                .series_id;
            (ChunkStorage::series_shard_idx(series_id) == target_shard).then_some(labels)
        })
        .expect("expected to find a same-shard writer series");
    storage.flush_all_active().unwrap();

    let writer_series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing(writer_metric, &writer_labels)
        .unwrap()
        .series_id;
    assert_eq!(
        ChunkStorage::series_shard_idx(writer_series_id),
        target_shard
    );

    let (query_entered_tx, query_entered_rx) = mpsc::channel();
    let (query_release_tx, query_release_rx) = mpsc::channel();
    let query_release_rx = Arc::new(Mutex::new(query_release_rx));
    storage.set_query_merge_in_memory_source_snapshot_hook({
        let query_entered_tx = query_entered_tx.clone();
        let query_release_rx = Arc::clone(&query_release_rx);
        move || {
            query_entered_tx.send(()).unwrap();
            query_release_rx.lock().unwrap().recv().unwrap();
        }
    });

    let query_storage = Arc::clone(&storage);
    let query_thread =
        thread::spawn(move || query_storage.select(query_metric, &query_labels, 0, 10));

    query_entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("query did not reach merge in-memory snapshot hook");

    let writer_storage = Arc::clone(&storage);
    let writer_labels_for_thread = writer_labels.clone();
    let (writer_tx, writer_rx) = mpsc::channel();
    let writer_thread = thread::spawn(move || {
        let result = writer_storage.insert_rows(&[Row::with_labels(
            writer_metric,
            writer_labels_for_thread,
            DataPoint::new(11, 11.0),
        )]);
        writer_tx.send(result).unwrap();
    });

    let writer_result = writer_rx
        .recv_timeout(Duration::from_millis(500))
        .expect("same-shard write should not block on merge query snapshot expansion");
    assert!(writer_result.is_ok());

    let flush_storage = Arc::clone(&storage);
    let (flush_tx, flush_rx) = mpsc::channel();
    let flush_thread = thread::spawn(move || {
        let result = flush_storage.flush_all_active();
        flush_tx.send(result).unwrap();
    });

    let flush_result = flush_rx
        .recv_timeout(Duration::from_millis(500))
        .expect("same-shard flush should not block on merge query snapshot expansion");
    assert!(flush_result.is_ok());

    query_release_tx.send(()).unwrap();

    let query_points = query_thread.join().unwrap().unwrap();
    assert_eq!(
        query_points,
        vec![
            DataPoint::new(1, 1.0),
            DataPoint::new(2, 2.0),
            DataPoint::new(3, 3.0),
        ]
    );

    writer_thread.join().unwrap();
    flush_thread.join().unwrap();
    storage.clear_query_merge_in_memory_source_snapshot_hook();

    let sealed = storage.sealed_shard(writer_series_id).read();
    assert!(sealed.get(&writer_series_id).is_some());

    let snapshot = storage.observability_snapshot();
    assert_eq!(snapshot.query.merge_path_queries_total, 1);
    assert_eq!(snapshot.query.merge_path_shard_snapshots_total, 1);
}

#[test]
fn hot_active_merge_query_releases_same_shard_writes_during_snapshot_expansion() {
    use std::sync::mpsc;
    use std::sync::{Arc, Mutex};
    use std::thread;

    let storage = Arc::new(concurrent_memory_storage(512, 2));

    let query_metric = "hot_active_merge_query_metric";
    let query_labels = vec![Label::new("host", "query")];
    let expected_points = (0..192i64)
        .map(|ts| DataPoint::new(ts, ts as f64))
        .collect::<Vec<_>>();
    let query_rows = expected_points
        .iter()
        .map(|point| Row::with_labels(query_metric, query_labels.clone(), point.clone()))
        .collect::<Vec<_>>();
    storage.insert_rows(&query_rows).unwrap();

    let query_series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing(query_metric, &query_labels)
        .unwrap()
        .series_id;
    let target_shard = ChunkStorage::series_shard_idx(query_series_id);

    let writer_metric = "hot_active_merge_writer_metric";
    let writer_labels = (0..1024usize)
        .find_map(|idx| {
            let labels = vec![Label::new("host", format!("writer-{idx}"))];
            storage
                .insert_rows(&[Row::with_labels(
                    writer_metric,
                    labels.clone(),
                    DataPoint::new(10_000, 10_000.0),
                )])
                .unwrap();
            let series_id = storage
                .catalog
                .registry
                .read()
                .resolve_existing(writer_metric, &labels)
                .unwrap()
                .series_id;
            (ChunkStorage::series_shard_idx(series_id) == target_shard).then_some(labels)
        })
        .expect("expected to find a same-shard writer series");

    let (query_entered_tx, query_entered_rx) = mpsc::channel();
    let (query_release_tx, query_release_rx) = mpsc::channel();
    let query_release_rx = Arc::new(Mutex::new(query_release_rx));
    storage.set_query_merge_in_memory_source_snapshot_hook({
        let query_entered_tx = query_entered_tx.clone();
        let query_release_rx = Arc::clone(&query_release_rx);
        move || {
            query_entered_tx.send(()).unwrap();
            query_release_rx.lock().unwrap().recv().unwrap();
        }
    });

    let query_storage = Arc::clone(&storage);
    let query_labels_for_thread = query_labels.clone();
    let query_thread =
        thread::spawn(move || query_storage.select(query_metric, &query_labels_for_thread, 0, 256));

    query_entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("merge query did not reach in-memory snapshot hook");

    let writer_storage = Arc::clone(&storage);
    let writer_labels_for_thread = writer_labels.clone();
    let writer_metric_for_thread = writer_metric.to_string();
    let (writer_tx, writer_rx) = mpsc::channel();
    let writer_thread = thread::spawn(move || {
        let result = (|| -> crate::Result<()> {
            for offset in 1..=32i64 {
                writer_storage.insert_rows(&[Row::with_labels(
                    writer_metric_for_thread.as_str(),
                    writer_labels_for_thread.clone(),
                    DataPoint::new(10_000 + offset, (10_000 + offset) as f64),
                )])?;
            }
            Ok(())
        })();
        writer_tx.send(result).unwrap();
    });

    let writer_result = writer_rx
        .recv_timeout(Duration::from_millis(500))
        .expect("same-shard writer should progress while merge query expands active snapshot");
    assert!(writer_result.is_ok());

    query_release_tx.send(()).unwrap();

    let query_points = query_thread.join().unwrap().unwrap();
    assert_eq!(query_points, expected_points);

    writer_thread.join().unwrap();
    storage.clear_query_merge_in_memory_source_snapshot_hook();

    let snapshot = storage.observability_snapshot();
    assert_eq!(snapshot.query.merge_path_queries_total, 1);
    assert_eq!(snapshot.query.append_sort_path_queries_total, 0);
    assert_eq!(snapshot.query.merge_path_shard_snapshots_total, 1);

    let writer_points = storage
        .select(writer_metric, &writer_labels, 0, 20_000)
        .unwrap();
    assert_eq!(writer_points.len(), 33);
}

#[test]
fn query_snapshot_waits_for_active_to_sealed_publication() {
    use std::sync::mpsc;
    use std::sync::{Arc, Mutex};
    use std::thread;

    let storage = Arc::new(ChunkStorage::new(2, None));
    let metric = "active_to_sealed_query_visibility";
    let labels = vec![Label::new("host", "query")];

    storage
        .insert_rows(&[Row::with_labels(
            metric,
            labels.clone(),
            DataPoint::new(1, 1.0),
        )])
        .unwrap();

    let (publish_entered_tx, publish_entered_rx) = mpsc::channel();
    let (publish_release_tx, publish_release_rx) = mpsc::channel();
    let publish_release_rx = Arc::new(Mutex::new(publish_release_rx));
    storage.set_ingest_pre_sealed_chunk_publish_hook({
        let publish_entered_tx = publish_entered_tx.clone();
        let publish_release_rx = Arc::clone(&publish_release_rx);
        move || {
            publish_entered_tx.send(()).unwrap();
            publish_release_rx.lock().unwrap().recv().unwrap();
        }
    });

    let writer_storage = Arc::clone(&storage);
    let writer_labels = labels.clone();
    let writer_thread = thread::spawn(move || {
        writer_storage.insert_rows(&[Row::with_labels(
            metric,
            writer_labels,
            DataPoint::new(2, 2.0),
        )])
    });

    publish_entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("write did not reach the active-to-sealed publish boundary");

    let query_storage = Arc::clone(&storage);
    let query_labels = labels.clone();
    let (query_tx, query_rx) = mpsc::channel();
    let query_thread = thread::spawn(move || {
        query_tx
            .send(query_storage.select(metric, &query_labels, 0, 10))
            .unwrap();
    });

    assert!(
        query_rx.recv_timeout(Duration::from_millis(200)).is_err(),
        "query snapshot should wait while the finalized chunk is between active mutation and sealed publication",
    );

    publish_release_tx.send(()).unwrap();

    writer_thread.join().unwrap().unwrap();
    let points = query_rx
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap();
    query_thread.join().unwrap();
    storage.clear_ingest_pre_sealed_chunk_publish_hook();

    assert_eq!(points, vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)]);

    storage.close().unwrap();
}

#[test]
fn merge_query_does_not_flatten_large_active_snapshot() {
    use std::sync::Arc;

    use super::super::super::state::{
        active_series_snapshot_flatten_count, active_series_snapshot_point_count,
        reset_active_series_snapshot_flatten_count, reset_active_series_snapshot_point_count,
    };

    const ACTIVE_POINTS: usize = 4_096;
    const WINDOW_POINTS: usize = 64;

    let storage = Arc::new(concurrent_memory_storage(ACTIVE_POINTS + 1, 2));

    let metric = "merge_query_no_flatten_metric";
    let labels = vec![Label::new("host", "query")];
    let rows = (0..ACTIVE_POINTS)
        .map(|idx| {
            Row::with_labels(
                metric,
                labels.clone(),
                DataPoint::new(idx as i64, idx as f64),
            )
        })
        .collect::<Vec<_>>();
    storage.insert_rows(&rows).unwrap();

    reset_active_series_snapshot_flatten_count();
    reset_active_series_snapshot_point_count();

    let start = (ACTIVE_POINTS - WINDOW_POINTS) as i64;
    let end = ACTIVE_POINTS as i64;
    let points = storage.select(metric, &labels, start, end).unwrap();

    let expected = (start..end)
        .map(|ts| DataPoint::new(ts, ts as f64))
        .collect::<Vec<_>>();
    assert_eq!(points, expected);
    assert_eq!(active_series_snapshot_flatten_count(), 0);
    assert_eq!(active_series_snapshot_point_count(), WINDOW_POINTS);

    let snapshot = storage.observability_snapshot();
    assert_eq!(snapshot.query.merge_path_queries_total, 1);
    assert_eq!(snapshot.query.append_sort_path_queries_total, 0);
}

#[test]
fn append_sort_query_snapshots_only_requested_active_window() {
    use super::super::super::state::{
        active_series_snapshot_point_count, reset_active_series_snapshot_point_count,
    };

    const ACTIVE_POINTS: usize = 4_096;
    const WINDOW_POINTS: usize = 64;

    let storage = concurrent_memory_storage(ACTIVE_POINTS + 1, 2);

    let metric = "append_sort_windowed_active_snapshot_metric";
    let labels = vec![Label::new("host", "query")];
    let start = (ACTIVE_POINTS - WINDOW_POINTS) as i64;
    let end = ACTIVE_POINTS as i64;

    let mut rows = (0..start)
        .map(|ts| Row::with_labels(metric, labels.clone(), DataPoint::new(ts, ts as f64)))
        .collect::<Vec<_>>();
    rows.extend(
        (start..end)
            .rev()
            .map(|ts| Row::with_labels(metric, labels.clone(), DataPoint::new(ts, ts as f64))),
    );
    storage.insert_rows(&rows).unwrap();

    reset_active_series_snapshot_point_count();

    let points = storage.select(metric, &labels, start, end).unwrap();
    let expected = (start..end)
        .map(|ts| DataPoint::new(ts, ts as f64))
        .collect::<Vec<_>>();
    assert_eq!(points, expected);
    // Append/sort reuses the bounded snapshot gathered for the merge probe.
    assert_eq!(active_series_snapshot_point_count(), WINDOW_POINTS);

    let snapshot = storage.observability_snapshot();
    assert_eq!(snapshot.query.merge_path_queries_total, 0);
    assert_eq!(snapshot.query.append_sort_path_queries_total, 1);
}

#[test]
fn select_all_wide_live_metric_does_not_flatten_active_snapshots() {
    use std::sync::Arc;

    use super::super::super::state::{
        active_series_snapshot_flatten_count, reset_active_series_snapshot_flatten_count,
    };

    const SERIES_COUNT: usize = 32;
    const ACTIVE_POINTS_PER_SERIES: usize = 1_024;
    const WINDOW_POINTS: usize = 32;

    let storage = Arc::new(concurrent_memory_storage(ACTIVE_POINTS_PER_SERIES + 1, 4));

    let metric = "select_all_no_flatten_metric";
    for series_idx in 0..SERIES_COUNT {
        let labels = vec![Label::new("host", format!("series-{series_idx:03}"))];
        let rows = (0..ACTIVE_POINTS_PER_SERIES)
            .map(|point_idx| {
                Row::with_labels(
                    metric,
                    labels.clone(),
                    DataPoint::new(
                        point_idx as i64,
                        (series_idx * ACTIVE_POINTS_PER_SERIES + point_idx) as f64,
                    ),
                )
            })
            .collect::<Vec<_>>();
        storage.insert_rows(&rows).unwrap();
    }

    reset_active_series_snapshot_flatten_count();

    let start = (ACTIVE_POINTS_PER_SERIES - WINDOW_POINTS) as i64;
    let end = ACTIVE_POINTS_PER_SERIES as i64;
    let selected = storage.select_all(metric, start, end).unwrap();

    assert_eq!(selected.len(), SERIES_COUNT);
    assert!(selected
        .iter()
        .all(|series| series.points.len() == WINDOW_POINTS));
    assert!(selected.iter().all(|series| {
        let points = &series.points;
        points.first().is_some_and(|point| point.timestamp == start)
            && points
                .last()
                .is_some_and(|point| point.timestamp == end - 1)
    }));
    assert_eq!(active_series_snapshot_flatten_count(), 0);

    let snapshot = storage.observability_snapshot();
    assert_eq!(snapshot.query.merge_path_queries_total, SERIES_COUNT as u64);
    assert_eq!(snapshot.query.append_sort_path_queries_total, 0);
}

#[test]
fn hot_active_append_sort_query_releases_same_shard_writes_during_snapshot_expansion() {
    use std::sync::mpsc;
    use std::sync::{Arc, Mutex};
    use std::thread;

    let storage = Arc::new(concurrent_memory_storage(512, 2));

    let query_metric = "hot_active_append_sort_query_metric";
    let query_labels = vec![Label::new("host", "query")];
    let mut expected_points = Vec::new();
    let mut query_rows = Vec::new();
    for idx in 0..192i64 {
        let ts = if idx == 96 { 32 } else { idx + 100 };
        expected_points.push(DataPoint::new(ts, idx as f64));
        query_rows.push(Row::with_labels(
            query_metric,
            query_labels.clone(),
            DataPoint::new(ts, idx as f64),
        ));
    }
    expected_points.sort_by_key(|point| point.timestamp);
    storage.insert_rows(&query_rows).unwrap();

    let query_series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing(query_metric, &query_labels)
        .unwrap()
        .series_id;
    let target_shard = ChunkStorage::series_shard_idx(query_series_id);

    let writer_metric = "hot_active_append_sort_writer_metric";
    let writer_labels = (0..1024usize)
        .find_map(|idx| {
            let labels = vec![Label::new("host", format!("writer-{idx}"))];
            storage
                .insert_rows(&[Row::with_labels(
                    writer_metric,
                    labels.clone(),
                    DataPoint::new(20_000, 20_000.0),
                )])
                .unwrap();
            let series_id = storage
                .catalog
                .registry
                .read()
                .resolve_existing(writer_metric, &labels)
                .unwrap()
                .series_id;
            (ChunkStorage::series_shard_idx(series_id) == target_shard).then_some(labels)
        })
        .expect("expected to find a same-shard writer series");

    let (query_entered_tx, query_entered_rx) = mpsc::channel();
    let (query_release_tx, query_release_rx) = mpsc::channel();
    let query_release_rx = Arc::new(Mutex::new(query_release_rx));
    storage.set_query_append_sort_in_memory_source_snapshot_hook({
        let query_entered_tx = query_entered_tx.clone();
        let query_release_rx = Arc::clone(&query_release_rx);
        move || {
            query_entered_tx.send(()).unwrap();
            query_release_rx.lock().unwrap().recv().unwrap();
        }
    });

    let query_storage = Arc::clone(&storage);
    let query_labels_for_thread = query_labels.clone();
    let query_thread =
        thread::spawn(move || query_storage.select(query_metric, &query_labels_for_thread, 0, 512));

    query_entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("append-sort query did not reach in-memory snapshot hook");

    let writer_storage = Arc::clone(&storage);
    let writer_labels_for_thread = writer_labels.clone();
    let writer_metric_for_thread = writer_metric.to_string();
    let (writer_tx, writer_rx) = mpsc::channel();
    let writer_thread = thread::spawn(move || {
        let result = (|| -> crate::Result<()> {
            for offset in 1..=32i64 {
                writer_storage.insert_rows(&[Row::with_labels(
                    writer_metric_for_thread.as_str(),
                    writer_labels_for_thread.clone(),
                    DataPoint::new(20_000 + offset, (20_000 + offset) as f64),
                )])?;
            }
            Ok(())
        })();
        writer_tx.send(result).unwrap();
    });

    let writer_result = writer_rx
        .recv_timeout(Duration::from_millis(500))
        .expect("same-shard writer should progress while append-sort query expands snapshots");
    assert!(writer_result.is_ok());

    query_release_tx.send(()).unwrap();

    let query_points = query_thread.join().unwrap().unwrap();
    assert_eq!(query_points, expected_points);

    writer_thread.join().unwrap();
    storage.clear_query_append_sort_in_memory_source_snapshot_hook();

    let snapshot = storage.observability_snapshot();
    assert_eq!(snapshot.query.merge_path_queries_total, 0);
    assert_eq!(snapshot.query.append_sort_path_queries_total, 1);
    assert_eq!(snapshot.query.merge_path_shard_snapshots_total, 1);

    let writer_points = storage
        .select(writer_metric, &writer_labels, 0, 30_000)
        .unwrap();
    assert_eq!(writer_points.len(), 33);
}

#[test]
fn slow_metadata_time_range_query_releases_same_shard_writes_and_flushes() {
    use std::sync::mpsc;
    use std::sync::{Arc, Mutex};
    use std::thread;

    let temp_dir = TempDir::new().unwrap();
    let storage = Arc::new(
        ChunkStorage::new_with_data_path_and_options(
            8,
            None,
            Some(temp_dir.path().join(NUMERIC_LANE_ROOT)),
            None,
            1,
            ChunkStorageOptions {
                retention_enforced: false,
                write_timeout: Duration::from_secs(2),
                ..base_storage_test_options(TimestampPrecision::Nanoseconds, None)
            },
        )
        .unwrap(),
    );

    let query_metric = "metadata_query_lock_query_metric";
    let query_labels = vec![Label::new("host", "query")];
    storage
        .insert_rows(&[
            Row::with_labels(query_metric, query_labels.clone(), DataPoint::new(1, 1.0)),
            Row::with_labels(query_metric, query_labels.clone(), DataPoint::new(2, 2.0)),
            Row::with_labels(query_metric, query_labels.clone(), DataPoint::new(3, 3.0)),
        ])
        .unwrap();
    storage.flush_all_active().unwrap();

    let query_series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing(query_metric, &query_labels)
        .unwrap()
        .series_id;
    let target_shard = ChunkStorage::series_shard_idx(query_series_id);

    let writer_metric = "metadata_query_lock_writer_metric";
    let writer_labels = (0..256usize)
        .find_map(|idx| {
            let labels = vec![Label::new("host", format!("writer-{idx}"))];
            storage
                .insert_rows(&[Row::with_labels(
                    writer_metric,
                    labels.clone(),
                    DataPoint::new(10, 10.0),
                )])
                .unwrap();
            let series_id = storage
                .catalog
                .registry
                .read()
                .resolve_existing(writer_metric, &labels)
                .unwrap()
                .series_id;
            (ChunkStorage::series_shard_idx(series_id) == target_shard).then_some(labels)
        })
        .expect("expected to find a same-shard writer series");
    storage.flush_all_active().unwrap();

    let writer_series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing(writer_metric, &writer_labels)
        .unwrap()
        .series_id;
    assert_eq!(
        ChunkStorage::series_shard_idx(writer_series_id),
        target_shard
    );

    let (query_entered_tx, query_entered_rx) = mpsc::channel();
    let (query_release_tx, query_release_rx) = mpsc::channel();
    let query_release_rx = Arc::new(Mutex::new(query_release_rx));
    storage.set_metadata_time_range_summary_hook({
        let query_entered_tx = query_entered_tx.clone();
        let query_release_rx = Arc::clone(&query_release_rx);
        move || {
            query_entered_tx.send(()).unwrap();
            query_release_rx.lock().unwrap().recv().unwrap();
        }
    });

    let controller_storage = Arc::clone(&storage);
    let controller_writer_labels = writer_labels.clone();
    let controller = thread::spawn(move || {
        query_entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("metadata query did not reach time-range summary hook");

        let writer_storage = Arc::clone(&controller_storage);
        let writer_labels_for_thread = controller_writer_labels.clone();
        let (writer_tx, writer_rx) = mpsc::channel();
        let writer_thread = thread::spawn(move || {
            let result = writer_storage.insert_rows(&[Row::with_labels(
                writer_metric,
                writer_labels_for_thread,
                DataPoint::new(11, 11.0),
            )]);
            writer_tx.send(result).unwrap();
        });

        let writer_result = writer_rx
            .recv_timeout(Duration::from_millis(500))
            .expect("same-shard write should not block on metadata time-range summary");
        assert!(writer_result.is_ok());

        let flush_storage = Arc::clone(&controller_storage);
        let (flush_tx, flush_rx) = mpsc::channel();
        let flush_thread = thread::spawn(move || {
            let result = flush_storage.flush_all_active();
            flush_tx.send(result).unwrap();
        });

        let flush_result = flush_rx
            .recv_timeout(Duration::from_millis(500))
            .expect("same-shard flush should not block on metadata time-range summary");
        assert!(flush_result.is_ok());

        query_release_tx.send(()).unwrap();
        writer_thread.join().unwrap();
        flush_thread.join().unwrap();
    });

    let selected = storage
        .as_ref()
        .filter_series_ids_in_time_range_for_tests(vec![query_series_id], 2, 3)
        .unwrap();
    assert_eq!(selected, vec![query_series_id]);

    controller.join().unwrap();
    storage.clear_metadata_time_range_summary_hook();

    let sealed = storage.sealed_shard(writer_series_id).read();
    assert!(sealed.get(&writer_series_id).is_some());
}
