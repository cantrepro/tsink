use super::*;
use crate::storage::QueryOptions;

#[test]
fn select_many_returns_points_in_request_order() {
    let storage = ChunkStorage::new(2, None);
    let series_a = MetricSeries {
        name: "cpu".to_string(),
        labels: vec![Label::new("host", "a")],
    };
    let series_b = MetricSeries {
        name: "cpu".to_string(),
        labels: vec![Label::new("host", "b")],
    };
    let missing = MetricSeries {
        name: "cpu".to_string(),
        labels: vec![Label::new("host", "missing")],
    };

    storage
        .insert_rows(&[
            Row::with_labels(
                series_a.name.clone(),
                series_a.labels.clone(),
                DataPoint::new(10, 1.0),
            ),
            Row::with_labels(
                series_b.name.clone(),
                series_b.labels.clone(),
                DataPoint::new(20, 2.0),
            ),
        ])
        .unwrap();

    let selected = storage
        .select_many(
            &[series_b.clone(), missing.clone(), series_a.clone()],
            0,
            30,
        )
        .unwrap();

    assert_eq!(
        selected,
        vec![
            SeriesPoints {
                series: series_b,
                points: vec![DataPoint::new(20, 2.0)],
            },
            SeriesPoints {
                series: missing,
                points: Vec::new(),
            },
            SeriesPoints {
                series: series_a,
                points: vec![DataPoint::new(10, 1.0)],
            },
        ]
    );
}

#[test]
fn exact_and_batched_reads_decode_only_matching_persisted_chunks() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let temp_dir = TempDir::new().unwrap();
    let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);
    let series_a = MetricSeries {
        name: "cpu".to_string(),
        labels: vec![Label::new("host", "a")],
    };
    let series_b = MetricSeries {
        name: "cpu".to_string(),
        labels: vec![Label::new("host", "b")],
    };
    let missing = MetricSeries {
        name: "cpu".to_string(),
        labels: vec![Label::new("host", "missing")],
    };

    for (series, timestamp, value) in [(series_a.clone(), 10, 1.0), (series_b.clone(), 20, 2.0)] {
        storage
            .insert_rows(&[Row::with_labels(
                series.name,
                series.labels,
                DataPoint::new(timestamp, value),
            )])
            .unwrap();
        storage.flush_all_active().unwrap();
        assert!(storage.persist_segment().unwrap());
    }

    let decodes = Arc::new(AtomicUsize::new(0));
    storage.set_query_persisted_chunk_decode_hook({
        let decodes = Arc::clone(&decodes);
        move || {
            decodes.fetch_add(1, Ordering::Relaxed);
        }
    });
    let mut out = vec![DataPoint::new(-1, -1.0)];
    storage
        .select_into("cpu", &series_a.labels, 0, 100, &mut out)
        .unwrap();
    assert_eq!(out, vec![DataPoint::new(10, 1.0)]);
    assert_eq!(decodes.swap(0, Ordering::Relaxed), 1);

    let selected = storage
        .select_many(
            &[series_b.clone(), missing.clone(), series_a.clone()],
            0,
            100,
        )
        .unwrap();

    assert_eq!(
        selected,
        vec![
            SeriesPoints {
                series: series_b,
                points: vec![DataPoint::new(20, 2.0)],
            },
            SeriesPoints {
                series: missing,
                points: Vec::new(),
            },
            SeriesPoints {
                series: series_a,
                points: vec![DataPoint::new(10, 1.0)],
            },
        ]
    );
    assert_eq!(decodes.load(Ordering::Relaxed), 2);
    storage.clear_query_persisted_chunk_decode_hook();
    storage.close().unwrap();
}

#[test]
fn zero_limit_skips_the_series_snapshot() {
    let storage = ChunkStorage::new(2, None);
    let labels = vec![Label::new("host", "zero-limit")];
    storage
        .insert_rows(&[Row::with_labels(
            "cpu",
            labels.clone(),
            DataPoint::new(10, 1.0),
        )])
        .unwrap();

    let before = storage.observability_snapshot();
    let selected = storage
        .select_with_options(
            "cpu",
            QueryOptions::new(0, 100)
                .with_labels(labels)
                .with_pagination(0, Some(0)),
        )
        .unwrap();
    let after = storage.observability_snapshot();

    assert!(selected.is_empty());
    assert_eq!(
        after.query.merge_path_shard_snapshots_total,
        before.query.merge_path_shard_snapshots_total,
    );
}

#[test]
fn select_with_options_pagination_stops_before_decoding_full_persisted_history() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let total_points = 64usize;
    let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);
    for ts in 0..total_points {
        storage
            .insert_rows(&[Row::with_labels(
                "cpu",
                vec![Label::new("host", "paged")],
                DataPoint::new(ts as i64, ts as f64),
            )])
            .unwrap();
        storage.flush_all_active().unwrap();
        assert!(storage.persist_segment().unwrap());
    }

    assert_eq!(
        storage
            .select("cpu", &[Label::new("host", "paged")], 0, 1_000)
            .unwrap()
            .len(),
        total_points,
    );

    let persisted_decodes = Arc::new(AtomicUsize::new(0));
    storage.set_query_persisted_chunk_decode_hook(count_calls(&persisted_decodes));

    let selected = storage
        .select_with_options(
            "cpu",
            QueryOptions::new(0, 1_000)
                .with_labels(vec![Label::new("host", "paged")])
                .with_pagination(10, Some(5)),
        )
        .unwrap();
    assert_eq!(
        selected,
        (10..15)
            .map(|ts| DataPoint::new(ts, ts as f64))
            .collect::<Vec<_>>()
    );
    assert!(
        persisted_decodes.load(Ordering::SeqCst) < total_points,
        "paginated select should stop before decoding every persisted chunk",
    );

    for (aggregation, ts) in [
        (crate::Aggregation::First, 0),
        (crate::Aggregation::Last, 63),
    ] {
        persisted_decodes.store(0, Ordering::SeqCst);
        let selected = storage
            .select_with_options(
                "cpu",
                QueryOptions::new(0, 1000)
                    .with_labels(vec![Label::new("host", "paged")])
                    .with_aggregation(aggregation),
            )
            .unwrap();
        assert_eq!(selected, [DataPoint::new(ts, ts as f64)]);
        assert_eq!(persisted_decodes.load(Ordering::SeqCst), 1);
    }

    persisted_decodes.store(0, Ordering::SeqCst);
    let first_window = storage
        .select_with_options(
            "cpu",
            QueryOptions::new(0, 1000)
                .with_labels(vec![Label::new("host", "paged")])
                .with_downsample(4, crate::Aggregation::Sum)
                .with_pagination(0, Some(1)),
        )
        .unwrap();
    assert_eq!(first_window, [DataPoint::new(0, 6.0)]);
    assert!(persisted_decodes.load(Ordering::SeqCst) <= 5);

    storage.clear_query_persisted_chunk_decode_hook();
    let _ = storage.close();
}

#[test]
fn taking_successive_batches_from_an_iterator_decodes_each_chunk_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let dir = TempDir::new().unwrap();
    let storage = persistent_numeric_storage(dir.path(), TimestampPrecision::Seconds, 1);
    let rows = (0..12)
        .map(|n| Row::new("cpu", DataPoint::new(n, n)))
        .collect::<Vec<_>>();
    storage.insert_rows(&rows).unwrap();
    storage.flush_all_active().unwrap();
    assert!(storage.persist_segment().unwrap());

    let decodes = Arc::new(AtomicUsize::new(0));
    storage.set_query_persisted_chunk_decode_hook(count_calls(&decodes));
    let mut points = storage.query_iter("cpu", QueryOptions::new(0, 12)).unwrap();
    for batch in rows.chunks(3) {
        let got = points
            .by_ref()
            .take(3)
            .collect::<crate::Result<Vec<_>>>()
            .unwrap();
        assert!(got.iter().eq(batch.iter().map(Row::data_point)));
        assert_eq!(
            decodes.load(Ordering::SeqCst),
            got.last().unwrap().timestamp as usize + 1
        );
    }
    assert!(points.next().is_none());
    storage.clear_query_persisted_chunk_decode_hook();
    storage.close().unwrap();
}
