use std::sync::{mpsc, Arc, Barrier};
use std::thread;
use std::time::Duration;
use tempfile::TempDir;
use tsink::{Config, DataPoint, Database, Label, MetricSeries, Row, SeriesSelection};

#[test]
fn writers_share_a_bounded_pool_of_permits() {
    let temp_dir = TempDir::new().unwrap();
    let write_timeout = if cfg!(windows) {
        Duration::from_secs(60)
    } else {
        Duration::from_secs(10)
    };
    let storage = Config::new()
        .with_max_writers(4)
        .with_write_timeout(write_timeout)
        .open(temp_dir.path())
        .unwrap();

    let num_threads = 20;
    let writes_per_thread = 100;
    let barrier = Arc::new(Barrier::new(num_threads));
    let mut handles = vec![];

    for thread_id in 0..num_threads {
        let storage = storage.clone();
        let barrier = barrier.clone();
        let handle = thread::spawn(move || {
            let rows = (0..writes_per_thread)
                .map(|i| {
                    let timestamp = (thread_id * writes_per_thread + i + 1) as i64;
                    Row::new(
                        "contention_metric",
                        DataPoint::new(timestamp, thread_id as f64 + i as f64 / 100.0),
                    )
                })
                .collect::<Vec<_>>();
            barrier.wait();
            storage.insert_batch(&rows).unwrap();
        });
        handles.push(handle);
    }

    for handle in handles {
        handle.join().unwrap();
    }

    let points = storage
        .query("contention_metric")
        .range(1..i64::MAX)
        .collect()
        .unwrap();
    assert_eq!(
        points.len(),
        num_threads * writes_per_thread,
        "Some writes were lost under contention"
    );
}

#[test]
fn readers_observe_complete_batches_during_concurrent_flushes() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Database::open(temp_dir.path()).unwrap();

    const BATCHES_PER_ROUND: usize = 50;
    const ROUNDS: usize = 20;

    thread::scope(|scope| {
        let mut readers = Vec::new();
        for id in 0..5 {
            let db = &storage;
            let (start, rounds) = mpsc::channel::<usize>();
            let (captured, ready) = mpsc::channel();
            readers.push((start, ready));
            scope.spawn(move || {
                for round in rounds {
                    let view = db.query("concurrent_metric").iter().unwrap();
                    captured.send(()).unwrap();
                    let points = view.collect::<tsink::Result<Vec<_>>>().unwrap();
                    assert_eq!(
                        points.len(),
                        round * BATCHES_PER_ROUND * 2,
                        "reader {id}, round {round}"
                    );
                    let live = db.query("concurrent_metric").collect().unwrap();
                    assert!(live.starts_with(&points), "reader {id}, round {round}");
                    assert_eq!(live.len() % 2, 0, "partial batch in live view");
                    for (n, pair) in live.as_chunks::<2>().0.iter().enumerate() {
                        let ts = n as i64 + 1;
                        assert_eq!(*pair, [DataPoint::new(ts, -ts), DataPoint::new(ts, ts)]);
                    }
                }
            });
        }

        for round in 1..=ROUNDS {
            for offset in 1..=BATCHES_PER_ROUND {
                let ts = ((round - 1) * BATCHES_PER_ROUND + offset) as i64;
                storage
                    .insert_batch(
                        &[ts, -ts].map(|v| Row::new("concurrent_metric", DataPoint::new(ts, v))),
                    )
                    .unwrap();
            }
            // A round includes synchronous disk writes of unbounded duration.
            // Wait for each reader to capture its view, then let decoding race
            // the flush and the next round. A failed peer drops its channel.
            for (start, _) in &readers {
                start.send(round).unwrap();
            }
            for (_, ready) in &readers {
                ready
                    .recv()
                    .expect("reader exited before capturing its view");
            }
            storage.flush().unwrap();
        }
    });
    storage.close().unwrap();
}

#[test]
fn concurrent_writers_to_distinct_metrics() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Database::open(temp_dir.path()).unwrap();

    let mut handles = vec![];

    for thread_id in 0..10 {
        let storage = storage.clone();
        let handle = thread::spawn(move || {
            let metric_name = format!("metric_{}", thread_id);
            for i in 0..100 {
                storage
                    .insert(&metric_name, i + 1, thread_id as f64 * 100.0 + i as f64)
                    .unwrap();
            }
        });
        handles.push(handle);
    }

    for handle in handles {
        handle.join().unwrap();
    }

    for thread_id in 0..10 {
        let metric_name = format!("metric_{}", thread_id);
        let points = storage
            .query(&metric_name)
            .range(1..i64::MAX)
            .collect()
            .unwrap();
        assert_eq!(points.len(), 100, "Metric {} has wrong count", metric_name);
    }
}

#[test]
fn concurrent_writers_to_distinct_label_sets() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Database::open(temp_dir.path()).unwrap();

    let mut handles = vec![];

    for thread_id in 0..8 {
        let storage = storage.clone();
        let handle = thread::spawn(move || {
            let labels = vec![
                Label::new("thread", thread_id.to_string()),
                Label::new("type", if thread_id % 2 == 0 { "even" } else { "odd" }),
            ];

            for i in 0..50 {
                storage
                    .insert_labeled(
                        "labeled_metric",
                        &labels,
                        i + 1,
                        thread_id as f64 * 10.0 + i as f64,
                    )
                    .unwrap();
            }
        });
        handles.push(handle);
    }

    for handle in handles {
        handle.join().unwrap();
    }

    for thread_id in 0..8 {
        let labels = vec![
            Label::new("thread", thread_id.to_string()),
            Label::new("type", if thread_id % 2 == 0 { "even" } else { "odd" }),
        ];
        let points = storage
            .query("labeled_metric")
            .labels(&labels)
            .range(1..i64::MAX)
            .collect()
            .unwrap();
        assert_eq!(
            points.len(),
            50,
            "Thread {} labeled metric has wrong count",
            thread_id
        );
    }
}

#[test]
fn concurrent_creators_respect_the_last_cardinality_slot() -> tsink::Result<()> {
    use tsink::TsinkError;

    let dir = TempDir::new()?;
    let open = || {
        Config::new()
            .with_max_writers(8)
            .with_cardinality_limit(2)
            .open(dir.path())
    };
    let db = open()?;
    db.insert("first", 1, 1_i64)?;
    db.close()?;
    let db = open()?;

    // A batch that fails validation after registration must return its slot.
    assert!(matches!(
        db.insert_batch(&[
            Row::new("bad", DataPoint::new(1, 1_i64)),
            Row::new("bad", DataPoint::new(2, 1.0)),
        ]),
        Err(TsinkError::ValueTypeMismatch { .. })
    ));
    let start = Arc::new(Barrier::new(8));
    let writers = (0..8)
        .map(|i| {
            let db = db.clone();
            let start = start.clone();
            thread::spawn(move || {
                let metric = format!("creator_{i}");
                start.wait();
                let result = db.insert(&metric, 1, i as i64);
                (metric, result)
            })
        })
        .collect::<Vec<_>>();

    let mut accepted = 0;
    for writer in writers {
        let (metric, result) = writer.join().unwrap();
        match result {
            Ok(()) => {
                accepted += 1;
                db.insert(&metric, 2, 42_i64)?;
                assert_eq!(db.query(&metric).latest()?, Some(DataPoint::new(2, 42_i64)));
            }
            Err(TsinkError::CardinalityLimitExceeded {
                limit: 2,
                current: 2,
                requested: 1,
            }) => {
                assert!(db.query(&metric).latest()?.is_none());
            }
            Err(err) => return Err(err),
        }
    }
    assert_eq!(accepted, 1);
    assert_eq!(db.stats().series, 2);
    db.close()
}

#[test]
fn readers_see_complete_replacements_while_series_identities_change() -> tsink::Result<()> {
    let dir = TempDir::new()?;
    // Each replacement frees both identities and creates a different pair,
    // spanning both storage lanes. The keys are reused on every other edit.
    let config = Config::new().with_cardinality_limit(2);
    let keys = ["a", "b", "c", "d"].map(|id| MetricSeries {
        name: "state".to_owned(),
        labels: vec![Label::new("id", id)],
    });
    let rows = |version: i64| {
        let offset = (version as usize % 2) * 2;
        [
            Row::with_labels(
                "state",
                keys[offset].labels.clone(),
                DataPoint::new(1, version),
            ),
            Row::with_labels(
                "state",
                keys[offset + 1].labels.clone(),
                DataPoint::new(1, version.to_string()),
            ),
        ]
    };
    let all = SeriesSelection::new();
    let timed = all.clone().with_range(1..2);
    for (db, rounds) in [
        (config.clone().in_memory()?, 128),
        (config.open(dir.path())?, 8),
    ] {
        db.insert_batch(&rows(0))?;
        thread::scope(|scope| -> tsink::Result<()> {
            let writer = scope.spawn(|| -> tsink::Result<()> {
                for version in 1..=rounds {
                    assert_eq!(db.replace_range(&timed, &rows(version))?.matched_series, 2);
                }
                Ok(())
            });
            loop {
                for selection in [&all, &timed] {
                    let mut found = db.series(selection)?;
                    found.sort_by(|a, b| a.labels.cmp(&b.labels));
                    assert!(found == keys[..2] || found == keys[2..], "{found:?}");
                }
                let mut many = db.read_many(&keys, 1..2)?;
                many.retain(|s| !s.points.is_empty());
                for series in [many, db.read_metric("state", 1..2)?] {
                    assert_eq!(series.len(), 2);
                    let version = series[0].points[0].value_as_f64().unwrap() as i64;
                    for (actual, expected) in series.iter().zip(rows(version)) {
                        assert_eq!(actual.series.labels, expected.labels());
                        assert_eq!(actual.points, [expected.data_point().clone()]);
                    }
                }
                if writer.is_finished() {
                    break;
                }
                thread::yield_now();
            }
            writer.join().unwrap()
        })?;
        db.close()?;
    }
    Ok(())
}
