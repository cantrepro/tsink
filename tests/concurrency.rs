use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;
use tempfile::TempDir;
use tsink::{Config, DataPoint, Database, Label, Row};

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

    let (ready, observed) = std::sync::mpsc::channel();
    let mut readers = vec![];
    let mut starts = Vec::new();
    let timeout = Duration::from_secs(30);
    // Each reader takes a view after every 50 batches.
    // Read those views while the writer flushes, compacts and adds more.
    for id in 0..5 {
        let db = storage.clone();
        let (send, recv) = std::sync::mpsc::channel();
        starts.push(send);
        let ready = ready.clone();
        readers.push(thread::spawn(move || {
            for round in 1..=20 {
                recv.recv_timeout(timeout).expect("batches ready");
                let view = db.query("concurrent_metric").iter().unwrap();
                ready.send((round, id)).unwrap();
                let points = view.collect::<tsink::Result<Vec<_>>>().unwrap();
                assert_eq!(points.len(), round * 50 * 2, "reader {id}, round {round}");
                let live = db.query("concurrent_metric").collect().unwrap();
                assert!(live.starts_with(&points), "reader {id}, round {round}");
                assert_eq!(live.len() % 2, 0, "partial batch in live view");
                for (n, pair) in live.as_chunks::<2>().0.iter().enumerate() {
                    let ts = n as i64 + 1;
                    assert_eq!(*pair, [DataPoint::new(ts, -ts), DataPoint::new(ts, ts)]);
                }
            }
        }));
    }
    drop(ready);
    for round in 1..=20 {
        for offset in 1..=50 {
            let ts = ((round - 1) * 50 + offset) as i64;
            storage
                .insert_batch(
                    &[ts, -ts].map(|v| Row::new("concurrent_metric", DataPoint::new(ts, v))),
                )
                .unwrap();
        }
        for start in &starts {
            start.send(()).unwrap();
        }
        for _ in 0..readers.len() {
            let (seen, _) = observed.recv_timeout(timeout).expect("reader took a view");
            assert_eq!(seen, round);
        }
        storage.flush().unwrap();
    }
    for reader in readers {
        reader.join().unwrap();
    }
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
