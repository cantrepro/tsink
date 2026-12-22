//! Public API microbenchmarks. Run with `cargo bench --bench storage_benchmarks`.
//! The workload benchmark separately measures storage footprint and concurrent writers.

use criterion::{criterion_group, criterion_main, BatchSize, BenchmarkId, Criterion, Throughput};
use std::hint::black_box;
use std::sync::Barrier;
use tempfile::tempdir;
use tsink::{
    Aggregation, Config, DataPoint, Database, Durability, Label, Row, SeriesMatcher,
    SeriesSelection,
};

fn rows(start: i64, count: usize) -> Vec<Row> {
    (start..start + count as i64)
        .map(|t| {
            Row::new(
                "cpu",
                DataPoint::new(t, 50.0 + 45.0 * (t as f64 / 30.0).sin()),
            )
        })
        .collect()
}

fn insertion(c: &mut Criterion) {
    let mut group = c.benchmark_group("insert_batch");
    for count in [1, 10, 100, 1_000, 10_000] {
        let data = rows(0, count);
        group.throughput(Throughput::Elements(count as u64));
        group.bench_with_input(BenchmarkId::from_parameter(count), &data, |b, data| {
            // One previously unseen series. Keep initialization and destruction outside timing.
            b.iter_batched_ref(
                || Database::in_memory().unwrap(),
                |db| db.insert_batch(black_box(data)).unwrap(),
                BatchSize::PerIteration,
            )
        });
    }
    group.finish();
}

fn reads(c: &mut Criterion) {
    const N: i64 = 1_000_000;
    let root = tempdir().unwrap();
    // Each batch fills five complete chunks. Reopen after close so the last
    // chunk's shape and residency do not depend on background flush timing.
    let config = Config::default()
        .with_durability(Durability::NoWal)
        .with_chunk_points(2_000);
    let db = config.clone().open(root.path()).unwrap();
    for start in (0..N).step_by(10_000) {
        db.insert_batch(&rows(start, 10_000)).unwrap();
    }
    db.flush().unwrap();
    db.close().unwrap();
    drop(db);
    let db = config.open(root.path()).unwrap();
    assert_eq!(db.query("cpu").latest().unwrap().unwrap().timestamp, N - 1);
    let mut group = c.benchmark_group("collect_into");
    for count in [1, 10, 1_000, N] {
        let start = N - count;
        let mut points = Vec::new();
        db.query("cpu")
            .range(start..N)
            .collect_into(&mut points)
            .unwrap();
        assert_eq!(points.len(), count as usize);
        group.throughput(Throughput::Elements(count as u64));
        group.bench_function(count.to_string(), |b| {
            b.iter(|| {
                db.query("cpu")
                    .range(black_box(start)..N)
                    .collect_into(&mut points)
                    .unwrap();
                black_box(&points);
            })
        });
    }
    group.finish();
    c.bench_function("latest/1m", |b| {
        b.iter(|| black_box(db.query("cpu").latest().unwrap()))
    });
    c.bench_function("aggregate/mean", |b| {
        b.iter(|| {
            black_box(
                db.query("cpu")
                    .range(0..N)
                    .aggregate(Aggregation::Mean)
                    .unwrap(),
            )
        })
    });
    c.bench_function("downsample/mean", |b| {
        b.iter(|| {
            black_box(
                db.query("cpu")
                    .range(0..N)
                    .downsample(1_000, Aggregation::Mean)
                    .unwrap(),
            )
        })
    });
    db.close().unwrap();
}

fn metadata(c: &mut Criterion) {
    let db = Database::in_memory().unwrap();
    for start in (0..100_000).step_by(1_000) {
        let rows = (start..start + 1_000)
            .map(|idx| {
                Row::with_labels(
                    "temperature",
                    vec![
                        Label::new("room", format!("room-{:03}", idx % 100)),
                        Label::new("sensor", idx.to_string()),
                    ],
                    DataPoint::new(idx, 23.5),
                )
            })
            .collect::<Vec<_>>();
        db.insert_batch(&rows).unwrap();
    }
    let mut group = c.benchmark_group("metadata");
    for (name, matcher) in [
        ("exact", SeriesMatcher::equal("sensor", "12345")),
        ("regex", SeriesMatcher::regex_match("room", "room-01[0-9]")),
        ("missing", SeriesMatcher::equal("room", "unknown")),
    ] {
        let filter = SeriesSelection::new()
            .with_metric("temperature")
            .with_matcher(matcher);
        group.bench_function(name, |b| b.iter(|| black_box(db.series(&filter).unwrap())));
    }
    group.finish();
}

fn multi_series(c: &mut Criterion) {
    let db = Database::in_memory().unwrap();
    for id in 0..64 {
        let labels = vec![Label::new("sensor", id.to_string())];
        let data = (0..256)
            .map(|t| {
                Row::with_labels(
                    "temperature",
                    labels.clone(),
                    DataPoint::new(t, 20.0 + id as f64),
                )
            })
            .collect::<Vec<_>>();
        db.insert_batch(&data).unwrap();
    }
    let sensors = db
        .series(&SeriesSelection::new().with_metric("temperature"))
        .unwrap();
    assert_eq!(sensors.len(), 64);
    let results = db.read_many(&sensors, 0..256).unwrap();
    assert!(results.iter().all(|series| series.points.len() == 256));
    c.bench_function("read_many/64x256", |b| {
        b.iter(|| black_box(db.read_many(black_box(&sensors), 0..256).unwrap()))
    });
}

fn mixed(c: &mut Criterion) {
    let input = rows(0, 8192);
    c.bench_function("mixed/32_batches_32_latest", |b| {
        b.iter_batched_ref(
            || {
                let db = Database::in_memory().unwrap();
                db.insert("cpu", -1, 0.0).unwrap();
                db
            },
            |db| {
                let db = &*db;
                let start = Barrier::new(2);
                std::thread::scope(|scope| {
                    scope.spawn(|| {
                        start.wait();
                        for batch in input.chunks(256) {
                            db.insert_batch(batch).unwrap();
                        }
                    });
                    start.wait();
                    for _ in 0..32 {
                        black_box(db.query("cpu").latest().unwrap().unwrap());
                    }
                });
            },
            BatchSize::PerIteration,
        )
    });
}

fn lifecycle(c: &mut Criterion) {
    let root = tempdir().unwrap();
    let db = Database::open(root.path()).unwrap();
    for index in 0..32 {
        db.insert_batch(&rows(index * 10_000, 10_000)).unwrap();
        db.flush().unwrap();
    }
    db.close().unwrap();
    drop(db);
    c.bench_function("open/320k", |b| {
        b.iter_batched(
            || (),
            |()| Database::open(root.path()).unwrap(),
            BatchSize::PerIteration,
        )
    });
    let data = rows(0, 10_000);
    c.bench_function("flush/10k", |b| {
        b.iter_batched_ref(
            || {
                let dir = tempdir().unwrap();
                let db = Database::open(dir.path()).unwrap();
                db.insert_batch(&data).unwrap();
                (db, dir)
            },
            |(db, _)| db.flush().unwrap(),
            BatchSize::PerIteration,
        )
    });
}

criterion_group!(
    benches,
    insertion,
    reads,
    metadata,
    multi_series,
    mixed,
    lifecycle
);
criterion_main!(benches);
