<h1 align="center">
  <img src="logo.svg" width="220" height="100" alt="tsink">
</h1>

tsink is an embedded time-series database for Rust. Store sensor readings,
metrics or market data in memory or in a local directory, then query them
by name, labels and time. The API is synchronous and runs in your process.

**Upgrading from 0.10.2?** Start with a fresh database directory.
[Export and import your samples](docs/recovery.md#upgrade-from-0102)
before switching the application over.

## Get started

Add tsink to your application's `Cargo.toml`. Building requires Rust 1.90
or newer and a C compiler for Zstandard.

```toml
[dependencies]
tsink = "1.2.0"
```

Enable the optional `serde` feature to serialize samples, labels, series
and selections in your application. It has no effect on the database
format.

```toml
tsink = { version = "1.2.0", features = ["serde"] }
```

To build against a local checkout, use `tsink = { path = "../tsink" }`.
Try this example with `cargo run --example basic` in the repository.

```rust
use tsink::{DataPoint, Database, Result};

fn main() -> Result<()> {
    let db = Database::in_memory()?;
    db.insert("voltage", 10, 3.3)?;
    db.insert("voltage", 20, 3.2)?;

    let samples = db.query("voltage").range(10..20).collect()?;
    assert_eq!(samples, [DataPoint::new(10, 3.3)]);
    db.close()
}
```

To keep the samples across restarts, use `Database::open("./metrics")?`.
It creates or reopens a dedicated directory, recovers committed writes
and synchronizes each new batch by default. When the directory must
already contain a database, use
`tsink::Config::new().open_existing("./metrics")?`. It fails on a missing path
and can write files during recovery.

Timestamps are signed integers in nanoseconds by default. A range includes
its start and excludes its end, so adjacent queries share no samples.
Reads return points in timestamp order. An exact retry appears once.
Ordinary inserts retain distinct values at the same timestamp. To correct
a reading, use `upsert` or `upsert_labeled`.

## Batch and summarize readings

A series is a metric name plus a complete set of labels. Each series has
one value family, such as floating-point readings or unsigned counters.
A batch can write to several series together.

```rust
use tsink::{Aggregation, DataPoint, Database, Label, Result, Row};

fn main() -> Result<()> {
    let db = Database::in_memory()?;
    let lab = vec![Label::new("room", "lab")];
    db.insert_batch(&[
        Row::with_labels("temperature", lab.clone(), DataPoint::new(2, 20.0)),
        Row::with_labels("temperature", lab.clone(), DataPoint::new(8, 22.0)),
        Row::with_labels("temperature", lab.clone(), DataPoint::new(15, 24.0)),
    ])?;

    let readings = db.query("temperature").labels(&lab).range(0..20);
    let means = readings.downsample(10, Aggregation::Mean)?;
    assert_eq!(means, [DataPoint::new(0, 21.0), DataPoint::new(10, 24.0)]);
    db.close()
}
```

`downsample` returns one point at the start of each nonempty window.
Use `aggregate` for a single result or `iter` to stream a stable view of
the series. A query without labels reads only the unlabeled series.
Use `read_metric` for every room. For a subset, `read_selection` matches
labels and reads points in one consistent view. Use `series` for discovery
alone and `read_many` when you already have the keys. The [query guide](docs/queries.md)
explains how to choose a read. See the [monitoring](examples/monitoring.rs)
and [market data](examples/market_data.rs) examples.

## Correct readings

Use `upsert_labeled` to correct one timestamp. For an interval, give
`replace_exact_range` the metric name and its complete set of labels.
It removes every point for that key in the interval and inserts the
supplied points in one step. Here only the lab readings in `10..20` change.

```rust
use tsink::{DataPoint, Database, Label, MetricSeries, Result};

fn main() -> Result<()> {
    let db = Database::in_memory()?;
    let metric = "temperature";
    let lab = MetricSeries {
        name: metric.into(),
        labels: vec![Label::new("room", "lab")],
    };
    let office = [Label::new("room", "office")];
    db.insert_labeled(metric, &lab.labels, 10, 99.0)?;
    db.insert_labeled(metric, &lab.labels, 15, 98.0)?;
    db.insert_labeled(metric, &office, 10, 18.0)?;

    let corrected = [DataPoint::new(10, 21.5), DataPoint::new(15, 21.0)];
    let edit = db.replace_exact_range(&lab, 10..20, &corrected)?;
    assert_eq!(edit.matched_series, 1);
    assert_eq!(db.query(metric).labels(&lab.labels).collect()?, corrected);
    assert_eq!(db.query(metric).labels(&office).collect()?, [DataPoint::new(10, 18.0)]);
    db.close()
}
```

Use `replace_range` to edit **all matching series** atomically.
Selecting only a metric name includes every label set. The edit removes
points in the selected range even for series with no replacement rows.

`delete` and `delete_exact` allow backfills. To permanently exclude
future writes, use `mask` or `mask_exact` on a range with visible points.
Writes into a mask fail with `RangeMasked`. Inspect exclusions with
`masked_ranges`. Run `cargo run --example safe_edit`
to [preview a correction on a restored copy](examples/safe_edit.rs).
See [editing data](docs/queries.md#deletion) for matching rules and costs
and [the recovery guide](docs/recovery.md) for the change to `delete` in 1.1.

## Keep a week of data and verify a backup

Use Unix timestamps when enabling retention. Reopen with the same timestamp
unit and reapply your retention policy. This example uses the `tempfile`
development dependency to keep the three directories separate.

```rust
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tsink::{Config, DataPoint, Database, Durability, TimestampPrecision};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let config = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_retention(Duration::from_secs(7 * 86_400))
        .with_durability(Durability::Sync);
    let db = config.clone().open(root.path().join("live"))?;
    let now = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())?;
    db.insert("packets", now, 42_u64)?;

    let backup = root.path().join("backup");
    db.snapshot(&backup)?;
    db.close()?;

    let restored = root.path().join("restored");
    Database::restore(&backup, &restored)?;
    let copy = config.open_existing(restored)?;
    assert_eq!(copy.query("packets").latest()?, Some(DataPoint::new(now, 42_u64)));
    copy.close()?;
    Ok(())
}
```

## Operating a local database

- **Ownership.** Give each database its own local directory. [Clone the
  handle](examples/concurrent.rs) to share it across threads. Calling
  `close` on any clone shuts down all of them and reports shutdown errors.
- **Durability.** `Sync` waits for the write-ahead log. `Periodic` can
  lose recently acknowledged batches on a crash. `NoWal` leaves buffered
  writes at risk until a successful flush, sync or close. Read the
  [durability guarantees](docs/durability.md) and [recovery guide](docs/recovery.md).
- **Visibility.** Each call to `read_selection`, `read_many` or `read_metric`
  captures a common view. Separate calls can observe intervening writes.
  Use a [snapshot](examples/backup.rs) for a consistent on-disk copy.
- **Resources.** [Configure](docs/configuration.md) retention, writer limits,
  series count and memory budgets for your workload. Use `db.stats()` to
  track usage.
- **Upgrading from 1.1.1.** With retention and a finite series limit,
  [physical expiry](docs/configuration.md#timestamps-and-expiry) can free
  an unmasked key's slot and type binding. The key can then return with
  a different value type. Without a limit, expiry preserves the type
  while the database is open. As in 1.1.1, reopening after physical
  expiry can drop the binding. A permanent mask protects the key in
  either case.

In a [warm-cache benchmark on Linux](docs/performance.md#inserts-and-queries),
tsink 1.2.0 read one million stored floating-point samples into a reused
vector in **17.5 ms**. Fetching just the latest point took **20.1 µs**.
These are median estimates from three runs. The guide also covers
synchronized writes and disk use.

CI targets Linux, macOS and Windows. Directory synchronization is available
on Unix. Validate power-loss behavior on your filesystem before relying on it.

## Explore the project

Run `cargo doc --no-deps --open` for the API reference. The
[architecture](docs/architecture.md), [storage format](docs/storage-format.md)
and [testing guide](docs/testing.md) cover the engine and its invariants.

[MIT license](LICENSE)
