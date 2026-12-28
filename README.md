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

**New in 1.2.0.** Use `Config::open_existing` when
the directory must already contain a database. `read_selection` discovers
series and reads their samples in one call. To inspect exclusions or
correct a single key, run `cargo run --example safe_edit`. The
[example](examples/safe_edit.rs) previews two routes and edits a restored
copy. See [when expired series free a slot](docs/configuration.md#timestamps-and-expiry)
if you use retention with a cardinality limit.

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
and synchronizes each new batch by default.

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
Use `read_metric` for all rooms, or `series` with label matchers followed
by `read_many` for a subset. The [query guide](docs/queries.md) explains
how to choose a read. See the [monitoring](examples/monitoring.rs) and
[market data](examples/market_data.rs) examples.

## Correct readings

`delete` removes the matching samples. You can import corrected readings
at those timestamps immediately. Use `replace_range` to make a correction
visible in one step, including across multiple series.

```rust
use tsink::{DataPoint, Database, Result, Row, SeriesSelection};

fn main() -> Result<()> {
    let db = Database::in_memory()?;
    db.insert("temperature", 10, 99.0)?;
    let bad = SeriesSelection::new().with_metric("temperature").with_range(10..20);
    db.replace_range(&bad, &[Row::new("temperature", DataPoint::new(10, 21.5))])?;
    assert_eq!(db.query("temperature").latest()?, Some(DataPoint::new(10, 21.5)));
    db.close()
}
```

**Migration for callers of `delete`** — use `mask` to permanently exclude
a range for the matched series. Existing masks remain in force. A write
into a mask now fails with `RangeMasked`. See [editing data](docs/queries.md#deletion)
for costs, matching rules and examples.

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
    let copy = config.open(restored)?;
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
- **Visibility.** `read_many` and `read_metric` each capture a common
  view across series. Separate calls can observe intervening writes.
  Use a [snapshot](examples/backup.rs) for a consistent on-disk copy.
- **Resources.** [Configure](docs/configuration.md) retention, writer limits,
  series count and memory budgets for your workload. Use `db.stats()` to
  track usage.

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
