# tsink

tsink is an embedded Rust database for storing timestamped values and querying them by metric, labels and time range.

## Install

This checkout contains the **unreleased 1.0 API**. The published 0.10.2 API
differs. Use Rust 1.89 or newer, a C compiler for Zstandard, and a path to
your local checkout in your application's `Cargo.toml`.

```toml
[dependencies]
tsink = { path = "../tsink" }
```

## Write and read

```rust
use tsink::{DataPoint, Database, Result};

fn main() -> Result<()> {
    let db = Database::in_memory()?;
    db.insert("voltage", 10, 3.3)?;
    db.insert("voltage", 20, 3.2)?;
    let points = db.query("voltage").range(10..20).collect()?;
    assert_eq!(points, [DataPoint::new(10, 3.3)]);
    db.close()
}
```

Ranges include the start and exclude the end. Timestamps are signed
integers in nanoseconds by default. A metric and its complete label set
identify one series. A query without labels reads only the unlabeled
series. Use `series` to discover label sets and `read_many` to read them.

## Batch, filter and aggregate

```rust
use tsink::{Aggregation, DataPoint, Database, Label, Result, Row};

fn main() -> Result<()> {
    let db = Database::in_memory()?;
    let room = vec![Label::new("room", "lab")];
    db.insert_batch(&[
        Row::with_labels("temperature", room.clone(), DataPoint::new(5, 20.0)),
        Row::with_labels("temperature", room.clone(), DataPoint::new(9, 22.0)),
    ])?;
    let readings = db.query("temperature").labels(&room).range(0..10);
    let mean = readings.aggregate(Aggregation::Mean)?;
    assert_eq!(mean.unwrap().value_as_f64(), Some(21.0));
    db.close()
}
```

Reads collapse identical samples. Different values at one timestamp remain
distinct in deterministic value order. Use `iter()` for a lazy, stable view
of one series or `downsample` to aggregate nonempty windows.

## Keep data and verify a backup

`Database::open(path)` synchronizes each batch by default. This example
uses Unix seconds, keeps seven days of readings, and restores a snapshot
into a new directory. It uses the repository's `tempfile` dev dependency
for a disposable directory. In an application, choose a persistent path.

```rust
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tsink::{Config, Database, Durability, TimestampPrecision};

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
    assert_eq!(copy.query("packets").latest()?.unwrap().timestamp, now);
    copy.close()?;
    Ok(())
}
```

Reopen with the original timestamp unit and reapply retention. Opening
recovers committed log records automatically. `Durability::Periodic`
can lose recent writes on a crash. `NoWal` leaves buffered writes exposed
until a successful flush, sync or close. Call `close` to handle errors.
See [durability](docs/durability.md) and [recovery](docs/recovery.md) before choosing a policy.

## Limits and performance

The synchronous API runs in one process. Clone a handle to share it
between threads. Each database directory needs exclusive ownership and
a local filesystem. Separate series reads have no shared transaction.
A deletion also hides future writes in its range for the matched series.

Linux x86-64 is the locally tested platform. CI also targets macOS and
Windows. Windows lacks the directory synchronization used on Unix.
Validate crash durability on your storage system.

In a warm Linux benchmark, collecting one million stored floating-point
samples took about 45 ms and reading the latest took about 21 µs.
These are single-machine measurements. See the [workloads, SQLite
comparison and reproduction commands](docs/performance.md).

## More

- Run `cargo run --example monitoring` or browse the [examples](examples).
- Read the [configuration guide](docs/configuration.md), [architecture](docs/architecture.md)
  and [storage format](docs/storage-format.md).
- Review [migration](docs/migration.md), [release notes](docs/release-notes.md)
  and the [engineering report](docs/engineering-report.md).
- Run the [test suite](docs/testing.md) and use `cargo doc --no-deps --open`
  for the API reference.

[MIT license](LICENSE)
