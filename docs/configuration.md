# Configuration and data semantics

Start with `Database::in_memory()` or `Database::open(path)`. For other
settings build a `Config`, then call `in_memory()` or `open(path)`. Keep
the configuration with the application and reapply it on every open.
Timestamp precision is recorded in the directory. Changing it requires
exporting and converting the timestamps. Reopening with a different
retention policy can permanently remove data.

## Choosing limits

| Config method | Default | What changes |
| --- | --- | --- |
| `with_timestamp_precision` | Nanoseconds | Also accepts microseconds, milliseconds and seconds. All time arguments and downsampling intervals use this unit. |
| `with_durability` | `Sync` | Selects when disk writes return. Read the [failure guarantees](durability.md) before changing it. |
| `with_retention` | Disabled | Hides old samples, rejects expired writes and lets disk maintenance reclaim space. |
| `with_chunk_points` | 2,048 | Accepts 1 through 65,535. Smaller chunks trade more index entries for less decoding on narrow reads. |
| `with_partition_duration` | One hour | Sets the width of time partitions, aligned to zero. |
| `with_max_active_partition_heads_per_series` | 8 | Bounds open builders for out-of-order writes. Must be positive. |
| `with_max_writers` | Available parallelism, at least one | Bounds concurrent write permits. Zero resets the default. Log appends still serialize. |
| `with_write_timeout` | 30 seconds | Bounds waiting for admission. A running operation can take longer. |
| `with_memory_budget` | Unlimited | Sets an approximate admission budget in bytes. |
| `with_cardinality_limit` | Unlimited | Bounds distinct series identities. Hidden series can still consume an identity. |
| `with_wal_size_limit` | Unlimited | Limits active log bytes including repeated series definitions and frame overhead. |

All duration settings use `std::time::Duration`. Retention and partition
durations truncate to whole database ticks and must fit in
`1..=i64::MAX` ticks. A periodic sync interval must be positive.
Invalid settings fail when building the database.

Allow room for each open time partition per series. At the limit, moving
forward seals the oldest open builder. A late write requiring an older
partition can fail with `LateWritePartitionFanoutExceeded`. Group backfills
by time, increase the width, or allow more simultaneous partitions.

The memory budget charges active and sealed chunks, registry and index
state, tombstones and the **full length** of mapped files. A large
database can open for reads but have no write headroom. Concurrent
writers can overshoot the estimate. Query vectors, retained iterators,
temporary buffers, allocator overhead and other application memory also
need space. Use `stats().memory_bytes`, `mapped_bytes` and `wal_bytes`
alongside OS measurements. Disk usage also includes indexes, checkpoints,
temporary outputs and compaction inputs.

If an encoded batch alone exceeds the WAL limit, the write returns
`WalSizeLimitExceeded` without waiting for a flush. A batch whose estimated
growth alone exceeds the memory budget likewise fails immediately with
`MemoryBudgetExceeded`. Splitting a batch changes the atomicity boundary.
If earlier writes are taking up space, admission can wait for maintenance.
An explicit `flush()` can publish buffered data and make room for a retry.

## Timestamps and expiry

Timestamps are signed 64-bit ticks. The two extremes are reserved for
open-ended query bounds. Ranges must have `start < end` and include
`start` only at the lower boundary. A valid range with no samples returns
no points. Negative timestamps are legal.

For retention, write Unix timestamps. The cutoff is the later of wall
time and the bounded observed data timestamp, minus the retention
duration. Observations more than 15 minutes ahead of the clock and
samples hidden by deletion ranges cannot advance the data reference.
This also applies within a batch. A visible recent point can move the
cutoff for other rows in that batch. A point at the cutoff survives.
Check `stats().retention_cutoff` when diagnosing
`OutOfRetention`. Physical reclamation can lag visibility. Expiry is
unsuitable for guaranteeing erasure by a deadline. The [persistence
example](../examples/persistent.rs) uses the system clock in seconds.

## Series, batches and order

Metric names are nonempty UTF-8 strings up to 65,535 bytes. A series
has up to 65,535 labels with unique nonempty names (256 bytes each) and
possibly empty values (16 KiB each). Order does not matter. An exact
query needs the complete set. For discovery or deletion, `SeriesSelection`
intersects its predicates. Matchers treat missing labels as empty, use
`__name__` for the metric, and anchor regexes to the entire value.

One series stores floats, signed integers, unsigned integers, booleans,
binary/text values or native histograms. Bytes and strings can coexist
and keep distinct tags. Other changes of family fail. A batch may contain
many series. Split requests larger than 1,048,576 rows or 64 MiB of
accounted key and variable data. Encoded log frames have a separate
64 MiB payload cap and a samples frame holds up to 65,535 groups.
A repeated label set still counts toward the input budget on each row.

Queries sort by timestamp and then by stored value. A repeated timestamp
and identical representation appear once. Two distinct values survive,
including both signs of zero and distinct NaN payloads. Float order uses
`f64::total_cmp`. Public equality coalesces zeros and NaNs, so compare
bits when checking exact preservation. `latest()` selects the last sample
in storage order, independent of insertion order. A valid range with
no matches yields an empty collection and `None` from `latest()`.
An empty or reversed range returns `InvalidTimeRange`.

## Reductions

- `First` and `Last` preserve values, including NaNs. Other reductions
  skip NaNs. An all-NaN selection gives zero for `Count` and no point for
  numeric reductions. A selection with no samples gives no point.
- Positive and negative infinity are accepted, ordered and counted.
  Floating-point arithmetic can return infinity or NaN. For instance,
  the mean of both infinities is NaN.
- `Min` and `Max` retain the winning sample. Numeric `Sum` and `Range`
  preserve integer types and report overflow. Float-valued reductions
  require lossless conversion of integer inputs. Variance and standard
  deviation use the population divisor. Median buffers the window.
- `downsample(interval, aggregation)` anchors windows at the range start,
  skips empty windows and uses each window's lower bound as its output
  timestamp. Set an explicit range for predictable alignment. Offset and
  limit apply to results after reduction.

See [labeled monitoring](../examples/monitoring.rs) and [integer
prices](../examples/market_data.rs) for complete queries.
