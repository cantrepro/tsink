# Configuring a database

Start with `Database::in_memory()` or `Database::open(path)`. For other
settings build a `Config`, then call `in_memory()` or `open(path)`. Keep
the configuration with the application and reapply it on every open.
Timestamp precision is recorded in the directory. Changing it requires
exporting and converting the timestamps. Reopening with a different
retention policy can permanently remove data.

## Defaults and limits

| Config method | Default | What changes |
| --- | --- | --- |
| `with_timestamp_precision` | Nanoseconds | Also accepts microseconds, milliseconds and seconds. All time arguments and downsampling intervals use this unit. |
| `with_durability` | `Sync` | Selects when disk writes return. Read the [failure guarantees](durability.md) before changing it. |
| `with_retention` | Disabled | Hides old samples, rejects expired writes and lets the engine reclaim memory or disk space. |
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

During sustained writes, background flushes can reclaim complete WAL
files as newer batches arrive. The 64 MiB rotation target applies to
each file. Total log size can exceed it while a flush is in progress
or the engine is catching up. Use `with_wal_size_limit` to bound active
log bytes.

If an encoded batch alone exceeds the WAL limit, the write returns
`WalSizeLimitExceeded` without waiting for a flush. A batch whose estimated
growth alone exceeds the memory budget likewise fails immediately with
`MemoryBudgetExceeded`. Splitting a batch changes the atomicity boundary.
If earlier writes are taking up space, admission can wait for maintenance.
An explicit `flush()` can publish buffered data and make room for a retry.

## Timestamps and expiry

Timestamps are signed 64-bit ticks. The two extremes are reserved for
open-ended query bounds. Ranges require `start < end`. They include
the start and exclude the end. A valid range with no samples returns
no points. Negative timestamps are legal.

For retention, write Unix timestamps. The cutoff is the later of wall
time and the bounded observed data timestamp, minus the retention
duration. A sample more than 15 minutes ahead of the clock becomes
eligible as soon as it is within 15 minutes, including exactly at the
boundary. Reads, writes and deletes use the same rule across restarts.
Samples hidden by deletion ranges cannot advance the data reference.
This also applies within a batch. A visible recent point can move the
cutoff for other rows in that batch. A point at the cutoff survives.
Check `stats().retention_cutoff` when diagnosing `OutOfRetention`.

Deleting a future-dated sample can lower the cutoff and make older
samples visible again. The engine reclaims samples only once they are
older than **wall time minus the retention duration**. Disk maintenance
runs in the background. In memory, writes periodically reclaim expired
samples. Admission pressure, `flush()` and `sync()` can run cleanup sooner.
An idle in-memory database has no timer. Series identities and deletion
ranges can remain allocated, and existing iterators keep their captured
data until dropped.

Expiry cannot guarantee erasure by a deadline. The [persistence
example](../examples/persistent.rs) uses the system clock in seconds.

## Write limits

Metric names are nonempty UTF-8 strings up to 65,535 bytes. A series has
up to 65,535 labels. Each name must be unique within the set, nonempty
and at most 256 bytes. Values can be empty and have a 16 KiB limit.

A batch may contain many series. Split requests larger than 1,048,576
rows or 64 MiB of accounted key and variable data. Encoded log frames
have a separate 64 MiB payload cap and a samples frame holds up to
65,535 groups. A repeated label set still counts toward the input budget
on each row.

See [working with series](queries.md) for type constraints, exact reads,
label matching, aggregation and deletion.
