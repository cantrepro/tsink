# Configuring a database

Start with `Database::in_memory()` or `Database::open(path)`. For other
settings build a `Config`, then call `in_memory()`, `open(path)` or
[`open_existing(path)`](recovery.md#existing-v1-databases). Keep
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
| `with_retention_future_skew` | Zero | Optionally let visible future samples within this allowance advance the cutoff. |
| `with_chunk_points` | 2,048 | Accepts 1 through 65,535. Smaller chunks trade more index entries for less decoding on narrow reads. |
| `with_partition_duration` | One hour | Sets the width of time partitions, aligned to zero. |
| `with_max_active_partition_heads_per_series` | 8 | Bounds open builders for out-of-order writes. Must be positive. |
| `with_reject_late_writes` | `false` | Set to `true` for the earlier behavior of rejecting writes older than all open partitions at the head limit. |
| `with_max_writers` | Available parallelism, at least one | Bounds concurrent write permits. Zero resets the default. Log appends still serialize. |
| `with_write_timeout` | 30 seconds | Bounds waiting for admission. A running operation can take longer. |
| `with_memory_budget` | Unlimited | Sets an approximate admission budget in bytes. |
| `with_query_memory_budget` | Unlimited | Limits estimated bytes shared by simultaneous point reads and iterators. |
| `with_cardinality_limit` | Unlimited | Bounds allocated identities. With a finite limit, physical expiry can free slots. Permanent masks keep theirs. |
| `with_wal_size_limit` | Unlimited | Limits active log bytes including repeated series definitions and frame overhead. |

All duration settings use `std::time::Duration`. Retention and partition
durations truncate to whole database ticks and must fit in
`1..=i64::MAX` ticks. A periodic sync interval must be positive.
Invalid settings fail when building the database.

At the head limit the engine seals the oldest active partition to make
room for a new one, including during reverse-order imports. Sealed chunks
remain readable. Grouping historical samples by time can reduce the number
of small chunks and later compaction work. Enable `with_reject_late_writes(true)`
to receive `LateWritePartitionFanoutExceeded` for a new partition older
than every open head when all slots are occupied. This option applies to
ordinary inserts. An explicit `flush()` seals active chunks and frees the
heads both in memory and on disk.

## Memory and log space

`with_memory_budget` controls write admission. `stats().memory_bytes`
combines active and sealed data (`buffer_bytes`), registry, indexes, caches
and masks (`index_bytes`), and Windows segment buffers (`owned_segment_bytes`).
On platforms using memory mapping, `mapped_bytes` reports the virtual
length of mapped files separately. The OS controls resident pages.
Writers reserve estimated growth during admission and recheck encoded
buffer growth before publication. `reserved_write_bytes` tracks outstanding
reservations, which may overlap allocations already reflected in the total.
Edits check replacement data and the estimated net change in segment
indexes before publication.
On disk, preparation may have already flushed earlier batches. Deletion
can release a series even when there is no budget for new writes.

`with_query_memory_budget` is an independent estimate across concurrent
point reads, including iterators held by callers. It charges captured
inputs, decoding buffers, overlapping runs, median windows and result
vectors during collection. A shared input can be charged to several
readers. The engine applies the captured retention cutoff and skips
fully masked ranges before reserving space for the matching inputs.
A partially visible encoded chunk can still require room for a full decode.
When the selection and sample ranges differ, `read_selection` may need
to keep inputs for both ranges until it has verified membership. It
releases those membership checks before collecting the result points.
If the pool is full, reads return `QueryMemoryBudgetExceeded`. A streaming
iterator can report the error mid-read. Drop unused iterators, reduce
concurrency or read a smaller range before retrying. `query_memory_bytes`
reports current reservations when this option is enabled.

Allow extra headroom for temporary work during ingestion, editing and
maintenance, allocator overhead, metadata searches, cache growth, retained
file references and results owned by callers. Limits are estimates.
Compare the counters with process and OS measurements. A database whose
indexes exceed the storage budget can still open for reads. `wal_bytes`
tracks active log records. Total disk usage also includes indexes,
checkpoints, temporary outputs and compaction inputs.

During sustained writes, background flushes can reclaim complete WAL
files as newer batches arrive. The 64 MiB rotation target applies to
each file. Total log size can exceed it while a flush is in progress
or the engine is catching up. Use `with_wal_size_limit` to bound active
log bytes.

If an encoded batch alone exceeds the WAL limit, the write returns
`WalSizeLimitExceeded` without waiting for a flush. A batch whose estimated
growth alone exceeds the memory budget likewise fails immediately with
`MemoryBudgetExceeded`. The estimate includes new series keys as well as
the samples. Splitting a batch changes the atomicity boundary.
If earlier writes are taking up space, admission can wait for maintenance.
An explicit `flush()` can publish buffered data and make room for a retry.

## Timestamps and expiry

Timestamps are signed 64-bit ticks. The two extremes are reserved for
open-ended query bounds. Ranges require `start < end`. They include
the start and exclude the end. A valid range with no samples returns
no points. Negative timestamps are legal.

For retention, write Unix timestamps. The default cutoff is **wall time
minus the retention duration**. A point exactly at the cutoff survives.
A future-dated reading cannot expire an older reading on another sensor.
Check `stats().retention_cutoff` when diagnosing `OutOfRetention`.

To restore the previous policy, set
`with_retention_future_skew(Duration::from_secs(900))`. With a nonzero
allowance the reference is the later of wall time and the latest visible
timestamp at or before wall time plus the allowance. This includes new
points in the same batch. A future point can become eligible as time
advances. Removing or masking it can make older samples visible again.

Physical cleanup always uses wall time minus the duration. Disk maintenance
runs in the background. In memory, writes periodically reclaim expired
samples. Admission pressure, `flush()` and `sync()` can run cleanup sooner.
An idle in-memory database has no timer. Existing iterators retain captured
data until dropped.

With **a finite cardinality limit**, an expired series frees its slot
after the last stored point disappears and the engine can safely retire
the identity. A partially live series, temporary hiding by clock skew,
a pending writer, a replayable log or a permanent mask can delay or prevent
release. `stats().series` counts allocated identities, including invisible
ones. A later write after release starts a fresh identity and can use a
different value family.

If a write returns `CardinalityLimitExceeded`, let other writers finish,
call `flush()` to run cleanup, check the count and retry when space is
available. On disk this can wait for retention work, retire the WAL and
write a registry checkpoint. A logged `sync()` alone only synchronizes
the log and pending mask metadata. Cleanup errors can leave capacity
occupied. Resolve the error and retry the flush.

Unlimited cardinality preserves the 1.1 behavior. Expiry can leave the
identity and its value family registered until reopen. Applications
rotating through many distinct labels should set a finite limit.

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
