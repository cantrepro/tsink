# tsink 1.0 development notes

**Unreleased.** This is a breaking change from 0.10.2. The checkout still
uses that package version. Identify builds by their source revision while
testing and keep the original database and binary together for rollback.

## Before upgrading

1. Check the [migration guide](migration.md) for the old API calls and
   local formats that have been tested. Applications using the server,
   bindings, distributed or remote storage, PromQL, protocol adapters,
   persistent rollups or async pool need a separate transition plan.
2. Stop the old writer, back up the entire directory and record its
   timestamp unit. Use `Database::migrate` with that unit and an unused
   destination. Verify counts, labels, values, ranges and deletions
   before enabling retention on the new copy. If signed zeros or NaN
   payloads matter, check the original inputs. The 0.10.2 constant-value
   encoder could discard these distinctions. Migration rejects a missing
   segment named in the old catalog and deletion shards without a manifest.
   Recover a complete backup before retrying.
3. Port the application to `Database`, `Config` and `Query`. The synchronous
   library requires Rust 1.89 and a C toolchain for Zstandard. Clone a
   handle to share it across threads. Call `close()` once, after writers
   have stopped, and handle errors.

## Behavior to check in applications

- **Writes.** Insert typed samples individually or with `insert_batch`.
  A failed validation rejects the entire batch. Series use the complete
  label set, with unique label names and one value family per series.
  Timestamps are signed ticks, with the two extremes reserved for bounds.
  The default is nanoseconds. Other units must match on reopen.
- **Reads.** Ranges are half-open. Identical samples collapse across
  retries, log replay and compaction. Distinct values at one timestamp
  survive in value order. Use `iter()` for a stable single-series view,
  `latest()` for its last sample and `series()` for label discovery.
  Integer reductions report overflow. Review [ordering, NaNs and
  reductions](configuration.md) before comparing aggregate results.
- **Retention and deletes.** Retention defaults to off. A deletion creates
  a persistent range on each matching series that also hides subsequent
  samples written into that range. Physical reclamation can be deferred.
- **Persistence.** Disk databases synchronize writes by default. A
  `CommitUncertain` result can mean that the write is visible while its
  durability is unresolved. A periodic interval is checked on append.
  `NoWal` leaves buffered writes vulnerable to interruption. Read the
  [acknowledgement and retry rules](durability.md).
- **Recovery.** Unknown layouts, incompatible metadata and damaged
  committed inputs can prevent opening. Recovery verifies the published
  log boundary and segment inventories. It can rebuild derived indexes
  from verified inputs. Use a separate directory for each database. The
  root cannot be a symlink. Snapshots and restores require fresh destinations.
  See the [backup drill and error guide](recovery.md).

## Evaluation limits

High-cardinality data can use substantial memory even when each series
has very few samples. The configurable memory budget is an admission
estimate. Size the process and filesystem for compaction and retained
readers. Test on the deployment filesystem, especially on Windows where
directory synchronization differs from Unix.

See the [measurements](performance.md), [verification steps](testing.md)
and [engineering assessment](engineering-report.md) for remaining release
work.
