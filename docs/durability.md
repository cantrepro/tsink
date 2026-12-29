# What a successful write means

For a local database, use `Durability::Sync` unless the application can
reconstruct recent samples. The table covers completed calls to `insert`,
`insert_labeled` and `insert_batch` under normal filesystem guarantees.

| Policy | Before a successful return | After a process crash |
| --- | --- | --- |
| `Sync` (default) | Write the full batch to the WAL, synchronize its data, publish a synchronized commit marker, then install the batch in memory. | Recover the batch from the published log or immutable segments. |
| `Periodic(d)` | Flush log bytes to the OS. A timer synchronizes the log and advances the durable marker even if writes stop. An append or an explicit durability boundary can also trigger synchronization. | Acknowledged writes beyond the last durable marker can disappear, even if the OS kept their bytes. |
| `NoWal` | Install the batch in memory without logging. | Buffered points can disappear. Wait for a successful explicit flush, sync or close for a disk boundary. |
| In memory | Install the batch without creating files. | The entire database disappears. |

A periodic interval is a scheduling target. I/O delays and worker
scheduling can extend the loss window. `stats().wal_sync_pending` reports
whether the published log extends beyond its durable marker. Call `sync()`
when a producer needs to wait. Flushes, snapshots and shutdown can force
synchronization earlier. To switch off logging after
an interruption, first open with `Sync` and close successfully. Opening
with `NoWal` refuses an outstanding log.

## Which call to use

- **`sync()`** waits for previously completed writes to reach the durable
  log boundary. It also retries pending deletion metadata sync. Without a
  log it runs a flush. A concurrently running write can fall on either side.
- **`flush()`** drains writers and publishes buffered samples as immutable
  segments. With retention enabled it also runs pending
  physical cleanup and checkpoints eligible identity removals. It can
  involve substantially more I/O than syncing the log.
- **`snapshot(path)`** captures a consistent, verified local copy. It
  synchronizes the WAL or flushes buffers when logging is disabled. See
  [backup and recovery](recovery.md).
- **`close()`** shuts down the shared database for all clones. Stop
  producers first. A failed flush or checkpoint keeps the directory
  locked for a retry. A final worker join error can leave the database
  closed. Dropping the last handle attempts shutdown without returning
  its errors.

In an in-memory store, `flush()` and `sync()` seal active chunks and free
partition slots. They also reclaim expired samples when retention is
enabled. These calls do not add persistence.
Snapshots require a persistent database.

## Interpreting failures

Validation and admission failures reject the batch, including bad keys,
incompatible types, expired data, excessive size or an unavailable writer
permit. Split oversized batches only when committing the pieces separately
is acceptable.

A WAL error before marker publication rolls back the staged write.
After the marker rename, a failure to sync the directory returns
`TsinkError::CommitUncertain`. The batch is visible to the running
database. Its survival across a crash is uncertain. Repair the storage
problem and retry `sync()` before treating it as durable. If interrupted,
reopen and compare the saved samples. An unacknowledged operation can have
committed. Retrying the same timestamp and **identical stored value** is
safe for query deduplication. Changing the value stores a second sample.

Rotation, masks and edits can require synchronization of earlier periodic
writes. A failure during this preparation can concern earlier writes.
Check their state before retrying the operation.

`delete`, `delete_exact`, `replace_range`, `replace_exact_range` and the
`upsert` methods pause writers and flush existing buffers before
publishing a disk edit. A successful disk
edit synchronizes its replacement segments and the decision for both
lanes even in `Periodic` and `NoWal` mode. A process interruption before
the decision leaves the original samples. After publication the next
open completes the decision. Earlier captured readers retain their views.

**If an edit returns `CommitUncertain`**, stop writes, repair the storage
problem, close and reopen the database. The handle refuses further work
when the decision needs recovery. Check the affected ranges before retrying.
Repeated deletion could remove a backfill written by another producer.

`mask` and `mask_exact` publish a separate synchronized manifest.
`mask` covers visible range matches only. A successful `mask_exact`
covers the entire requested interval, even an empty gap. Both reject
future writes into the mask. After a post-rename directory error the mask
can already be visible. Check `masked_ranges` and call `sync()` to retry
the pending metadata synchronization. A snapshot or restore can likewise
leave a published copy. Verify the destination before retrying elsewhere.

When a background durability worker fails, new operations can be refused.
Inspect the error, `stats().background_error` and
`stats().maintenance_error`. Preserve the files, correct the underlying
I/O problem and follow the [recovery procedure](recovery.md). Success
from a previous call does not imply that subsequent maintenance succeeded.

## Assumptions

Use a dedicated, locally mounted filesystem with working exclusive locks,
atomic rename and reliable file synchronization. Unix builds also sync
directory entries. Windows cannot flush directories through this path, so
the same rename persistence guarantee under power loss is unverified
there. Network filesystems, malicious file replacement, device loss and
storage that acknowledges unwritten data are outside these guarantees.
Keep independent backups.

The [tests](testing.md) kill child processes and inject individual I/O
errors. A process kill leaves the kernel, page cache and device running.
Power-cut validation is a separate deployment requirement.
