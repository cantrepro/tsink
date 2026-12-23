# What a successful write means

For a local database, use `Durability::Sync` unless the application can
reconstruct recent samples. The table covers completed calls to `insert`,
`insert_labeled` and `insert_batch` under normal filesystem guarantees.

| Policy | Before a successful return | After a process crash |
| --- | --- | --- |
| `Sync` (default) | Write the full batch to the WAL, synchronize its data, publish a synchronized commit marker, then install the batch in memory. | Recover the batch from the published log or immutable segments. |
| `Periodic(d)` | Flush log bytes to the OS. Synchronize and advance the durable marker on the first append after the interval elapses or on an explicit durability boundary. | Acknowledged writes beyond the last durable marker can disappear, even if the OS kept their bytes. |
| `NoWal` | Install the batch in memory without logging. | Buffered points can disappear. Wait for a successful explicit flush, sync or close for a disk boundary. |
| In memory | Install the batch without creating files. | The entire database disappears. |

Periodic synchronization is driven by writes. There is no idle timer and
the interval is **not** a maximum loss window. Flushes, snapshots and
shutdown can force synchronization earlier. To switch off logging after
an interruption, first open with `Sync` and close successfully. Opening
with `NoWal` refuses an outstanding log.

## Which call to use

- **`sync()`** waits for previously completed writes to reach the durable
  log boundary. It also retries pending deletion metadata sync. Without a
  log it runs a flush. A concurrently running write can fall on either side.
- **`flush()`** drains writers and publishes buffered samples as immutable
  segments. It can involve substantially more I/O than syncing the log.
- **`snapshot(path)`** captures a consistent, verified local copy. It
  synchronizes the WAL or flushes buffers when logging is disabled. See
  [backup and recovery](recovery.md).
- **`close()`** shuts down the shared database for all clones. Stop
  producers first. A failed flush or checkpoint keeps the directory
  locked for a retry. A final worker join error can leave the database
  closed. Dropping the last handle attempts shutdown without returning
  its errors.

In an in-memory store, `flush()` and `sync()` reclaim expired samples
when retention is enabled. These calls do not add persistence.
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

Rotation and deletion can require a sync of earlier periodic writes.
If this fails before the current operation starts, the error concerns
those earlier writes. After repairing the problem, call `sync()` and
issue the attempted insert or delete again.

A deletion publishes a separate synchronized manifest for the selected
series, including when sample logging is disabled. Its ranges also hide
later writes for those series. A post-rename directory error can likewise
leave a deletion, snapshot or restore visible. For a copy, inspect and
verify the destination before retrying in another fresh directory.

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
