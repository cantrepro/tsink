# Backup and recovery

## Existing v1 databases

Use `Config::open_existing(path)` when a typo, missing mount or empty
directory should fail. It requires the directory, its `tsink.meta`
identity and its `.tsink.lock` file. A database initialized and closed
without any samples is valid. Missing parents, an empty directory, or
only a lock and a staged identity cannot trigger initialization.
Use `Config::open` for first use.

Both calls take the exclusive lock and validate the identity, precision,
formats and required files. **Opening is writable.** A successful open
can repair indexes, replay the WAL, finish interrupted edits and apply
retention. Restore a backup to a disposable directory before inspection.
Do not move the directory or replace its files while a handle owns it.

### Breaking changes in 1.3.0

The v1 storage format, checksums and existing masks are unchanged.
Keep the original timestamp unit and durability settings. Back up first
and close cleanly before switching binaries. Cargo requirements like
`"1.1.1"` and `"1.2.0"` can select 1.3.0 on an update even though
it breaks source compatibility. Test downstream callers before updating.

- Replace key struct literals with `MetricSeries::new(name, labels)`.
  Use `key.labels()` to borrow the canonical slice. To change labels,
  build another key. Deserialization also orders labels.
- Remove calls to `Config::with_retention_future_skew`. With retention,
  the cutoff is always wall time minus the duration. [Cleanup](configuration.md#timestamps-and-expiry)
  can retire an unmasked key and its value family even without a series limit.
- Unbounded [downsampling](queries.md#aggregation-and-windows) aligns to
  Unix epoch zero, including an explicit `i64::MIN`. A finite range start
  still sets the origin.
- `mask_exact` now excludes the whole interval on an existing key, even
  across gaps. Handle `TsinkError::SeriesNotFound` if it has neither live
  points nor a permanent mask. Use `mask` for visible range matches only.

### Earlier v1 changes

You can open a clean 1.0 directory directly in tsink 1.1. Previously recorded
deletion ranges remain permanent masks. Change callers that need that behavior to
`db.mask(&selection)` and handle `TsinkError::RangeMasked` for rejected
batches. New calls to `db.delete(&selection)` allow backfills. Verify
corrections using the [editing examples](queries.md#deletion).

To preserve rejection of older partitions at the active-head limit, set
`with_reject_late_writes(true)`. Review the [memory budgets](configuration.md#memory-and-log-space)
if admission previously depended on virtual mapping lengths.

If an edit was interrupted, reopen with tsink 1.1 to finish recovery
before using a 1.0 build. Keep the entire directory intact, including
private staging directories.

## Upgrade from 0.10.2

Opening a 0.10.2 database in tsink 1.x returns `UnsupportedFormat`.
There is no in-place upgrade. Snapshot and
restore copy a compatible database and cannot convert the old format.

Rebuild any serialized `SeriesSelection` values with the v1 API. The
`serde` feature rejects unversioned or incomplete selections. In JSON,
an explicit `null` for `metric` matches every metric and a `null` for
`range` covers all time. Verify the metric, labels and range before
applying a deletion.

For the v1 API, select a metric with `SeriesSelection::with_metric`.
Every matcher name, including `__name__`, refers to a stored label.
For [batched reads](queries.md#order-and-visibility), keep one
`Query::iter()` per series and take successive batches from it.

1. Stop writes, close the old database and keep an untouched backup.
   Use the old library on a separate copy to export the live samples.
   Preserve metric names, complete label sets, timestamp units, value
   types and distinct values at the same timestamp.
2. Decide how to represent any native histograms. For example, encode
   them as versioned bytes in your application and store them as
   `Value::Bytes`. The database treats those bytes as opaque.
3. Open a fresh directory with the original timestamp precision and
   retention disabled. Import with `insert_batch` in bounded batches.
   Call `close()` and reopen before comparing series, sample counts,
   time bounds and representative typed values against the export.
4. Account for permanent masks separately. An export of visible points
   omits exclusion rules. Use `mask_exact` to restore exclusions on
   imported keys, including gaps. Keep rules in the application for keys
   with no live points or masks. Verify backfills before switching over.
5. Reapply the intended retention, durability and resource limits on
   each open. Keep the original directory until the migration is verified.

## Make a restorable copy

1. Choose a new directory outside the live database. Reserve space for
   the copy and the segments that verification or replay may create.
2. Call `db.snapshot(&backup)`. Writers pause while the engine captures
   both data lanes, the log if enabled, deletion records and a registry
   checkpoint. They can resume while tsink validates the staged copy.
3. Keep the entire completed directory, **including the hidden
   `.tsink.lock` file**, on independent storage. Never use a live
   recursive copy as a backup.
4. Call `Database::restore(&backup, &new_path)`. The source must be closed.
   The destination must not exist, even as an empty directory. Symlinks,
   overlapping paths and unsupported entries can fail validation.
5. Open the restored directory with the original timestamp unit. For a
   recovery check, start with retention disabled so old samples do not
   expire during inspection. Compare representative series, time bounds,
   counts, values and deletions against application records. Close the
   restored handle and reapply the intended configuration for service.

Run `cargo run --example backup` for a [complete drill](../examples/backup.rs).
Restore verifies and publishes a private copy. Opening the only backup
directly can replay logs, rewrite indexes or apply retention to that backup.
Keep the last known good copy until the replacement has been checked.

## Restart after interruption

Open the original directory using its usual configuration and
`open_existing`. Check the path and mount first. Ordinary `open` on a
missing or empty directory creates a database.
Only ordinary `open` accepts a directory holding just the lock or
temporary identity from interrupted initialization. Both calls reject
an unrelated nonempty directory.
Give each database a separate directory outside the others. The root
cannot be a symlink. Relative paths and links in parent directories are resolved at
open, so a later working directory change does not redirect an open handle.

If there may be a pending WAL, use `Durability::Sync`. Opening checks the
directory identity, acquires the process lock, finishes any paired edit
after validating its staged files, verifies the inventories and mask
metadata, then validates the published log prefix and
reconciles series definitions. A successful recovery can truncate an
unpublished log tail, finish recorded retirements, discard known temporary
files and rebuild a secondary index. Complete overlapping segments are
reconciled. Exact duplicates from replay and compaction are returned once.

A batch can survive a failure before the caller receives its result.
Reconcile the last in-flight operation using stable series keys,
timestamps and values. See [durability](durability.md) for retry semantics.

## When opening fails

| Error or symptom | Action |
| --- | --- |
| `DatabaseLocked` | Stop or close the owner, or clone its handle in the same process. The file can exist after a normal close. Removing it defeats coordination. |
| `InvalidConfiguration` | Check precision, limits, retention units and the presence of a pending WAL. |
| `UnsupportedFormat` | Verify the path and writer version. Preserve all unrecognized files. |
| `Io`, `IoWithPath`, `MemoryMap` | Check available space, permissions, mounts and device health. Restore service to the storage layer before retrying. |
| `DataCorruption`, `Wal` or `Codec` | Stop writes. Preserve the entire closed directory, error text and version. Investigate a separate copy, or restore a verified backup to a fresh destination. |

Never delete a commit marker, inventory, manifest, log segment, index or
lock file to force an open. A missing committed input is evidence of a
potentially incomplete database. A backup, external source of samples or
operator investigation is required when primary data cannot be validated.

If a snapshot or restore was interrupted, the destination may already
have been published. Inspect it first. A private staging directory alone
does not establish that validation completed. Retry into a fresh path
using the original source.
