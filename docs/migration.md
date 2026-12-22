# Moving a local database to the 1.0 API

The development checkout still carries the package version 0.10.2.
Choose binaries by source revision until a release is cut. Do not point
the published 0.10.2 library at a directory written by this branch.

## Check the source

A current directory has a versioned `tsink.meta`. Open it with the
original timestamp precision. Opening a recognized, unmarked pre-1.0
database returns `MigrationRequired`. Conversion always uses a new path.

| Historical writer tested | Local data exercised |
| --- | --- |
| 0.8.1 | TSM2 v1 segments and delta postings, clean and interrupted |
| 0.9.0 | TSM2 v2 segments and pair postings, clean and interrupted |
| 0.10.2 | Typed series, compressed indexes, pending WAL records and a separate deletion fixture |

These are [actual fixtures](../tests/fixtures/README.md), not a guarantee
for all earlier releases or layouts. Tests compare the recovered values,
label sets, signed and unsigned extremes and deletions, then append data
and reopen. Unknown and incomplete layouts must be investigated with the
original writer. A single partition, remote data, or an index copied
without its primary files is insufficient.

The 0.10 catalog can list segments that are absent from an incomplete
copy. Migration stops if a listed segment is missing, even if another
lane is intact. A stale catalog after an interrupted retirement can have
the same symptom. Migration also stops when legacy deletion shards remain
without their manifest. In either case, check a separate copy with the
historical writer or recover a complete backup. Removing the catalog or
shards to force conversion can hide evidence of missing or deleted data.

**Check float representations when they matter.** The 0.10.2 writer
could encode a chunk containing both signs of zero as a run of its first
value. Distinct NaN payloads could also collapse. In a two-point check,
the old reader returned two positive zeros for `[+0.0, -0.0]` after
reopening. Migration preserved those two stored zeros. The new writer
keeps both signs and the original NaN payloads. Compare `f64::to_bits()`
with independent input records if these distinctions affect your
application. Conversion cannot reconstruct bits lost by a previous writer.

## Upgrade offline

1. Stop the old application. Retain a complete independent backup,
   including logs, hidden files and deletion metadata. Determine the old
   timestamp unit from the application. Legacy files do not encode it.
2. Record expected series, counts, time bounds and representative samples
   using the historical version on a separate copy. Include recently
   acknowledged samples and previously deleted ranges.
3. Pick an unused sibling path and allow space for another full copy.
   Run the following in an application built against this checkout.
   Replace the paths and unit with the actual values.

```rust
use tsink::{Config, Database, Result, SeriesSelection, TimestampPrecision};

fn main() -> Result<()> {
    let unit = TimestampPrecision::Milliseconds;
    Database::migrate("data-v0", "data-v1", unit)?;
    let db = Config::new().with_timestamp_precision(unit).open("data-v1")?;
    let live = db.series(&SeriesSelection::new())?;
    for series in live {
        let mut count = 0_u64;
        for point in db.query(&series.name).labels(&series.labels).iter()? {
            point?;
            count += 1;
        }
        println!("{} {:?} {count}", series.name, series.labels);
    }
    db.close()
}
```

4. Compare the new data with the recorded expectations before enabling
   retention or directing writes to the new database. Exact repeated
   samples now appear once, and different values at a timestamp survive
   in deterministic order. Check these cases explicitly.
5. Close, reopen and check important reads. Switch the application to
   the new path and reapply resource, retention and durability settings.
   Keep the old backup until the new installation has been validated.

Migration takes the legacy lock when present, copies and byte-compares the
source files, upgrades historical metadata and postings only on the
staged copy, then opens that copy and iterates the visible data. Successful
validation precedes publication. Validation cannot recover data missing
from the original or deduce the right time unit. On failure preserve the
source, investigate the reported file and retry into a fresh path. Rolling
back to the old copy loses any later writes unless separately reconciled.

## Change application calls

| Previous API | Embedded API |
| --- | --- |
| `StorageBuilder::new().build()` | `Database::in_memory()` |
| `with_data_path(path).build()` | `Database::open(path)` or `Config::new().open(path)` |
| `Arc<dyn Storage>` | Clone a `Database`. A close affects every clone. |
| `insert_rows(rows)` | `insert_batch(rows)`, `insert` or `insert_labeled` |
| `insert_rows_with_result` | Choose `Durability` on open. Call `sync()` for a durability boundary. |
| `select(metric, labels, a, b)` | `query(metric).labels(labels).range(a..b).collect()` |
| `select_into`, `select_with_options` | Use `collect_into`, `iter`, `offset`, `limit`, `aggregate` or `downsample` on the query. |
| `select_many`, `select_all` | `read_many`, `read_metric` |
| `list_metrics`, `select_series` | `series(&SeriesSelection::new())` or a restricted selection |
| `scan_series_rows` | `scan(&series, a..b, offset, limit)` |
| `delete_series`, `with_time_range(a, b)` | `delete(&selection)`, `with_range(a..b)` |
| `with_memory_limit` | `with_memory_budget` charges an estimated footprint, including mapped bytes. |
| `WalSyncMode::PerAppend`, `Periodic(d)`, WAL disabled | `Durability::Sync`, `Periodic(d)`, `NoWal` |
| `snapshot`, `StorageBuilder::restore_from_snapshot` | `snapshot`, `Database::restore`, both with new destinations |
| `observability_snapshot` | `stats()` returns local estimates and recent worker errors. |

The async worker pool, public engine internals, PromQL, persistent rollups,
server, distributed and remote operations, bindings and per-integration
configuration have no equivalent here. Use the historical 0.10.2 tree
for those applications during transition. Applications can implement
custom reductions over `iter()`. Recovery rejects broken committed inputs.
There is no permissive replay mode.

## Intended 1.x compatibility

- Preserve the documented public Rust API within 1.x under Cargo SemVer.
  Use a fallback when matching non-exhaustive enums. Internal modules,
  debug text and error display strings are implementation details.
- Maintain read compatibility with earlier 1.x directories or provide a
  verified copy migration before requiring a new format. Older binaries
  may reject newer files. In-place downgrade is unsupported.
- Keep configuration units, defaults, write acknowledgement, ordering
  and range semantics stable. Document changes to limits, resource
  estimates and minimum Rust version in release notes.
- Match `TsinkError` variants for recovery decisions. Additional variants
  may be introduced. The embedded crate currently has no optional Cargo
  features. Any future optional feature should preserve the default build
  and document its compatibility and storage implications.
