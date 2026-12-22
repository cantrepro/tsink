# Embedded release checklist

The starting point is `277e7449a1df65e2291ecb49820918f7d36ba5d6` on
`master`, version 0.10.2. Work is local to `v1`. Leave the version and
publication decision to the maintainer.

- [x] Audit the workspace and measure a baseline. Preserve clean and
  interrupted databases made with the original library for compatibility tests.
- [x] A. Remove unrelated packages, integrations and runtime dependencies.
  Removed remote storage, distributed metadata and persistent rollups. The
  retained suite passed 436 unit and 86 integration tests. All-target Clippy
  passed with warnings denied.
- [x] B. Expose the synchronous database API, simplify ownership and
  configuration, settle data semantics, guard incompatible directories.
  The retained suite passed 482 unit tests and 53 other tests. All-target
  Clippy passed with warnings denied. Ordering, duplicate and aggregation
  cases cover active, persisted and overlapping sources. The public API
  uses owned database handles, range queries and streaming iterators.
  Historical fixtures cover the final 0.10.2 layout with and without
  pending WAL records. See phase C for publication and recovery checks.
- [x] C. Harden WAL, segments, compaction, retention, snapshots and shutdown.
  The suite passed 623 tests including process interruption, I/O failures,
  compatibility and concurrency checks. A separate run covered 512 model
  histories. The opt-in soak verified 1,048,576 points after 32 reopen
  cycles with 4,096 series and 80 compactions. Recovery now rejects legacy
  commit markers in established logs and leaves lookalike files untouched.
  These checks do not simulate physical power loss.
- [x] D. Measure ingestion, reads, maintenance and codecs. Compare like
  workloads with SQLite in a separate package. Field-at-a-time XOR coding
  preserves the wire format. Readers avoid an intermediate point buffer
  and latest-point queries narrow the range when the last timestamp is
  visible. All-target Clippy and 625 ordinary tests passed. See the
  [workloads and measurement limits](performance.md).
- [x] E. Complete examples, documentation, CI, package checks, release notes
  and engineering report. All six examples ran. The unpacked crate passed
  its library tests and doctests. The [migration example](migration.md)
  ran on all seven historical fixtures. See the [engineering
  report](engineering-report.md) and [release notes](release-notes.md).
- [x] Verify directory ownership across working directory and symlink
  changes, failed recovery, incomplete legacy copies, write admission
  rollback and retention of mixed batches. Measure compression overhead
  on incompressible data. The expanded suite passed 656 ordinary tests
  and 661 with the opt-in release cases.

## Before a release candidate

- [ ] Confirm the stable CI matrix on native Linux, macOS and Windows.
  Local verification covered Linux on stable and Rust 1.89, plus a
  Windows GNU cross-check. Exercise directory operations on each platform.
- [ ] Validate power interruption on the intended storage stack. The
  current tests cover process kills and injected I/O errors.
- [ ] Review synchronized write throughput and the footprint of sparse
  series against actual deployment requirements. The [storage
  measurements](performance.md) show where the size targets were missed.

## Baseline audit

At the starting revision the workspace contained the library, server
and bindings. There were no optional features or standalone Rust examples.
Two CI workflows ran on pushes, including automatic publication. The root
exported the storage trait, an async worker pool, a query language and a
doc-hidden but publicly reachable engine. Remote tiers, sharded metadata,
rollups and their counters affected startup, writes, queries, compaction,
maintenance and shutdown.

The implementation retained the chunk builders and lossless codecs,
interned registry, bitmap postings, mmap-backed segment indexes, WAL,
native queries, tombstones, compactor and local directory lock. The
original architecture notes diverged from the filenames, headers and
acknowledgement path. The [format guide](storage-format.md) describes
the current files.

The original review identified these risks for phase C.

- A failed WAL publication could return successful insertion. Replay could
  skip truncated records, and restart could modify files before validation.
- Startup could quarantine damaged segments and continue. Rebuilding the
  registry required distinguishing derived indexes from primary data.
- Duplicate resolution depended on segment overlap and level.
- Restore could replace an existing directory. Snapshot copies could
  miss active writes when the log was disabled.
- Length-driven allocations, decompression, metadata integrity, mmap
  lifetime, process locking, directory synchronization and shutdown races
  all required review.

On x86-64 Linux with rustc 1.100.1 and the original lockfile, the library
passed 719 tests including 513 unit tests. The workspace run failed 32 server
tests on denied socket binds. Rerunning that binary with loopback access
passed 476 tests with one ignored. Workspace Clippy with warnings denied and
library rustdoc passed, with two redundant-homepage Cargo manifest warnings.
Rustdoc coverage was 8.8% with zero examples. The library had 19 direct
normal dependencies and 56 total dependencies on this target. The release
build of a minimal open/insert/select/close example took 74 seconds with a
fresh target. The original workload bench with 1,000 series, 10,000 warmup,
100,000 measured points, 4,096 rows per batch, 100 ms settling and three
runs reported 1.479 median and 1.485 p95 bytes per point, missing its targets.
The benchmark itself warns that this scale is below its million-series goal.
