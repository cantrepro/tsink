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
  pending WAL records. Publication and recovery still require phase C.
- [ ] C. Harden WAL, segments, compaction, retention, snapshots and shutdown.
  Exercise failures, reference histories, concurrency, fuzz and soak tests.
- [ ] D. Measure ingestion, reads, maintenance and codecs. Compare like
  workloads with SQLite and verify optimizations.
- [ ] E. Complete examples, documentation, CI, package checks, release notes
  and engineering report. Review unresolved risks before recommending release.

## Baseline audit

The workspace contains the library, server and bindings. Only the root
library is needed. No optional features or standalone Rust examples exist.
Two CI workflows run on pushes, including automatic publication. The root
exports the storage trait, an async worker pool, a query language and a
doc-hidden but publicly reachable engine. Remote tiers, sharded metadata,
rollups and their counters cross startup, writes, queries, compaction,
maintenance and shutdown.

Keep the existing chunk builders and lossless codecs, interned registry,
bitmap postings, mmap-backed segment indexes, WAL, native queries,
tombstones, compactor and local directory lock. Simplify the surrounding
orchestration. The original architecture notes diverge from the actual
filenames, headers and acknowledgement path. Inspect source and bytes when
documenting the format.

Priority risks found in code review include the following.

- A failed WAL publication can return successful insertion. Replay can skip
  truncated records, and restart can modify files before validation.
- Startup can quarantine damaged segments and continue. The registry rebuild
  must distinguish an expendable index from missing primary data.
- Duplicate resolution depends on segment overlap and level. Compare results
  before and after compaction and replay.
- Restore can replace an existing directory. Snapshot copies can miss active
  writes when the log is disabled.
- Check length-driven allocations, decompression, metadata integrity, mmap
  lifetime, process locking, directory synchronization and shutdown races.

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

No baseline blocker remains. Full before/after measurements belong in the
engineering report.
