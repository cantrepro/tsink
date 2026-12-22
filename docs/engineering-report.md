# tsink 1.0 engineering report

**Ready for further pre-release testing.** The embedded engine passed the
Linux correctness and packaging checks below. Native macOS and Windows
test results and power-interruption tests on deployment storage remain
open. Synchronized writes and sparse series also warrant workload-specific
evaluation. This checkout still identifies itself as 0.10.2. No release
has been published from this work.

## Scope

The v1 branch removed the server, protocol adapters, distributed routing,
remote tiers, bindings, PromQL, persistent rollups, async pool and
deployment workflows. It retained the typed data model, lossless codecs,
chunk builders, series registry, bitmap indexes, WAL, immutable segments,
native reductions, deletion ranges, compaction and local snapshots.

The synchronous `Database` handle replaces the public storage trait and
engine internals. `Config` sets resource and durability policy. `Query`
reads a half-open range of signed timestamps. Identical retries collapse,
while distinct stored values at the same timestamp survive in value
order. Invalid input rejects the batch. A persisted time unit must match
on reopen. See the [release notes](release-notes.md) for behavioral changes.

## Before and after

The comparison spans the **whole v1 effort** from the 0.10.2 tree at
`277e7449` through this development checkout on x86-64 Linux. Source
counts and test totals include the final fixes. Build timings, binary
size and idle samples come from the earlier paired v1 measurements
with rustc 1.100.1.

| Metric | Before | After | Change |
| --- | ---: | ---: | ---: |
| Production Rust code lines | 45,077 | 28,313 | −16,764 |
| Test Rust code lines | 32,330 | 28,545 | −3,785 |
| Workspace crates | 3 | 1 | −2 |
| Direct normal dependencies | 19 | 12 | −7 |
| Additional transitive normal dependencies | 37 | 25 | −12 |
| Public API items | 247 | 96 | −151 |
| Clean release build of a minimal example | 59.64 s | 39.59 s | −20.05 s |
| Minimal release binary, bytes | 6,162,728 | 3,293,832 | −2,868,896 |
| Idle resident memory, KiB | 6,616 | 4,884 | −1,732 |
| Threads including the caller | 5 | 4 | −1 |
| Rustdoc coverage | 8.8% | 100% | +91.2 pp |
| Root crate tests passed by default | 719 | 656 | −63 |

- `cloc` 2.10 counted Rust code in the root `src` and `tests` with
  duplicate detection disabled. Test, fixture and test-hook files count
  as tests. Inline tests count with their containing file. This excludes
  the removed workspace members, benches and examples. The decrease in
  tests spans the removal of old features. The retained suite grew from
  620 passing cases at the scope change to 656.
- `cargo tree -p tsink --edges normal` counted unique non-root packages
  for this host. The current graph has no duplicate normal dependency
  versions. Error handling and locks use thiserror and parking_lot.
  The file formats require CRC32, xxHash, Serde, JSON and Zstandard.
  Indexes use memmap2 and Roaring. Regex matching and literal planning
  use regex and regex-syntax. Tracing uses only its standard library
  feature. The SQLite comparison has its own manifest and lockfile.
- Rustdoc JSON counts locally defined public functions, methods, structs,
  enums, traits, type aliases and constants under `src`. Rustdoc measures
  coverage separately. All 171 eligible items have documentation. The
  suite runs 16 doctests.
- Each minimal release example opened a new disk database, paused for
  300 ms, inserted one float, read it back and closed. Idle RSS is the
  median of five fresh processes sampled from Linux `/proc` during the
  pause. The builds ran sequentially on ext4, baseline first, with
  cached dependencies and `cargo build --locked --offline -p tsink`
  targeting the example. Each clean time is one wall-clock measurement
  with an empty target for that profile. Development builds took 14.30 s
  before and 9.95 s after. Touching `src/lib.rs` and rebuilding took
  0.99 s and 0.62 s.

## Correctness and verification

The original audit found ambiguous write acknowledgements, permissive
replay, inconsistent handling of duplicates across generations and
unsafe replacement of restore destinations. The engine now reports
uncertainty after a failed post-rename sync, verifies committed input,
uses one merge order and requires a fresh destination for copies.

During the final recovery review, an older checksummed WAL marker could
roll an established current log back to a shorter prefix. Names with a
leading plus sign or uppercase digits could also be mistaken for log
files and removed. Current logs now require the current marker and the
writer's canonical filenames. Regression tests compare file contents
before and after rejection. A separate test race came from opening
another log writer while a flush could retire the file. The recovery
fixture now captures records through the owner with workers stopped.
The three affected tests passed 100 repetitions each.

A batch larger than the entire WAL limit held a writer permit for the
full timeout. A 4,205-byte batch with a 128-byte limit waited 30 seconds.
The engine now rejects an impossible fit as soon as the encoded size is
known. The same packaged-library check returned the error in 0.28 ms.
The tests cover zero backpressure delays, rollback of reserved
identities, a smaller retry, an exact fit and close during a recoverable
shortage.

Changing the working directory after a relative open could redirect
later WAL metadata writes away from the locked directory. Open now
resolves the parent path once and rejects root symlinks, including
paths with trailing separators. The engine refuses to create a database
inside one with a current format marker. Startup validates deletion metadata
before log trimming and index repair. It defers removal of retired
inputs until both lanes and replay have succeeded. Tests preserve and
compare file bytes across failed opens and then retry after repair.

A batch whose growth alone exceeded the memory budget previously waited
for relief and could leave unused strings charged after rejection. The
engine now rejects that case without waiting. Rollback frees unused
dictionary suffixes and their obsolete label caches. Earlier strings can
remain charged to preserve IDs held by concurrent writers. Admission also
ignores deleted samples when computing the retention cutoff for a batch,
matching visibility after WAL replay.

- With default `Sync`, a successful write has a synchronized published
  boundary. Recovery validates the committed prefix and required
  segments. `Periodic` can lose writes after its last boundary, including
  during idle time. `NoWal` needs a successful flush, sync or close for
  disk persistence. See the [durability contract](durability.md).
- A process lock protects an open directory. A single-series iterator
  keeps its original view through compaction and close. Successive reads
  across series can see intervening writes. A snapshot supplies a common
  view. Concurrent tests exercise admission, publication and shutdown.
- The [test suite](testing.md) passed 44 process-kill scenarios and
  injected short writes, full storage, sync and rename failures. Four
  groups of 2,048 reference histories passed with seeds 2432378,
  3432141, 2048064 and 3560213. Three release runs of 8,192 histories
  each used 131071, 2147483647 and 4294967297. A further 4,096 release
  histories used seed 20261222. These runs check ordered reads, retries,
  deletions, retention and reopening. All 70 deterministic segment
  corruption cases rejected the damaged files without rewriting them.
- A release soak verified all 8,388,608 points in 8,192 series after
  128 cycles and 320 compactions. After dropping handles, Linux reported
  four file descriptors throughout and 60,164–395,548 KiB RSS. No
  database descriptor or staging file leaked in the checks. Retained
  history grew throughout, so this run cannot establish a memory bound.
- A separate fixed-window test wrote 4,194,304 points to 2,048 series
  across 256 cycles and 640 compactions. Reopening without retention
  returned exactly the last 32 points per series. Median RSS after
  dropping handles was 33,842 KiB in cycles 9–40 and 34,952 KiB in the
  last 32 cycles. File descriptors remained at four.
- Linux passed stable and Rust 1.89 checks and tests, formatting,
  all-target Clippy with warnings denied, rustdoc and all six examples.
  The normal suite passed 559 library tests, 81 integration tests and
  16 doctests, including separate runs restricted to one logical CPU
  and with a symlinked temporary directory. With the five opt-in cases
  enabled, all 661 tests passed in release mode.
  Cargo verified the 179-file package. The unpacked copy passed its
  559 ordinary library tests, 16 doctests and six examples.
- Miri passed 25 selected codec, block, index, registry rollback and
  owned-buffer tests. Native tests cover Unix mapping and Zstandard
  calls. A four-writer benchmark on a disposable database with a read-only
  segment directory surfaced the failed flush and its path, and exited
  unsuccessfully as expected. The harness joins all writers before
  discarding the database.
- In three packaged-library trials, rejecting 512 samples of 1 MiB each
  under a 512 KiB budget left the initial 128-byte estimate unchanged.
  A small retry succeeded. In each trial eight disk writers interleaved
  8,192 rejected mixed-type batches with 1,024 valid new series. Only
  the valid series appeared in reads, the snapshot and the reopened store.
- An external application linked against the packaged library hit Linux
  file-size limits of 400,000, 1,048,576 and 4,194,304 bytes after 2, 7
  and 29 synchronized batches. A fourth trial wrote 1,024 batches across
  three WAL files. After killing each writer, two successive opens saw
  every acknowledged 128-row batch and no partial batch. Retrying the
  last batch, appending one more and restoring a snapshot preserved all
  values. These tests used counters and 2 KiB binary samples.

## Performance

On an Intel Core 7 240H with 31 GiB of RAM, the same Criterion fixture
at `8219458` and in the current tree measured a million-float read at
88.3 and 44.8 ms. Latest-point time fell from 158 to 20.6 µs. Reads of
64 series moved from 443 to 453 µs. The main changes were field-wise XOR
coding, removal of a temporary point vector and decoding only the latest
timestamp's ties when visible. An independent bit-by-bit reference checks
every field width and alignment.

The segment writer now checks size before copying Zstandard output.
With 8 MiB of high-entropy input, median peak RSS growth during the first
encode fell from 16,548 to 8,520 KiB and throughput rose from 5,557 to
7,841 MiB/s across eight paired runs. A half-padded input retained the
same compressed size and similar throughput. The stored format is unchanged.

Growing blocks on demand, borrowing series keys and keeping single label
IDs inline helped a million-series run fit a 14 GiB address-space limit.
Earlier it needed a larger limit and peaked at 13.11 GiB RSS. Two later
runs peaked at 7.85 and 8.35 GiB. At 2.25 rows per series the files
still used 63–71 bytes per accepted row. Tiny chunks and metadata dominate.

With 40.96 million rows and 10,000 initial series, three disk-backed
runs met both size targets at 0.693 median and 0.723 p95 bytes per row
after close. Live files reached 5.16 GiB during ingestion, mostly WAL.

Four alternating trials compared identical 1,024-row signed-counter
batches. Memory throughput was 2.90 million points/s for tsink and
1.60 million for SQLite. With synchronized writes on ext4, tsink reached
397,000 points/s against SQLite WAL with FULL synchronization at 495,000.
After the recovery and admission changes a repeat showed the same
ordering, with synchronized rates of 429,000 and 528,000 points/s.
The [performance report](performance.md) gives the workloads, cache
conditions, latency distributions, limitations and reproduction commands.

## Compatibility and remaining work

Port callers from `StorageBuilder` and `Storage` using the [API mapping
and migration procedure](migration.md). Keep the historical 0.10.2
tree for removed integrations. Back up the stopped writer, determine
the original time unit, run `Database::migrate` to an unused path, then
compare data and deletions before switching. The packaged crate ran
the documented example against seven clean, interrupted or deleted-data
fixtures from 0.8.1, 0.9.0 and 0.10.2. Counts matched and source files
remained byte-identical. Migration rejects a missing segment listed in
the 0.10 catalog and orphaned deletion shards. Both can indicate an
incomplete copy. Other legacy layouts need separate validation.

Separate 0.10.2 trials at `848371b` covered 896 series and all seven
value types. The clean database had 169,984 visible samples. An
interrupted writer left 228,224 visible samples including a 1,401,705-byte
WAL. Both imports matched the historical reads across two opens, including
deletions, negative timestamps and floating-point bits. In isolated
two-point cases the old constant-value codec had already collapsed signed
zeros and different NaNs. The [migration guide](migration.md) covers this
limitation. Current writes retained the original bits.

All targets passed a Windows GNU cross-check with Rust 1.89. Native
filesystem tests on Windows and macOS still need confirmation. The Unix
directory sync guarantee does not extend to Windows. Process crashes
leave the kernel and device powered. Validate actual power loss and
measure the cost of synchronization and sparse storage on target
hardware before choosing a release candidate.
