# Testing tsink

Run these commands from the repository root with stable Rust and a C
compiler. CI also checks the minimum supported Rust version, 1.90, on
Linux. That job runs the basic example in a fresh edition 2021 application
so Cargo resolves dependencies independently of the repository lockfile.

```sh
cargo fmt --all --check
cargo check --locked --all-targets --all-features
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked
cargo test --locked --all-features
cargo test --locked --no-default-features
cargo check --locked --examples --all-features
cargo test --locked --features serde --test database --test format_compatibility
RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps --all-features
```

The normal suite includes model histories, corruption and I/O regressions,
subprocess crashes, concurrent access and snapshots. Integration tests
create databases in temporary directories through the public API. Rustdoc
runs the examples in the [README](../README.md), [query guide](queries.md)
and API reference. Run them separately with `cargo test --locked --doc --all-features`.
The database integration tests also open, write and reopen a database on
a 1 MiB thread stack to catch regressions in the Windows examples.

Pushes and pull requests run on Linux, Windows and Apple Silicon.
If no Apple Silicon runner is available, a manual run of the Embedded
library workflow can select `macos-26-intel` for an Intel macOS check.

## Reproduce a history

The reference model stores distinct samples in ordered sets. It checks
deletions, atomic range replacements, last-row-wins upserts and permanent
masks. Each history runs in memory and on disk with an injected clock.
The model uses only that clock and the configured retention window to
compute the cutoff, even for batches with future points. It compares
public reads after writes, retries, expiry, edits, masks, flushes,
compactions and reopens. It also reconciles the storage memory counters
after each step. In memory, cleanup takes the place of disk maintenance.

The [exact-key model](../src/engine/storage_engine/tests/model/exact.rs) uses five
identities, a fixed limit and an integer clock in Unix seconds. It stores
float bits and excluded seconds independently. A live point anywhere or
an excluded second makes the key eligible for an exact mask. The model
derives merged intervals and checks disjoint discovery and sample windows
after each operation.
The same histories run in memory and on disk. A disk reopen can include
a normal close or leave the synchronized WAL for recovery.

The default run uses 24 cases with a fixed seed. To extend a run
or reproduce a failure, keep both the seed and case count.

```sh
TSINK_MODEL_SEED=2432378 TSINK_MODEL_CASES=2048 \
  cargo test --locked --lib histories_ -- --nocapture
```

On failure, save the minimized operation history printed by proptest and
turn it into a regression case in `src/engine/storage_engine/tests/model.rs`. The runner
does not write local regression files.

## Persistence failures

The `format_compatibility` integration test restores the frozen 1.0.0
snapshot in `tests/fixtures/v1` to a temporary directory. It includes
both storage lanes, a deleted range, and one unflushed WAL batch. Keep
this fixture unchanged when updating the writer. Add a separate fixture
for each new format that future releases must read.
With `serde` enabled, the same suite checks that v1 rejects 0.10.2 JSON
and bincode selections, rejects incomplete v1 records and preserves the
bounds of complete v1 selections.

Tests lower the key and metadata limits on the test thread to force
multiple segments and registry pages. They check the final WAL checkpoint,
rollback on failure, page order, replay and snapshot restore. The registry
reader also checks a frozen, independently encoded three-page index in
`src/engine/series/tests/fixtures/ridx-v4.bin`.

The crash suite forces WAL rotation between batches and refills both
lanes after sealing. It kills the writer before and after the shorter
log marker is installed and after an old file is removed. Recovery
must preserve both the flushed data and the later batch.

```sh
cargo test --locked --lib process_crashes_recover_complete_batches -- --nocapture
cargo test --locked --lib tests::crash::exact -- --nocapture
cargo test --locked --lib tests::reclamation
cargo test --locked --lib tests::incident
cargo test --locked --lib tests::ingest_failures
cargo test --locked --lib tests::failure_modes
cargo test --locked --test recovery --test backup --test ordered_reads
cargo test --locked --test edits --test read_selection --test resources --test concurrency
```

The full-size registry regression uses several GiB of RAM. It writes
32,768 labeled series, exceeding the original single-frame limit by
79 bytes, then flushes, closes and reopens twice.

```sh
cargo test --locked --release --test recovery registry_crosses_metadata_limit -- --ignored
```

The full-size mask test uses a 64 MiB key and then two 32 MiB keys
in the same shard. It verifies that permanent masks still reject writes
after reopening the database and restoring its snapshot.

```sh
cargo test --locked --release --test recovery deletion_shards_can_exceed_the_write_budget -- --ignored
```

The crash test starts a writer in a child process. The parent kills it at
boundaries in log publication and rotation, flush, compaction,
idle WAL synchronization, retention, masking, edits and backup. The
mixed-lane edit cases stop before and after the paired inventory rename,
during output promotion, between lane installations and during cleanup.
The exact-key cases also interrupt recovery, registry replacement,
delta retirement and a synchronized write that reuses an expired key.
Reopen with retention disabled to detect stale points.
A separate acknowledgement file records
completed calls. Recovery allows an in-flight batch to be present as a
whole or absent where appropriate. The parent checks a second recovery
and another write and reopen. Test-only I/O hooks exercise failed writes,
syncs and renames separately. Neither method cuts power to the storage
device. Validate that failure mode on the intended hardware and filesystem.

The segment tests change bytes, truncate files and append trailing data
in deterministic cases across all five files. Each case requires
rejection and checks that the damaged file is unchanged. Recovery tests
also check that an invalid deletion manifest or a damaged second lane
cannot trigger premature cleanup. The backup tests change the process
working directory in a child process to check where later writes land.

## Sustained concurrent use

```sh
cargo test --locked --release --test soak -- --ignored --nocapture
TSINK_SOAK_CYCLES=128 TSINK_SOAK_SERIES=8192 \
  cargo test --locked --release --test soak -- --ignored --nocapture
```

The default run inserts eight batches per cycle into 4,096 series for
32 cycles. A concurrent reader checks that each result is a complete
prefix. A pinned iterator must still return its original view after
compaction and close. The test reopens the same database, verifies all
series at the end, and checks for temporary files after each cycle.
Linux also checks for file descriptors pointing into the database and
prints process RSS after dropping all handles. Expect disk and mapping
usage to rise as the test retains every batch. Compare runs at the same
scale and account for allocator reuse when interpreting RSS.

## Additional checks

With a nightly toolchain containing Miri and the Rust sources, run the
pure codec tests, owned-file reader, sparse block, label index and
registry rollback tests under the interpreter. Run memory mapping and
Zstandard compression, including the on-disk postings comparison, in
the native suite. Miri cannot execute the Zstandard C calls.

```sh
cargo +nightly miri test --locked --lib -- engine::encoder:: \
  mmap::tests::owned_segments unique_label_ids_promote sparse_tail_grows \
  rollback_reclaims_unused_strings rollback_preserves_shared_strings \
  rollback_invalidates_missing_label deleting_a_future_series_preserves_discovery \
  expiration_trims_sealed_and_active_points cleanup_preserves_live_points \
  scheduled_cleanup_reuses_a_slot rejected_edits_do_not_trigger_expiry \
  failed_edit_admission_leaves_expiry
```

To check a release package locally, make a package from a clean checkout,
inspect the file list and test the copy unpacked by Cargo. The package
includes the library, guides, examples and doctests. Run integration tests
and benchmarks from the repository.

```sh
cargo package --locked --list
cargo package --locked
cargo test --locked --all-features --manifest-path target/package/tsink-1.3.0/Cargo.toml
```

## Measure reads and cleanup

Use the [standalone read driver](../scripts/c12/reads.rs) as the main
program in a disposable edition 2021 Rust application with tsink as a
path dependency. Compare release binaries with the same toolchain,
dependency versions, LTO and one code generation unit. The driver checks
that a time-bounded selection returns 40 of 128 hosts, then times discovery
and reads on warm data and counts allocation calls and requested bytes.

```sh
cargo test --locked --release --lib measure_retention_churn -- --ignored --nocapture --test-threads=1
```

The churn test holds an iterator across cleanup and checks the database
after reopen. Both the finite and unlimited runs must return to the same
live population. Use each revision's own assertions for older releases.
Set `TMPDIR` to a directory on the intended filesystem. A memory-backed
temporary directory can hide the cost of syncing files.

The [historical 1.1.1 and 1.2.0 comparison](https://github.com/cantrepro/tsink/blob/69cf878f3884134e858db51522a7ac9ae154af36/scripts/c12/check.sh)
uses the old API and runs only from revision `69cf878f3884134e858db51522a7ac9ae154af36`
with the v1.1.1 Git history. Its [verification report](https://github.com/cantrepro/tsink/blob/69cf878f3884134e858db51522a7ac9ae154af36/docs/releases/1.2.0-verification.md)
records the original environment and results.

For measurement commands, datasets and limitations see
[Performance](performance.md). Run timings separately from correctness tests.
