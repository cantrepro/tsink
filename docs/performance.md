# Measuring tsink

Choose a workload that resembles your application. The number of samples
per series, the order they arrive in, the batch size and the [durability
policy](durability.md) all affect the result. In particular, a synchronized
write pays the cost of publishing the log once per batch. Grouping points
can improve throughput if the application can commit them together.

Run the benchmarks and scripts from the root of the
[tsink repository](https://github.com/cantrepro/tsink).
Put temporary databases on the filesystem you want to measure. On
machines where `/tmp` is in RAM, leaving the default in place can hide
the cost of synchronizing a write.

```sh
mkdir -p target/bench-tmp
export TMPDIR="$PWD/target/bench-tmp"
```

We measured tsink 1.2.0 at `1be9bfd` on 28 December 2026. Each workload
ran separately on x86-64 Linux with an Intel Core 7 240H, 16 logical
CPUs, 31 GiB of RAM and local ext4 storage. Rust 1.100.1 built the
optimized profiles with LTO and one code generation unit. Use these
numbers to size an experiment on your own hardware.

## Inserts and queries

The Criterion benchmarks in `benches/storage_benchmarks.rs` use the
public API. The insertion test times a single batch of prebuilt rows in
an empty in-memory database. For reads, the driver stores one million
floating-point samples from a sine wave in 2,000-point chunks with
`Durability::NoWal`. It flushes and reopens the directory before measuring
with a warm cache. `collect_into` reuses a vector. `latest` returns just
one point. The reduction tests scan the whole series.

```sh
results=$(mktemp -d)
for run in 1 2 3; do
  CRITERION_HOME="$results/$run" cargo bench --locked --bench storage_benchmarks -- \
    --sample-size 30 --measurement-time 3 --warm-up-time 1 --noplot
done
```

The range spans all three estimates for each operation. The last column
shows Criterion's 95% confidence interval from the run that produced
the median estimate. For individual call latencies, see
[synchronized writes](#synchronized-writes).

| Operation | Median estimate | Range across runs | Within-run 95% confidence interval |
| --- | ---: | ---: | ---: |
| Insert 1,000 rows in memory | 129.13 µs | 127.59–129.15 µs | 128.38–129.92 µs |
| Read the last 1,000 points | 22.01 µs | 21.74–22.25 µs | 21.92–22.11 µs |
| Read all 1,000,000 points | 17.48 ms | 17.21–17.61 ms | 17.38–17.58 ms |
| Get the latest point | 20.12 µs | 20.01–20.62 µs | 20.06–20.19 µs |
| Compute the mean of the series | 36.20 ms | 36.15–37.65 ms | 35.79–36.70 ms |
| Compute means in 1,000-tick windows | 38.21 ms | 38.13–38.67 ms | 38.00–38.43 ms |

The same command measures label selection among 100,000 series,
`read_many` over 64 series, concurrent inserts and reads, opening a
directory and flushing buffered samples. To check that each benchmark
runs without collecting timings, use
`cargo bench --locked --bench storage_benchmarks -- --test`.

The `update_65536_series` group measures a 32-row update after loading
65,536 labeled series in memory. The last number in each benchmark name
is the number of shards touched (1, 8 or 32). Compare unlimited memory
with a 1 GiB budget to isolate the cost of write admission and accounting.
The initial load and row construction are outside the timed operation.

```sh
cargo bench --locked --bench storage_benchmarks -- update_65536_series
```

## Synchronized writes

The comparison in `benchmarks/sqlite/compare.rs` builds separately so
the library has no SQLite dependency. Both engines receive the same
262,144 integer samples across 64 series, in 256 batches of 1,024 rows.
Each batch maps to one tsink insert or one SQLite transaction. On disk,
tsink uses `Durability::Sync` and SQLite uses WAL with `synchronous=FULL`.
SQLite stores a `WITHOUT ROWID` table keyed by metric, timestamp and value.
This driver puts its temporary databases under `./target`.

```sh
for run in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16; do
  cargo run --release --locked --manifest-path benchmarks/sqlite/Cargo.toml
done
```

Each invocation runs four rounds, alternating which engine goes first.
The driver closes and reopens disk databases after writing. It verifies
every point to warm the caches, then times 512 single-series queries of
256 points each. It checks each result outside the timed interval.
The rates exclude setup, verification, close and reopen.

Each entry is the median of 64 rounds across 16 invocations per engine
and storage mode. The p95 columns show the median of each round's 95th
percentile for a batch write or a range read.

| Engine | Storage | Points written/s | Batch p95 | Ranges read/s | Range p95 |
| --- | --- | ---: | ---: | ---: | ---: |
| tsink 1.2.0 | Memory | 3,536,897 | 389 µs | 155,880 | 10.1 µs |
| SQLite 3.50.2 | Memory | 1,666,946 | 844 µs | 54,060 | 25.0 µs |
| tsink 1.2.0 | Synchronized disk | 445,096 | 2,971 µs | 118,615 | 13.5 µs |
| SQLite 3.50.2 | Synchronized disk | 489,913 | 3,370 µs | 47,239 | 28.3 µs |

In this single-writer test, SQLite wrote about 10% more points per second
with synchronized writes. For warm range reads by exact metric name,
tsink handled 2.88 times as many queries per second in memory and 2.51
times as many on disk.

Disk throughput varied widely. Synchronized writes ranged from 86,855 to
467,156 points/s for tsink and from 50,729 to 507,948 for SQLite. The
highest batch p95 in any round reached 52.44 ms for tsink and 40.74 ms
for SQLite. Batch size, schema, cache residency and storage device all
affect these results.

## Storage and memory

The driver in `benches/workload.rs` mixes gauges, counters, sparse
readings, short-lived series and text states. It primes the series
before warmup. These workloads use ten-second steps and seven-day
retention. By default, 25% of generated rows are eligible for delayed
delivery. The `mixed-order` profile first selects 15% for longer delays.
The seed starts at `0xC0DEC0DE` and varies by run. Timestamps are
relative to the wall clock.

```sh
TSINK_BPP_RUNS=3 TSINK_ACTIVE_SERIES=1000 TSINK_WARMUP_POINTS=10000 \
  TSINK_MEASURE_POINTS=100000 TSINK_BATCH_SIZE=4096 TSINK_SETTLE_MILLIS=100 \
  cargo bench --locked --bench workload

TSINK_BPP_RUNS=3 bash scripts/measure_bpp.sh quick
TSINK_BPP_RUNS=3 bash scripts/measure_bpp.sh mixed-order
```

`effective_bpp` divides the sum of file lengths after close by **all
accepted input rows**, including priming and warmup. The total includes
indexes and metadata and excludes `.tmp` files. We ran each profile
three times. All nine runs accepted every row.

| Profile | Rows per run | Median bytes after close | Median bytes/row | Bytes/row range |
| --- | ---: | ---: | ---: | ---: |
| Small (first command) | 111,000 | 158,784 | 1.430 | 1.425–1.447 |
| `quick` | 4,096,000 | 2,086,993 | 0.510 | 0.498–0.602 |
| `mixed-order` | 502,048 | 821,042 | 1.635 | 1.592–1.669 |

Each synthetic gauge can repeat a value for 4,096 samples. File
size also depends on partition alignment, flush timing and points per
series. Duplicate inputs can collapse on read. For capacity planning,
measure visible points and file sizes with your own data. Allow extra
space for the log and overlapping files during compaction.

For denser data, `measure_bpp.sh` increases the input count to reach a
minimum average per series. The `full` profile writes 40,960,000 input
rows per run under its default settings. Start with `quick` or set
`TSINK_MIN_POINTS_PER_SERIES` to control the scale.

On Linux, `measure_workload.py` samples process memory, open file
descriptors and I/O via `/proc`. Peak resident memory can differ from
`db.stats().memory_bytes`. The [admission budget](configuration.md)
reports virtual mapped lengths separately and charges owned segment
buffers on Windows. Track `reserved_write_bytes` for in-flight write growth
and `query_memory_bytes` when a shared read budget is configured.

Use `insert_batch` for bulk ingestion. A disk `delete`, `replace_range` or
`upsert_batch` pauses writers and rewrites overlapping segments. Group
corrections into one operation to avoid repeated rewrites. Measure edit
latency and spare disk space using representative segment overlap.

```sh
for run in 1 2 3; do
  python3 scripts/measure_workload.py footprint --series 1000
done
python3 scripts/measure_workload.py startup --rounds 30
```

The footprint command uses a separate workload with 1,251,000 input
rows per run. Across three runs, the median sampled peak RSS was
47.9 MiB (47.8–49.2 MiB). The peak number of open file descriptors
observed at 50 ms intervals ranged from six to seven.

The startup test measures `Database::open` with 320,000 stored points.
It uses a fresh copy per observation and alternates cold and warm file
caches. It requires `fincore` from util-linux and a filesystem that
honors `POSIX_FADV_DONTNEED`. The driver checks residency before timing.
A cold page cache still allows the device to cache reads.

The startup database occupied 2,291,653 bytes. Each cache state had
30 observations.

| File cache | Median open | p95 | Range |
| --- | ---: | ---: | ---: |
| Cold | 5.87 ms | 6.34 ms | 4.78–7.06 ms |
| Warm | 2.73 ms | 3.29 ms | 2.05–3.34 ms |

## Writers, selectors and maintenance

```sh
TSINK_BPP_RUNS=3 TSINK_NEW_SERIES_WRITERS=4 TSINK_NEW_SERIES_PER_WRITER=4096 \
  cargo bench --locked --bench workload
TSINK_BPP_RUNS=3 TSINK_INGEST_LATENCY_BENCH=1 TSINK_INGEST_LATENCY_DURATION_SECS=3 \
  cargo bench --locked --bench workload
TSINK_BPP_RUNS=3 TSINK_METADATA_SELECTOR_BENCH=1 \
  cargo bench --locked --bench workload
cargo test --release --locked --lib tests::performance:: \
  -- --ignored --nocapture --test-threads=1
```

Each of the first three commands runs three trials on disk with
synchronized writes.

- Four writers created 16,384 series at a median rate of 196,361
  series/s (191,744–205,553). Each writer submitted one prebuilt batch.
- With four writers updating 64 series each in batches of 32, the
  median per-run batch latencies were 7.87 ms at p50, 14.57 ms at
  p95 and 16.92 ms at p99. The three p95 values ranged from 13.07 to
  15.64 ms.
- After loading 250,000 series, the driver warmed each selector and
  timed it once per run. The exact match returned one key in 0.086,
  89.725 and 0.094 ms. Matching the `job` label against
  `job-(008|009|010|011)` returned 7,815 keys in 15.70–18.66 ms.
  Background work can overlap these calls.

The final command runs
[internal measurements](../src/engine/storage_engine/tests/performance.rs) for column
codecs, Zstandard compression, log replay, compaction and retention. Codec
sizes cover only the encoded payload. The maintenance test checks that
replaying and compacting overlapping batches preserve the expected
points and that expired data stays gone after reopening without retention.

## Selection reads and retention

These historical results use the [1.1.1 and 1.2.0 comparison](https://github.com/cantrepro/tsink/blob/69cf878f3884134e858db51522a7ac9ae154af36/scripts/c12/check.sh)
at revision `69cf878f3884134e858db51522a7ac9ae154af36` with the v1.1.1
Git history. The Linux run used `TSINK_CPU=2`, `TSINK_READ_RUNS=11`
and `TSINK_CHURN_RUNS=5`. For current builds see
[measuring reads and cleanup](testing.md#measure-reads-and-cleanup).

On a fixed in-memory dataset, a label filter selected 40 of 128 hosts
using timestamps `16..32`. Both paths read the same 640 points from
`0..16`. Across 11 runs of 2,000 calls each on tsink 1.2.0, the median
p50 was **58.3 µs** for `read_selection` and **71.3 µs** for `series`
followed by `read_many`. The single call saved 229 allocations and
19,016 requested bytes per read. It also captures membership and
samples together when writers are active.

One retention case kept 2,048 live keys and expired eight more per
round at a 2,056-series limit. Over five runs of 64 rounds, the
median p50 for the cleanup `flush()` was 33.0 µs in memory and 11.89 ms
on synchronized disk. The slowest cleanup took 2.46 ms in memory and
15.39 ms on disk. See
[when expired keys free a slot](configuration.md#timestamps-and-expiry).
