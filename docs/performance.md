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

The measurements below are from tsink 1.0.0 on x86-64 Linux with an Intel
Core 7 240H, 16 logical CPUs, 31 GiB of RAM and local ext4 storage. Rust
1.100.1 built the optimized profiles with LTO and one code generation
unit. Each workload ran separately. Use the numbers to size an experiment
on your own hardware.

## Inserts and queries

The Criterion benchmarks in `benches/storage_benchmarks.rs` use the
public API. The insertion test times a single batch of prebuilt rows in
an empty in-memory database. The read tests reopen a directory
containing one million floating-point samples from a sine wave in
2,000-point chunks. They read from a warm cache. `collect_into` reuses
a vector. `latest` returns just one point. The reduction tests scan the
whole series.

```sh
cargo bench --locked --bench storage_benchmarks -- \
  --sample-size 30 --measurement-time 3 --warm-up-time 1 --noplot --discard-baseline
```

| Operation | Criterion estimate | 95% confidence interval |
| --- | ---: | ---: |
| Insert 1,000 rows in memory | 130.35 µs | 130.18–130.50 µs |
| Read the last 1,000 points | 44.79 µs | 44.74–44.84 µs |
| Read all 1,000,000 points | 39.99 ms | 39.91–40.07 ms |
| Get the latest point | 19.17 µs | 19.15–19.18 µs |
| Compute the mean of the series | 42.13 ms | 42.00–42.26 ms |
| Compute means in 1,000-tick windows | 42.49 ms | 42.36–42.62 ms |

The intervals describe the uncertainty of each estimate. To see how
long individual calls can take, use the latency workloads below.

The same command measures label selection among 100,000 series,
`read_many` over 64 series, concurrent inserts and reads, opening a
directory and flushing buffered samples. To check that each benchmark
runs without collecting timings, use
`cargo bench --locked --bench storage_benchmarks -- --test`.

## Synchronized writes

The comparison in `benchmarks/sqlite/compare.rs` builds separately so
the library has no SQLite dependency. Both engines receive the same
262,144 integer samples across 64 series, in 256 batches of 1,024 rows.
Each batch maps to one tsink insert or one SQLite transaction. On disk,
tsink uses `Durability::Sync` and SQLite uses WAL with `synchronous=FULL`.
SQLite stores a `WITHOUT ROWID` table keyed by metric, timestamp and value.
This driver puts its temporary databases under `./target`.

```sh
cargo run --release --locked --manifest-path benchmarks/sqlite/Cargo.toml
```

Each of four rounds alternates the engine order. Disk databases close and
reopen after writing. The driver verifies every point to warm the caches,
then times 512 single-series queries of 256 points each and checks their
contents. The reported rates exclude setup, verification, close and reopen.
Write latencies are per batch. The comparison covers one writer, integer
values and exact metric lookups.

| Engine | Storage | Points written/s | Batch p95 | Ranges read/s | Range p95 |
| --- | --- | ---: | ---: | ---: | ---: |
| tsink | Memory | 3,473,851 | 311 µs | 78,288 | 16.2 µs |
| SQLite 3.50.2 | Memory | 1,809,578 | 644 µs | 57,796 | 20.4 µs |
| tsink | Synchronized disk | 443,653 | 2,917 µs | 72,356 | 17.8 µs |
| SQLite 3.50.2 | Synchronized disk | 534,213 | 3,114 µs | 51,572 | 23.1 µs |

Each entry is the median of four per-round results, including the p95
columns. SQLite wrote more synchronized points per second in this test.
tsink served more warm range queries per second in both modes. Changing
the batch size, schema, cache residency or storage device can change the
result.

## Storage and memory

The driver in `benches/workload.rs` mixes gauges, counters, sparse
readings, short-lived series and text states. It primes the series
before warmup. By default a quarter of generated rows are eligible for
late delivery. Each run uses a deterministic seed, with timestamps relative
to the wall clock.

```sh
TSINK_BPP_RUNS=3 TSINK_ACTIVE_SERIES=1000 TSINK_WARMUP_POINTS=10000 \
  TSINK_MEASURE_POINTS=100000 TSINK_BATCH_SIZE=4096 TSINK_SETTLE_MILLIS=100 \
  cargo bench --locked --bench workload

bash scripts/measure_bpp.sh quick
bash scripts/measure_bpp.sh mixed-order
```

`effective_bpp` divides the sum of file lengths after close by **all
accepted input rows**, including priming and warmup. It includes indexes
and metadata. Duplicate inputs can collapse on read. Rejected late rows
are reported separately. The result varies with partition alignment,
flush timing and the number of points per series. Measure peak disk use
separately to allow for the log and overlapping compaction files.

The first command accepted 111,000 rows per run and used a median of
1.43 bytes per input row over three runs (1.42–1.44). The `mixed-order`
profile used 576,866 bytes for 502,048 accepted rows in one run. These
synthetic inputs contain repeated values and timestamps. To estimate
space for a real deployment, measure both the number of visible points
and the file sizes with your own sample distribution.

For denser data, `measure_bpp.sh` increases the input count to reach a
minimum average per series. The `full` profile writes 40,960,000 input
rows per run under its default settings. Start with `quick` or set
`TSINK_MIN_POINTS_PER_SERIES` to control the scale.

On Linux, `measure_workload.py` samples process memory, open file
descriptors and I/O via `/proc`. Peak resident memory can differ from
`db.stats().memory_bytes`. The [admission budget](configuration.md)
charges whole mapped files and excludes allocations such as query results.

```sh
python3 scripts/measure_workload.py footprint --series 1000
python3 scripts/measure_workload.py startup --rounds 30
```

The startup test measures `Database::open` with 320,000 stored points.
It uses a fresh copy per observation and alternates cold and warm file
caches. It requires `fincore` from util-linux and a filesystem that
honors `POSIX_FADV_DONTNEED`. The driver checks residency before timing.
A cold page cache still allows the device to cache reads.

The startup database occupied 2,290,932 bytes. Across 30 observations
per cache state, median open time was 5.19 ms cold and 3.02 ms warm.
The corresponding p95 values were 5.83 ms and 3.87 ms.

## Writers, selectors and maintenance

```sh
TSINK_BPP_RUNS=3 TSINK_NEW_SERIES_WRITERS=4 TSINK_NEW_SERIES_PER_WRITER=4096 \
  cargo bench --locked --bench workload
TSINK_BPP_RUNS=3 TSINK_INGEST_LATENCY_BENCH=1 TSINK_INGEST_LATENCY_DURATION_SECS=3 \
  cargo bench --locked --bench workload
TSINK_BPP_RUNS=1 TSINK_METADATA_SELECTOR_BENCH=1 \
  cargo bench --locked --bench workload
cargo test --release --locked --lib tests::performance:: \
  -- --ignored --nocapture --test-threads=1
```

The first three commands measure concurrent series creation, write
latency and label matchers over 250,000 series. The final command runs
[internal measurements](../src/engine/tests/performance.rs) for column
codecs, Zstandard compression, log replay, compaction and retention. Codec
sizes cover only the encoded payload. The maintenance test checks that
replaying and compacting overlapping batches preserve the expected
points and that expired data stays gone after reopening without retention.
