# Storage measurements

On one Linux host, the development build collected a million stored
floating-point samples into a reused vector in **44.8 ms**. The same
operation at `8219458` took 88.3 ms. The main tradeoffs are high memory
use with sparse series and the cost of synchronized writes. SQLite had
better synchronized write throughput in the paired counter workload.

## Conditions

Measurements used an Intel Core 7 240H with 16 logical CPUs, 31 GiB RAM,
x86-64 Linux and rustc 1.100.1. Release and bench builds used optimization
level 3, LTO and one codegen unit. Run from the repository root. Allow a
C compiler for Zstandard and the bundled SQLite build.

The Criterion runs used logical CPUs 4 and 6 and a tmpfs temporary
directory. The SQLite comparison, cold startup, full storage profile and
million-series runs used a local ext4 volume under `target/`. Filesystem
timing, page cache, background maintenance, thermals and scheduling can
move the results. No threshold below is a release guarantee.

## Native API

The two builds used the same [Criterion harness](../benches/storage_benchmarks.rs).
For the earlier build, copy this file into a separate source tree at
`8219458`. The columns show the central Criterion time estimates with
30 samples, a one-second warmup and three seconds requested per case.
The earlier build already had the embedded API. See the [engineering
report](engineering-report.md) for the older 0.10.2 baseline.

```sh
cargo bench --locked --bench storage_benchmarks -- \
  --sample-size 30 --measurement-time 3 --warm-up-time 1 --noplot
```

| Operation | Earlier | Current |
| --- | ---: | ---: |
| Insert 1 row | 2.52 µs | 1.90 µs |
| Insert 10 | 4.60 µs | 3.75 µs |
| Insert 100 | 20.7 µs | 17.4 µs |
| Insert 1,000 | 177 µs | 150 µs |
| Insert 10,000 | 3.80 ms | 1.80 ms |
| Collect last 1 / 10 | 95.2 / 97.6 µs | 15.1 / 15.5 µs |
| Collect last 1,000 | 133 µs | 48.9 µs |
| Collect all 1,000,000 | 88.3 ms | 44.8 ms |
| Latest point | 158 µs | 20.6 µs |
| Mean / 1,000 window means | 92.4 / 90.6 ms | 46.4 / 49.7 ms |
| Exact / absent label value | 1.04 / 0.63 µs | 1.00 / 0.62 µs |
| Room regex | 8.85 ms | 7.24 ms |
| Read 64 series × 256 samples | 443 µs | 453 µs |
| 32 batches with 32 concurrent latest queries | 3.89 ms | 2.01 ms |
| Open 320,000 samples on tmpfs | 808 µs | 784 µs |
| Flush 10,000 samples on tmpfs | 758 µs | 320 µs |

Each insert creates a single new in-memory series from prebuilt rows.
The large read fixture uses a sinusoidal gauge sealed in groups of
2,000 points, closed and reopened. Reads use a warm cache. The metadata
fixture has 100,000 sensors in 100 rooms. The mixed in-memory test
includes thread creation, writer coordination and 256 rows per batch.
The multi-series result was slightly slower, within Criterion's noise
threshold. Repeated open measurements changed direction between runs.
Use the separate disk measurements below for startup planning.

## SQLite comparison

```sh
cargo run --locked --release --manifest-path benchmarks/sqlite/Cargo.toml
```

The [standalone program](../benchmarks/sqlite/compare.rs) alternates
engine order over four rounds. Each engine receives identical prebuilt
signed integer counters, 64 metrics × 4,096 ticks in time order, with
1,024 rows per commit. SQLite 3.50.2 uses a prepared statement and a
`WITHOUT ROWID` table keyed by `(metric, ts, value)`. Conflicts do
nothing. Both readers materialize ordered timestamp/value pairs in
half-open ranges. The program checks every stored point, warms the
caches, then checks each of 512 timed reads of 256 samples.

The memory comparison has no persistence. On disk, tsink uses `Sync`
and SQLite uses WAL with `synchronous=FULL`. The disk databases close
and reopen before reads. The durability protocols do different work.
Results are medians of four per-round rates and nearest-rank latencies.
Rates use time inside the operations, excluding input generation, result
checks and shutdown. Write latency is **per batch**, read latency per query.

| Mode and engine | Points/s | Write p50 / p95 / p99 (µs) | Queries/s | Read p50 / p95 / p99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| Memory, tsink | 2,900,051 | 301 / 458 / 606 | 69,130 | 13.5 / 19.6 / 24.0 |
| Memory, SQLite | 1,602,817 | 610 / 868 / 1,019 | 51,310 | 19.1 / 26.3 / 31.4 |
| Synchronized, tsink | 396,595 | 2,483 / 3,392 / 4,658 | 58,181 | 16.7 / 23.7 / 27.9 |
| Synchronized, SQLite | 494,705 | 1,850 / 3,306 / 3,813 | 53,271 | 18.2 / 23.2 / 27.0 |

Median close and reopen times were 13.97 and 1.98 ms for tsink, 1.91 and
0.21 ms for SQLite. A tsink close includes flushing and checkpointing.
SQLite reopen includes reconnecting, checking pragmas and ensuring the
table exists. SQLite also had slightly lower tail read latency on disk
in this run.

Repeating the four rounds after the recovery and admission changes gave
3.33 million points/s in memory and 429,007 points/s on disk for tsink,
compared with 1.85 million and 528,267 for SQLite. Disk read p99 was
21.5 µs for tsink and 26.7 µs for SQLite. The order of the write rates
held across runs. The tail latency ranking changed. These results apply
to this single-writer integer workload.

## Startup, codecs and maintenance

```sh
python3 scripts/measure_workload.py startup --rounds 30
cargo test --locked --release --lib tests::performance:: -- \
  --ignored --nocapture --test-threads=1
```

On Linux the [startup driver](../scripts/measure_workload.py) creates a
closed 320,000-sample gauge database and starts a new process per copy.
It evicts only the disposable files with `posix_fadvise` or reads them
fully. It checks zero or full residency with `fincore` and alternates the
order. Only the open call is timed. Directory entries and the device's
own cache may stay warm. In 30 pairs on a 2,290,932-byte database, cold
file pages gave **5.80 ms median, 6.61 ms p95**. Warm pages gave **3.50 ms
median, 4.56 ms p95**.

The [codec measurements](../src/engine/tests/performance.rs) use 512
repetitions of 2,048 samples after a bit-exact round trip. Rates below
are medians of five runs on either side of the XOR and decode changes,
in millions of points per second. Sizes include the encoded timestamp
and value payload, excluding segment records and indexes.

| Input | Bytes/point | Encode before → after | Decode before → after |
| --- | ---: | ---: | ---: |
| Sinusoidal gauge | 7.108 | 5.08 → 86.35 | 17.33 → 46.58 |
| High-entropy float bits | 8.264 | 4.07 → 119.81 | 15.58 → 43.58 |
| Monotonic unsigned counter | 1.015 | 310.65 → 320.26 | 57.24 → 60.12 |
| Irregular price ticks | 2.014 | 207.56 → 175.59 | 52.66 → 54.07 |
| Boolean | 0.137 | 357.27 → 419.90 | 59.72 → 60.62 |

XOR fields now use bounded shifts and byte copies. Payload sizes stayed
the same. The integer and boolean encoders were unchanged. The price
tick encode result varied substantially, including slower runs. Reads
avoid an intermediate point vector. A latest query narrows a chunk to
its maximum timestamp when that timestamp is visible, retaining ties.

### Segment compression

Run each case in a fresh test process to isolate peak memory.

```sh
cargo test --locked --release --lib measure_zstd_entropy -- --ignored --nocapture
cargo test --locked --release --lib measure_zstd_padded -- --ignored --nocapture
```

The segment writer tries Zstandard level 1. It keeps the original bytes
if the result plus a four-byte length prefix would be at least as large.
It now makes that decision before allocating a second buffer and copying
the compressed output. The tests check the original bytes on fallback
and exact decompression when compression succeeds.

The tests use 8 MiB of deterministic pseudorandom bytes. The padded case
zeroes the second half of each 4 KiB block. Each process times 128 encodes
and, when applicable, 128 decodes, totaling 1 GiB of uncompressed data
per direction. The table gives medians of eight pairs of release runs
pinned to logical CPU 4, alternating build order. Each pair used the same
test with the size check after or before the copy.

| Input | Stored bytes | Encode MiB/s before → after | Encode CPU ms before → after | First encode peak RSS growth, KiB before → after |
| --- | ---: | ---: | ---: | ---: |
| High entropy | 8,388,608 | 5,557 → 7,841 | 184 → 131 | 16,548 → 8,520 |
| Half padded | 4,235,729 | 1,641 → 1,640 | 623 → 622 | 8,520 → 8,616 |

The padded case retained 50.5% of the input bytes. Decode throughput
was 9,390 MiB/s after the change and used 109 ms of CPU per GiB.
The high-entropy case borrows the original payload and needs no decode
step at this layer. These rates exclude point encoding, I/O and indexes.
Linux CPU time comes from the test thread's `/proc/thread-self/schedstat`.
Peak growth measures the increase in process `VmHWM` across the first
encode after preparing the input. It includes allocator and library
effects. Both counters are optional on systems without procfs.

### Maintenance

The maintenance test reopens 16 synchronized batches of 8,192 counters
without normal background workers. It checks every point after replay,
flushes four overlapping retries, compacts, then advances the clock and
reclaims the older half. A final reopen with retention disabled checks
that the older points were physically removed. One release run on tmpfs
replayed 132,992 log bytes in 10.6 ms, compacted and refreshed in 6.36 ms
and swept expired data in 4.32 ms. These are individual timings.

## Concurrent writers and label selection

```sh
TSINK_BPP_RUNS=3 TSINK_NEW_SERIES_WRITERS=4 TSINK_NEW_SERIES_PER_WRITER=4096 \
  cargo bench --locked --bench workload
TSINK_BPP_RUNS=3 TSINK_INGEST_LATENCY_BENCH=1 TSINK_INGEST_LATENCY_DURATION_SECS=3 \
  cargo bench --locked --bench workload
TSINK_BPP_RUNS=1 TSINK_METADATA_SELECTOR_BENCH=1 \
  cargo bench --locked --bench workload
```

Four writers each inserted 4,096 new series under a shared metric in one
batch. Across three runs the median rose from 133,230 series/s before
the sparse-series changes to 225,565 series/s after them. Each rate
includes the concurrent calls and thread joins. Row generation precedes
the start barrier.

The separate latency test uses four writers, 64 series each, 32 rows
per batch, 16-point chunks, a 256 MiB admission budget and synchronized
writes on tmpfs. The median of three runs' per-batch p50, p95 and p99
was 0.593, 1.680 and 2.478 ms. Runs accepted 512,320–545,504 points
in three seconds each. A tmpfs sync cannot estimate device latency.

The selection workload sets up 250,000 series in bounded batches. It
checks all six counts, including 83,334 missing labels, 7,815 regular
expression matches and 247,395 negative matches. It includes ongoing
maintenance. Use the warmed Criterion fixture to isolate lookup time.

## Storage and memory

```sh
TSINK_BPP_RUNS=3 TSINK_ACTIVE_SERIES=1000 TSINK_WARMUP_POINTS=10000 \
  TSINK_MEASURE_POINTS=100000 TSINK_BATCH_SIZE=4096 TSINK_SETTLE_MILLIS=100 \
  cargo bench --locked --bench workload

bash scripts/measure_bpp.sh quick
bash scripts/measure_bpp.sh mixed-order
# Use a disk-backed temporary directory with room for the live log.
mkdir -p target/tmp
TMPDIR="$PWD/target/tmp" bash scripts/measure_bpp.sh full

# Large Linux run. Reserve ample memory and local disk space.
python3 scripts/measure_workload.py footprint --series 1000000 --address-limit-gib 14
```

The [mixed workload](../benches/workload.rs) primes every series. It
uses a deterministic seed per run, integer gauges, resetting counters,
sparse readings, short-lived series and text states. One quarter of
rows are eligible for delayed delivery. Timestamps start an hour before
wall time. Partition alignment, flushes and the amount of overlap left
at close can change the final size. The denominator includes **all
accepted rows**, including priming and warmup. File lengths are measured
after close. They include indexes and metadata.

| Data set | Median bytes/row | p95 bytes/row |
| --- | ---: | ---: |
| 1,000 series, 111,000 rows, original 0.10.2 baseline | 1.479 | 1.485 |
| Same settings, current tree | 1.433 | 1.437 |
| Existing benchmark targets | ≤0.75 | ≤1.00 |

The **111,000-row runs missed both targets**. Results depend strongly
on how many samples share a series, the partition width and the order
of arrival. The [profile script](../scripts/measure_bpp.sh) increases
the input size to reach the requested average rows per series. On tmpfs,
`quick` accepted 4,096,000 rows over 1,000 initial series in 24-hour
partitions. Its 590,883 bytes came to **0.144 bytes per row**. With
10-minute partitions and delayed writes across partition boundaries,
`mixed-order` accepted 502,048 rows over 2,048 initial series. Its
1,061,228 bytes came to **2.114 bytes per row**. These are single runs.
Neither rejected any late rows.

The three disk-backed `full` runs each retained **40,960,000 rows** with
10,000 initial series and 24-hour partitions. No late rows were rejected.
After close the files totaled 29,631,797, 26,123,062 and 28,396,645 bytes.
The median was **0.693 bytes per row** and p95 was **0.723**, meeting
both targets. With three observations the harness reports the maximum
as p95. This profile averages 4,096 rows per initial series and does not
exercise a million series.

Plan for more temporary space than the closed database needs. During
the disk-backed trials the largest observed total was **5.16 GiB**,
including **4.52 GiB** of WAL. These are logical file lengths sampled
roughly every two seconds, starting late in the first run. Short peaks
can be missed and allocated disk blocks can differ. An earlier attempt
on tmpfs failed twice with disk quota errors and once with a storage
shutdown. The figures above use only the three complete runs on ext4.

In two separate million-series runs, 250,000 warmup and 1,000,000
measured rows followed the initial million. All 2.25 million
were accepted each time. The databases occupied 160.6 and 141.9 MB, or
71.4 and 63.1 bytes per row. The earlier build before the sparse-series
changes measured 57.3 bytes per row once. The current results show no
space savings on this workload. At only 2.25 rows per series, chunk files
alone accounted for 101–116 MB. Tiny chunks and per-series metadata
dominate. Do not extrapolate dense counter compression to these data.

The first high-cardinality run exhausted a 14 GiB process address-space
allowance. A repeat with 18 GiB allowed reached 13.11 GiB resident.
Sampling allocations with jemalloc on 65,536 series showed repeated tree
allocations for label values identifying a single series. The current
engine grows the first block on demand, keeps builders out of unused tree
slots, borrows labels during batch deduplication, stores single IDs inline
and skips timestamp index slots for single-timestamp chunks. The two large
runs with the system allocator completed under a 14 GiB address-space
limit in 88–95 seconds, with peaks of 7.85 and 8.35 GiB resident.

The second run consumed 121 CPU seconds. A 50 ms Linux process sampler
observed up to seven file descriptors, 197 MB of read calls and 815 MB
charged by the kernel as writes, about 5.7 times the final file length.
The kernel reported zero device read bytes. Cached and mapped reads,
writeback and temporary files make these approximate process counters.
They cannot establish physical device amplification. The address-space
guard applies to the benchmark process. The library's [memory
budget](configuration.md) covers only selected allocations and mappings.
