# Local storage format

Each database owns one directory. Use [snapshot and restore](recovery.md)
to copy it as a unit. The directory and individual files carry format
versions independent of the crate version. Fixed-width integers are
little-endian. Lengths count bytes unless a field specifies records.

## Directory identity

| Path | Role |
| --- | --- |
| `.tsink.lock` | File held exclusively by the running database. Its existence alone does not imply a live owner. |
| `tsink.meta` | Directory identity, unit and required-file flags. |
| `wal/` | Log segments and the published boundary, when enabled. |
| `lane_numeric/`, `lane_blob/` | Independent inventories and immutable segments. |
| `lane_numeric/tombstones.bin` | The permanent mask manifest for **both** lanes. |
| `series_index.bin`, `series_index.delta.d/`, `series_index.catalog` | Checkpoint, incremental definitions and consistency cache. |

The 12-byte identity contains `TSDB`, version 1 (u16), a precision byte
(0 seconds, 1 milliseconds, 2 microseconds, 3 nanoseconds), a flags
byte and CRC32 of the preceding eight bytes. Bit 0 requires the
log marker, bit 1 requires both inventories and bit 2 requires the
mask manifest. Flags distinguish initial creation from subsequent
loss of committed files. Unknown versions, units or flags fail to open.
Changing the configured precision does not rescale the stored data.

## Write-ahead log

The writer creates `wal-0000000000000000.log` and increments the
16-digit lowercase hexadecimal segment number on rotation. Gaps
within the committed prefix and noncanonical names are rejected.
Rotation happens between logical writes, targeting 64 MiB per file.

A frame has a 24-byte header followed by its payload.

| Offset | Length | Contents |
| --- | --- | --- |
| 0 | 4 | `TSFR` |
| 4 | 1 | Series definition (1) or grouped samples (2) |
| 5 | 3 | Reserved |
| 8 | 8 | Frame sequence number |
| 16 | 4 | Payload length, at most 64 MiB |
| 20 | 4 | CRC32 of the payload |

Definitions associate IDs with metrics and labels. A samples frame begins
with a u16 group count. Each group includes the series ID, lane, codec
tags, flags, point count, base timestamp and lengths of the time and
value columns. A logical write includes its definitions and samples.
Recovery validates the sequence, lengths, payload checksums and published
boundary before truncating an unpublished tail.

The 44-byte `wal.published` starts with `TSW2`. Four u64s record the last
segment, last frame, first retained segment and total committed frame
bytes. Two u32s hold the running CRC32 of frame headers and the CRC32 of
the first 40 marker bytes. The byte count and header CRC cover the range
from the first retained file through the last published frame. A flush
can advance the first retained segment without changing the last frame.
The marker is synchronized before any older files are removed.
An empty checkpoint has zero bytes and zero header CRC. A missing marker
is valid only during initialization,
before the first segment contains any data.
See [durability](durability.md) for the distinction between a visible
batch and a synchronized boundary.

## Segment inventory and contents

In steady state each `segments.current` has magic `TSLS`, version 1 (u16), a zero u16,
up to one million 20-byte entries and a trailing CRC32. An entry is a
level (0–2), state (0 live, 1 retired), two reserved zero bytes, a u64
segment ID and a u64 manifest fingerprint. Paths derive from the level
and ID. An absent live segment fails validation. The engine checks a
complete output left by an interrupted publication before incorporating
it. Only explicitly retired inputs can be discarded during reconciliation.

A deletion, replacement or upsert may change both inventories. The
writer synchronizes all private outputs and their parent directories,
then atomically replaces `lane_numeric/segments.current` with an edit
record. It contains `TSE1`, the byte length of the numeric inventory
(u32), two complete `TSLS` inventories in numeric and blob order and
a trailing CRC32 of the preceding bytes. Both inner checksums and the
usual entry limits apply.

After synchronizing the decision directory, the writer promotes the
staged roots and synchronizes their parents. It installs the ordinary
blob inventory first and the numeric one last. An interrupted open can
repeat these steps after verifying the required live or staged roots
against their manifest fingerprints. A damaged decision or required
output fails recovery. Retired inputs remain until both lanes have
published. This protocol leaves the steady-state sample, log and
inventory formats unchanged.

Segments live under `segments/L0`, `L1` or `L2` in each lane, in
directories named `seg-` plus 16 lowercase hex digits. A private
`.tmp-seg-` directory is used during publication and removal. Each
segment file carries format version 2.

| File | Magic | Meaning |
| --- | --- | --- |
| `manifest.bin` | `TSM2` | ID, level, timestamp bounds, creation time, counts, WAL checkpoint, four file descriptors and CRC32. |
| `chunks.bin` | `CHK2` | Immutable chunk headers and compressed column payloads. |
| `chunk_index.bin` | `CID2` | Series, timestamp bounds, byte offsets, lengths, counts and codec tags, checked against chunk records. |
| `series.bin` | `SRS2` | Metric, label name and label value dictionaries, series keys, lanes and value families. |
| `postings.bin` | `PST2` | Bitmap indexes for metrics, label names and label pairs. |

The 180-byte manifest has a 96-byte header, four 20-byte records and a
four-byte checksum. Each record specifies a file kind, reserved bytes,
file length and XXH64 hash (seed zero). File hashes and CRCs detect
accidental damage. They provide no authentication.

Timestamp codec IDs 1–4 mean fixed step, delta of delta, delta and raw
i64. Value codec IDs 1–7 mean floating-point XOR, signed delta, unsigned
delta, constant, packed booleans, length-prefixed data and raw i64.
Within constant and length-prefixed values the type tags are 1 for
`f64`, 2 for `i64`, 3 for `u64`, 4 for `bool`, 5 for bytes and 6 for
UTF-8 text. The length-prefixed codec accepts only the last two tags.
Chunk payloads can carry a Zstandard flag with a u32 original length.
Compressed metadata preserves its first eight bytes with the compression
flag set and stores the original body length before the compressed bytes.
Decoding checks sizes and exact output lengths. The chunk payload cap is
80 MiB. Each segment metadata file is limited to 512 MiB both on disk
and before compression.

Each segment also has a 512 MiB limit on expanded series keys. Count
the metric, label names and label values once per distinct series in
the segment, even when multiple series share dictionary entries. Flush
and compaction split their output when any of the series table, postings,
chunk index or expanded keys would exceed its limit. Only the last part
of a split flush advances the lane's log checkpoint.

## Deletions and derived files

Only permanent masks, including deletion ranges from earlier v1 builds,
use the tombstone store. Ordinary edits rewrite the selected samples.

`TSINKTM3` identifies a checksummed manifest with 256 u64 generation
numbers. Referenced `TSINKTS3` shards live under
`tombstones.bin.store/shards/`. A changed shard is written to a new
generation before the manifest is replaced. Keys, family information and
half-open mask ranges preserve exclusions through physical reclamation.

Series ID modulo 256 selects the shard. Its 24-byte header contains the
magic, slot (u16), a zero u16, generation (u64) and series count (u32).
Records follow in increasing ID order. Each holds the ID (u64), range
count (u32), value family (u16), series key and ordered pairs of i64
endpoints. A trailing CRC32 covers the header and records. The 64 MiB
write budget bounds each key and ID. Readers and writers stream the
shard, which can be larger than one write. Earlier v1 development builds
that capped each shard at 64 MiB cannot open a database or restore a
snapshot containing a larger shard.

Registry checkpoints and incremental files use `RIDX` version 3 with a
CRC32 checksum up to and including 512 MiB before compression. Larger
indexes use `RIDX` version 4. Readers must support version 4 to open
databases and snapshots containing these indexes.

Version 4 starts with `RIDX`, a u16 version and zero u16 flags. Each page
has a u32 stored length followed by a frame with the version 3 eight-byte
prefix and optional Zstandard compression. Both the stored and expanded
frame fit in 16 MiB. The first page holds the registry header. Dictionary
entries and series records never straddle pages, and IDs apply across
the entire file. Each frame ends with a running CRC32 over the uncompressed
frames through that page, including their prefixes and excluding length
fields and checksums. The writer publishes all pages in one atomic rename.

The `TSRC` version 1 catalog binds a fingerprint of the
segment inventory to a fingerprint of series metadata. On a cache miss,
the loader reads the segment tables. Missing secondary files are
repairable only when the regenerated bytes match the manifest. Discarding
an index cannot repair a damaged primary file.

See [recovery](recovery.md) before investigating an incomplete directory.
