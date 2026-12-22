# Local storage format

This is a guide to the format in the 1.0 development tree. The directory
format has its own version, independent of the Cargo version and of each
file's encoding. Fixed-width integers are little-endian. Lengths are in
bytes unless a field explicitly counts records. Use the library to
read, copy and upgrade data. The files are a single database.

## Directory identity

| Path | Role |
| --- | --- |
| `.tsink.lock` | File held exclusively by the running database. Its existence alone does not imply a live owner. |
| `tsink.meta` | Directory identity, unit and required-file flags. |
| `wal/` | Log segments and the published boundary, when enabled. |
| `lane_numeric/`, `lane_blob/` | Independent inventories and immutable segments. |
| `lane_numeric/tombstones.bin` | The deletion manifest for **both** lanes. |
| `series_index.bin`, `series_index.delta.d/`, `series_index.catalog` | Checkpoint, incremental definitions and consistency cache. Older layouts can include `series_index.delta.bin`. |

The 12-byte identity contains `TSDB`, version 1 (u16), a precision byte
(0 seconds, 1 milliseconds, 2 microseconds, 3 nanoseconds), a flags
byte and CRC32 of the preceding eight bytes. Bit 0 requires the current
log marker, bit 1 requires both inventories and bit 2 requires the
deletion manifest. Flags distinguish initial creation from subsequent
loss of committed files. Unknown versions, units or flags fail to open.
Changing the configured precision does not rescale the stored data.

## Write-ahead log

The writer creates `wal-0000000000000000.log` and increments the
16-digit lowercase hexadecimal segment number on rotation. The legacy
name `wal.log` means segment zero. Gaps within the committed prefix,
duplicate numbers and noncanonical names are rejected. Rotation happens
between logical writes, targeting 64 MiB per file.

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
the first 40 marker bytes. An empty checkpoint has zero bytes and zero
header CRC. A 24-byte `TSHW` marker belongs to a historical layout.
An established current log rejects it, even with a valid checksum.
See [durability](durability.md) for the distinction between a visible
batch and a synchronized boundary.

## Segment inventory and contents

Each `segments.current` has magic `TSLS`, version 1 (u16), a zero u16,
up to one million 20-byte entries and a trailing CRC32. An entry is a
level (0–2), state (0 live, 1 retired), two reserved zero bytes, a u64
segment ID and a u64 manifest fingerprint. Paths derive from the level
and ID. An absent live segment fails validation. The engine checks a
complete output left by an interrupted publication before incorporating
it. Only explicitly retired inputs can be discarded during reconciliation.

Segments live under `segments/L0`, `L1` or `L2` in each lane, in
directories named `seg-` plus 16 lowercase hex digits. A private
`.tmp-seg-` directory is used during publication and removal. The
current file version is 2.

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
Chunk payloads can carry a Zstandard flag with a u32 original length.
Compressed metadata preserves its first eight bytes with the compression
flag set and stores the original body length before the compressed bytes.
Decoding checks sizes and exact output lengths. The chunk payload cap is
80 MiB and the metadata file cap is 512 MiB.

## Deletions and derived files

`TSINKTM3` identifies a checksummed manifest with 256 u64 generation
numbers. Referenced `TSINKTS3` shards live under
`tombstones.bin.store/shards/`. A changed shard is written to a new
generation before the manifest is replaced. Keys, family information and
half-open deletion ranges allow filtering to survive physical reclamation.

The current `RIDX` registry checkpoint is version 3. The `TSRC` version 1
catalog binds a fingerprint of the segment inventory to a fingerprint of
series metadata. On a cache miss the loader consults actual segment
tables. Missing secondary files are repairable only when the regenerated
bytes match the manifest. A damaged primary file cannot be repaired by
discarding its index.

See [migration](migration.md) for historical segment versions, and
[recovery](recovery.md) before investigating any incomplete directory.
