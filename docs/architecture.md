# How a database works

A `Database` is a synchronous, cloneable handle to one local engine.
The process lock is held for the lifetime of the open directory. A disk
database has workers for flushing, refreshing the persisted index and
compacting. An in-memory database creates none. Cloning a handle shares
the engine and workers. There is no separate read-only open. A second
open of the same path, including from another process, can return
`DatabaseLocked` after a short retry. The OS releases a terminated
process's lock. Leave the lock file in place for the next open.

Opening resolves the working directory and links in the parent path
once, before taking the lock. Subsequent changes to either cannot move
the writer to another directory. Use a dedicated root. The engine rejects
a symlink at the root and refuses to create a store inside a directory
with a database identity. Initialization requires a new or empty directory.

## From a batch to visible points

1. Take a writer permit and recheck that the engine is open. Validate
   metrics, labels, timestamps and batch bounds before locking the
   affected registry shards in ascending order.
   Resolve metric and canonical label sets to integer series IDs. Interned
   strings avoid repeating every label in every in-memory point.
2. Check value families, expiry, partition fanout and capacity. Prepare
   updates privately. One series uses the numeric lane for numbers and
   booleans, or the blob lane for bytes and strings. The lanes
   share the registry and the batch commit boundary.
3. When logging is enabled, serialize a definition for every affected
   series followed by its grouped samples. The extra definitions let
   recovery reconstruct a series even after retention retires its last
   older segment. The WAL writer serializes publication through the
   in-memory handoff. See [durability](durability.md) for acknowledgement
   rules and errors after a marker rename.
4. Install the prepared batch under the visibility lock. Failed
   preparation releases reservations. Readers capture either side of a
   publication without seeing a partially installed batch in one series.

Each series can have several active time partitions. A builder grows its
first point block on demand. Readers share completed blocks that fall
entirely within the query range. They copy matching points from partially
covered blocks and the unfinished tail. A full builder seals an ordered
chunk. Time partitioning limits the work of inserting late samples
without keeping an unbounded number of builders. Partition and
memory limits can reject new writes. No external service or async runtime
is involved.

## Coordinating writers and maintenance

Writers hold the [identity locks](../src/engine/memory_shards.rs) through
publication or rollback. This keeps a second writer from relying on
an uncommitted series definition. During preparation and installation,
writers share a batch lock. Registration holds a shared registry guard
through interning and indexing. Writers reserve capacity for new keys in
one atomic count of registered and reserved series. Registering a key
keeps its slot occupied. Unused reservations and rolled-back keys release
their slots. A failed registration takes exclusive
access during rollback to discard unused strings at the ends of the
dictionaries. Earlier strings can remain charged when a concurrent
registration needs a later ID. A flush takes exclusive access to the
batch lock to capture whole batches. After commit, the writer releases
identity locks before trying to relieve memory pressure. It keeps its
permit until that work finishes so close cannot release the directory
lock underneath it.

A foreground flush [drains writer permits](../src/engine/core_impl/utilities.rs)
before taking the maintenance lock shared by flush and refresh workers.
Otherwise a writer waiting for space could be waiting for a paused
worker. Operations that also need to exclude compaction take its lock
next. Never wait for these locks while holding the visibility lock.
Persisted updates stage file work before taking exclusive visibility
access to swap the readable state. Readers take shared access only while
capturing their view.

## Reading and indexing

An exact lookup resolves one series key. Discovery can start from metric,
label name or label pair postings, intersect candidate bitmaps, then
check live time bounds and deletion ranges. Regex selection can visit
many distinct label values. Narrow predicates reduce both the candidate
set and the cost of constructing result keys.

Time-range pruning passes candidate series IDs to the exact check.
For each candidate, the reader looks up chunk references and timestamp
indexes under one read lock. Compaction can replace segments between
candidates without invalidating the next lookup.

A label pair that identifies one series holds the ID directly. When another
series shares the pair, the index promotes it to a Roaring bitmap. Both
forms use the same portable bitmap format on disk. A chunk covering only
one timestamp needs no separate timestamp search index. Its bounds suffice
to decide whether it overlaps a query and survives deletion.

A single-series iterator captures active blocks, sealed chunks, immutable
segment references, applicable deletions and time bounds. It releases
engine locks before returning. The cursor merges overlapping inputs in
timestamp and stored-value order. It discards exact duplicates regardless
of which generation supplied them. A latest-point query examines large
upper bounds first. When the upper endpoint is visible it needs all values
tied there. When it is hidden the search must include earlier points.

The cursor decodes matching chunks as needed. Peak memory depends on
overlap, variable payloads and the requested operation. A collecting query
also owns the result vector. Most reductions maintain running state,
while exact median buffers a window. Each series in `read_many` can see
intervening changes. Use a [snapshot](recovery.md) for a common view
across series.

## From chunks to immutable segments

Sealing chooses timestamp and value encodings independently. Regular
timestamps favor fixed steps. Irregular intervals can use delta or
delta-of-delta encodings. Value choices include integer deltas, XOR of
floating-point bits, packed booleans, constant runs and length-prefixed
records. Optional Zstandard compression trades CPU for space. Codecs
preserve the original typed values and float bit patterns.

A flush writes staged segment files and their manifest, synchronizes
them and publishes the directory. Each lane's inventory identifies
required and retired segment generations. If a flush must split a lane
across segments to fit the expanded series keys, only its final segment
carries the new log checkpoint.

A full flush records the last complete batch while it holds the batch
lock and all heads are drained. Writers can refill the heads while the
flush publishes and verifies the segments. Once both lanes are durable,
the engine resets the WAL if no newer batch has committed. Otherwise it
can retire whole files before a rotation covered by the checkpoint.
It keeps the file containing the checkpoint and every later file.
The writer tracks a second checksum from the rotation and saves it at
each data sync. This lets it publish the shorter range without rereading
files or forcing a sync of later periodic writes. Once the marker is
durable, the writer lock is released before removing retired files.

The flush worker checks sealed chunks and older partitions every 250 ms.
For a small WAL it leaves the current head open for up to 20 ticks,
normally five seconds. A log of at least 4 MiB triggers a full pass on
the next tick. A writer waiting for log space can request one immediately.
Memory pressure first targets completed chunks and older partitions.
Without a WAL the worker includes current heads on every tick. These
scheduling choices leave explicit flushes and write acknowledgements
unchanged.

L0 and L1 compaction select bounded windows, preferring overlap.
Publication can wake the compactor early. It releases its lock between
passes and pauses after eight productive passes to let other work run.
Outputs go to the next level, up to L2. The merge uses the query ordering
and applies deletion ranges. Once the outputs are durable, the lane
inventory records which inputs can be retired. After a crash, recovery
keeps all complete segments until it can verify the inventory. Readers can
finish with their old references while later readers use the new index.
A background refresh reconciles the searchable view with the files.

On Unix, immutable chunk files can be memory mapped. The sole unsafe
mapping operation depends on file immutability. Retirement unlinks a
file without truncating it, and reference ownership keeps its mapping
alive. Windows uses owned buffers so file replacement can proceed. A
long-lived iterator can therefore retain storage after close. External
file changes during use violate the ownership contract.

## Deletion, retention and recovery

Deletion matches currently visible series and combines their half-open
ranges. One manifest publishes changed deletion shards across both lanes.
A deletion continues to mask later writes in its range. Retaining the
key alongside the deletion prevents reuse of an identity from reviving
old samples.

Retention filters reads and admission using the later of wall time and
the latest unmasked timestamp within the allowed skew. The engine tracks
the next timestamp that could enter the window. It refreshes the affected
series at that boundary or when the clock rolls back far enough to exclude
the current reference. Deleting a future sample can lower this reference.
Both storage modes use wall time alone to decide which samples they can
discard permanently. Disk maintenance retires expired segments and
rewrites mixed segments, checking for a clock rollback before publication.
In memory, writers periodically trim active heads and sealed chunks under
the same locks used to install a batch.
Readers that already captured a view retain the original blocks.

Opening checks the [file versions and inventories](storage-format.md)
and excludes retired inputs from the recovery view. The engine validates
deletion metadata before trimming an unpublished WAL suffix or repairing
missing indexes. It finishes interrupted segment removals after both lanes
have loaded and replay has succeeded, before starting workers. When lanes
have different checkpoints, replay starts conservatively to avoid
skipping either lane. Repeated samples are safe to merge. A broken
primary segment stops recovery. The engine never treats it as an empty
series just to get the database open.

Explicit close stops admission, drains work, flushes, applies maintenance,
checkpoints the registry and releases the lock. Workers use weak
references so the last user handle can initiate shutdown. See the
[testing guide](testing.md) for the crash and concurrency checks behind
these invariants.
