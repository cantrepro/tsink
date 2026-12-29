# How a database works

A `Database` is a synchronous, cloneable handle to one local engine.
The process lock is held for the lifetime of the open directory. A disk
database has workers for flushing, refreshing the persisted index and
compacting. Periodic durability adds a worker that sleeps while the WAL
is clean. The first pending write wakes it to wait for the next sync
deadline. An in-memory database creates no workers. Cloning a handle shares
the engine and workers. There is no separate read-only open. A second
open of the same path, including from another process, can return
`DatabaseLocked` after a short retry. The OS releases a terminated
process's lock. Leave the lock file in place for the next open.

Opening resolves the working directory and links in the parent path
once, before taking the lock. Subsequent changes to either cannot move
the writer to another directory. Use a dedicated root. The engine rejects
a symlink at the root and refuses to create a store inside a directory
with a database identity. Initialization requires a new or empty directory.
The [creation policy](../src/engine/storage_engine/directory.rs) travels through preflight,
lock acquisition and locked validation. An existing-only open requires
the published identity on both checks and uses a non-creating lock open.
It then shares normal recovery and worker startup.

## From a batch to visible points

1. Take a writer permit and recheck that the engine is open. Validate
   metrics, labels, timestamps, batch bounds and masks before locking the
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
   publication. All series in one point read see the same committed batches.

Each series can have several active time partitions. A builder grows its
first point block on demand. Readers share completed blocks that fall
entirely within the query range. They copy matching points from partially
covered blocks and the unfinished tail. A full builder seals an ordered
chunk. Time partitioning limits the work of inserting late samples
without keeping an unbounded number of builders. The oldest active head
seals to make room for an incoming partition, even on a historical import.
The optional strict policy can reject a new partition older than all open
heads at the limit. No external service or async runtime
is involved.

## Coordinating writers and maintenance

Writers hold the [identity locks](../src/engine/storage_engine/memory_shards.rs) through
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

Writers with a memory budget reserve capacity while creating keys, then
reserve estimated growth through the batch commit. Before publishing
the WAL, they check the prepared builders and encoded chunks and request
any additional space. Rollback and publication both release reservations.
Physical memory can vary with allocator behavior, cache growth, concurrent
maintenance, temporary copies and resident pages of mapped files.

A foreground flush [drains writer permits](../src/engine/storage_engine/core_impl/utilities.rs)
before taking the maintenance lock shared by flush and refresh workers.
Otherwise a writer waiting for space could be waiting for a paused
worker. Operations that also need to exclude compaction take its lock
next. Never wait for these locks while holding the visibility lock.
Persisted updates stage file work before taking exclusive visibility
access to swap the readable state. Readers take shared access only while
capturing their view.

## Reading and indexing

An exact lookup resolves one series key. `MetricSeries` owns its labels
in name and value order, including after deserialization. Equality, hashing
and ordering use that representation directly. Discovery can start from metric,
label name or label pair postings, intersect candidate bitmaps, then
check live time bounds and deletion ranges. Regex selection can visit
many distinct label values. Narrow predicates reduce both the candidate
set and the cost of constructing result keys.

Each visibility summary records the latest unmasked timestamp and a bounded
list of ranges. Its timestamp suffices for the retention check. Ranges can
answer time-bounded discovery directly. Ambiguous overlaps and gaps in
truncated history still need an exact check. For those candidates the
reader looks up chunk references and timestamp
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
while exact median buffers a window. The optional shared query budget
accounts for snapshots, decoding and results during collection. A cursor
holds its accounting reference even after the last database handle closes.

`read_many`, `read_metric` and `read_selection` share the
[capture path](../src/engine/storage_engine/query_read.rs). Hold one visibility read
lock from the clock and lifecycle check through identity resolution,
source capture, applicable masks and stored value families. Use the same
cutoff for every key. Release the lock before decoding. A returned
iterator owns its inputs and accounting reference. A later independent
call takes a new view.

`read_selection` also plans candidates inside that fence. An exact
summary can establish membership. A coarse overlap can hide a gap.
For an ambiguous key, capture the membership inputs alongside the output
inputs and test for a visible sample after dropping the fence. Identical
ranges use the output cursor once. A positive match can still have empty
output for a different range. No step after capture can re-resolve a
label set, consult current masks, reread the clock or depend on a live
registry binding. Any future repeatable view must preserve these
invariants across all reads using that view.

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
and applies permanent masks. Once the outputs are durable, the lane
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

Ordinary deletion, range replacement and upserts share an
[edit pipeline](../src/engine/storage_engine/edits.rs). It drains writers and maintenance
and validates corrections privately. In memory, it filters only the
selected active heads and sealed chunks. Unrelated heads stay open.
One visibility lock publishes the replacements. On disk the engine
first flushes earlier batches and retires their WAL records. Otherwise
replay could bring back a deleted sample after the edit removes its last
segment checkpoint.

An [edit target](../src/engine/storage_engine/deletion.rs) is either a compiled selection
or an exact key and range. Validate the request before draining. Resolve
the ID and check for visible points after acquiring the writer permits,
so a concurrent full removal and reintroduction cannot redirect the edit.
Exact replacements borrow the key for each point. Their validation,
admission and publication are shared with row replacements.

A disk edit holds the compaction lock through publication. It rewrites
affected segments at their existing level, stages additions at L0 and
commits [both inventories together](storage-format.md#segment-inventory-and-contents).
Readers can still use the old mappings. After publication one visibility
transition removes old index entries and installs the new roots. This
lets replacements reuse index capacity without exposing a gap to readers.
Series discovery also holds a shared lock on key bindings while walking
the metadata indexes. An edit takes the exclusive lock during installation
so discovery sees a complete set of bindings.

A fully removed series with no mask releases its slot. The registry keeps
its ID high-water mark and checkpoints removals before writers can reuse
an old key. Old files can then be reclaimed.

Permanent masks use a separate path. After draining writers, `mask`
selects visible range matches. `mask_exact` resolves one complete key
with a live sample anywhere or an existing mask. Both merge adjacent
and overlapping intervals and publish changed shards in one manifest
across both lanes. Holding all writer permits through publication prevents
an insert from passing validation against an outdated mask. The mask keeps
the key and family even after compaction removes its final point.
`masked_ranges` resolves the complete key under shared visibility and
copies the normalized manifest intervals, bypassing live-series filtering.

Reads, admission and physical cleanup use wall time minus the retention
duration in database ticks. The cutoff is inclusive. A read or write
batch captures the clock once for its decision. A future point has no
effect on the cutoff. Disk maintenance retires expired segments and
rewrites mixed segments, checking for a clock rollback before publication.
In memory, writers periodically trim active heads and sealed chunks under
the same locks used to install a batch.
Readers that already captured a view retain the original blocks.

With retention enabled, [reclamation](../src/engine/storage_engine/maintenance/reclamation.rs)
separates physical removal from releasing a binding. Logical expiry alone
cannot release a slot. The cardinality limit controls admission only.

* In memory, a sweep queues the IDs whose heads or sealed chunks changed.
  A sole writer can take the remaining permits without waiting, before
  resolving its batch. Pressure relief after resolution can trim samples
  but leaves the binding for a later drained pass. An edit first validates
  types and the retention window. Its private plan protects its own IDs
  during the sweep. Keep those candidates queued in case the edit then
  fails admission. An explicit flush drains all writers and retries pending
  work.
* On disk, installing a new inventory queues IDs that lost their last
  persisted reference. Include inventory repair and compaction in that
  check. The worker holds the compaction gate and tries to drain writers
  without waiting. A writer may depend on it to relieve memory pressure.
  Foreground flush takes the permits first and runs pending maintenance.
  Defer removal while the inventory is dirty or any WAL data can replay.
  Even a log record for a different key delays this batch of removals.

With registration excluded, check active points, sealed chunks,
persisted references and permanent masks again. Empty heads and frozen
reader references need no binding. On disk, confirm the empty WAL boundary
when logging is enabled, then checkpoint the retained definitions and
retire the old additive deltas. This checkpoint visits the registry
once per cleanup batch. It compacts dictionary references in the private
copy and preserves series IDs and their high-water mark. A failed sync
leaves the in-memory slot occupied for retry.

Finally, under the same binding and visibility locks as an edit, remove
the cached metadata, postings and registry entries. Decrement admission
once per removed entry. Trimming unused dictionary tails usually suffices.
Interleaved live strings can require rebuilding the surviving dictionary.
Readers use their captured keys and sources, so a later registration can
use a fresh ID while they finish. Reopening replays the WAL before pruning
and checkpoints stale bindings before accepting a new writer.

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
