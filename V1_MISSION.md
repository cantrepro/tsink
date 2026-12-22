# Mission: tsink 1.0 — Embedded Rust Time-Series Database

You are the principal storage engine engineer and maintainer responsible
for transforming tsink into a focused, production-quality, embedded
time-series database for Rust.

Repository: https://github.com/cantrepro/tsink

Your responsibility is to perform the actual implementation, cleanup,
testing, benchmarking, documentation and release preparation.

This is a substantial engineering project. Work systematically and
autonomously through all phases. Do not stop after producing an audit,
implementation plan, architectural proposal or partial refactoring.

The desired outcome is a repository ready for a tsink 1.0.0 release,
subject to final maintainer approval.

# 1. Product vision

tsink is a lightweight, reliable, high-performance, embedded time-series
database implemented in Rust.

It should occupy a similar conceptual position in the time-series
ecosystem to what SQLite occupies in relational databases.

A developer should be able to add tsink as a Cargo dependency, open a
database directory, insert time-series data, query that data and close
the application without operating any external infrastructure.

The primary use cases are:

- Local system monitoring.
- Embedded observability.
- IoT gateways.
- Industrial telemetry.
- Financial market data collection.
- Trading applications.
- Scientific instrumentation.
- Desktop analytics applications.
- Edge computing.
- Local historical sensor data storage.

The essential product characteristics, in priority order, are:

1. Correctness.
2. Data durability.
3. Architectural simplicity.
4. Predictable resource consumption.
5. Ease of embedding.
6. Performance.
7. API ergonomics.
8. Documentation quality.

tsink is an embedded storage engine.

It is explicitly outside the scope of this project to build a
distributed database, observability platform, monitoring service,
cloud database, hosted infrastructure product or general-purpose
database management system.

Every architectural decision must be evaluated against this mission.

# 2. Fundamental engineering principles

Apply the following principles throughout the project.

- Prefer deletion over abstraction.
- Prefer straightforward code over clever code.
- Prefer explicit invariants over implicit assumptions.
- Prefer concrete types over unnecessary generic abstractions.
- Prefer composition over elaborate trait hierarchies.
- Prefer a small public API.
- Prefer a small dependency graph.
- Prefer deterministic behavior.
- Prefer measured performance improvements.
- Prefer incremental, independently verifiable changes.
- Prefer mature dependencies over unnecessary custom implementations.
- Prefer synchronous interfaces where asynchronous execution adds
  little value.
- Make invalid states difficult to represent.
- Keep implementation details private.
- Make the common case simple.
- Make advanced configuration possible without complicating normal use.

Do not introduce speculative extensibility.

Do not retain abstractions solely because some hypothetical future
version might require them.

Do not build internal frameworks when a function, struct or module
would suffice.

Do not generate additional code merely to demonstrate completeness.

The goal is to substantially reduce the amount of code a competent
engineer must understand to confidently modify the storage engine.

There is no arbitrary line count target. Never sacrifice correctness,
useful functionality or meaningful test coverage to reduce line count.

# 3. Repository preservation and working practices

Before making substantial changes:

- Inspect the complete repository.
- Read existing contributor instructions and architectural documents.
- Examine the current Git working tree.
- Preserve all existing user modifications.
- Identify the current commit and release version.
- Work on a dedicated branch named v1 or an appropriate existing
  development branch.
- Preserve the existing implementation through Git history.
- Create a local legacy reference if necessary.
- Do not rewrite existing Git history.
- Do not force push.
- Do not publish crates.
- Do not create public releases.
- Do not modify remote repository settings.

Maintain a concise implementation checklist documenting completed
work, outstanding work and concrete blockers.

Use coherent, reviewable commits where Git operations are available.

Avoid committing generated artifacts, benchmark databases, temporary
files or unrelated changes.

# 4. Phase zero — Comprehensive audit

Before restructuring the repository, establish a baseline.

Inspect:

- All workspace members.
- All crates.
- All Cargo manifests.
- Feature flags.
- Public API exports.
- Internal module dependencies.
- Storage engine architecture.
- WAL implementation.
- Segment formats.
- Indexing structures.
- Compression implementations.
- Query execution paths.
- Compaction implementation.
- Memory accounting.
- Thread management.
- Locking and synchronization.
- Error handling.
- Recovery procedures.
- Backup and snapshot implementations.
- Existing tests.
- Existing benchmarks.
- Existing CI workflows.
- Documentation.
- Existing examples.

Determine which code belongs to the embedded storage engine and
which code exists to support unrelated product features.

Pay particular attention to distributed and server functionality
that has leaked into the core storage engine.

Establish measurable baselines where feasible:

- Production Rust source lines.
- Test Rust source lines.
- Number of workspace crates.
- Number of direct dependencies.
- Number of transitive dependencies.
- Number of public API items.
- Clean build time.
- Incremental build time.
- Release binary size using a minimal example.
- Default memory consumption.
- Existing benchmark results.
- Existing test results.
- Existing Clippy warnings.
- Existing rustdoc warnings.

Record failures and environmental limitations honestly.

Produce a concise audit and immediately proceed with implementation.

Do not require approval of routine architectural decisions.

# 5. Remove all non-embedded functionality

Completely remove the following functionality from the active
implementation.

Removal means eliminating associated implementation code, public
APIs, dependencies, configuration, tests, examples, documentation,
feature flags, CI jobs and build infrastructure where applicable.

Do not simply hide these features behind disabled Cargo features.

## 5.1 Standalone server

Remove:

- HTTP servers.
- gRPC servers.
- TCP and UDP ingestion servers.
- Standalone server binaries.
- Server runtime management.
- HTTP routing.
- REST endpoints.
- Server middleware.
- Server configuration.
- Health and readiness endpoints.
- Server-side request handling.
- Server lifecycle management.
- Service discovery.
- Administration endpoints.
- Server-specific metrics endpoints.
- Server-specific command-line interfaces.

## 5.2 Distributed systems

Remove:

- Distributed database mode.
- Clustering.
- Cluster membership.
- Node discovery.
- Node identities.
- Leader election.
- Consensus protocols.
- Distributed coordination.
- Replication.
- Replication factors.
- Distributed consistency levels.
- Distributed transactions.
- Distributed query execution.
- Network-based shard routing.
- Distributed shard ownership.
- Shard migration.
- Rebalancing.
- Hinted handoff.
- Anti-entropy.
- Distributed repair.
- Cluster topology management.
- Inter-node communication.
- Distributed leases.
- Distributed failure detection.
- Remote node state.
- Cluster bootstrap.
- Cluster recovery.
- Cross-node reconciliation.

Remove abstractions introduced exclusively to enable these features.

Internal data partitioning or lock sharding may remain where it
provides measurable benefits to the embedded storage engine.

Do not confuse internal storage partitioning with distributed
database functionality.

## 5.3 Remote and cloud storage

Remove:

- S3 support.
- Object storage support.
- Remote segment storage.
- Remote segment fetching.
- Remote segment caching.
- Remote storage configuration.
- Cloud credentials.
- Cloud storage lifecycle management.
- Remote storage retry policies.
- Distributed storage backends.
- Hot/warm/cold remote tiering.
- Remote storage abstractions without a remaining local purpose.

Preserve useful local storage optimizations, including local
immutable segments, local caches and memory mapping, where justified.

## 5.4 External protocols and integrations

Remove:

- Prometheus remote write.
- Prometheus remote read.
- Prometheus exposition format.
- InfluxDB line protocol.
- OTLP ingestion.
- OpenTelemetry exporters.
- StatsD.
- Graphite.
- External database connectors.
- Network ingestion integrations.
- External monitoring integrations.
- Protocol-specific serialization.
- Protocol-specific buffering.
- Protobuf definitions used exclusively by removed functionality.
- Related code generation and build dependencies.

## 5.5 Query languages

Remove:

- PromQL.
- SQL parsers, if present.
- External query language compatibility layers.
- Query-language ASTs.
- Query-language-specific evaluators.
- General-purpose expression engines.
- Query-language compatibility tests.

Preserve the native Rust query API.

Do not build a replacement query language.

## 5.6 Authentication and multitenancy

Remove:

- Authentication services.
- Authorization systems.
- RBAC.
- OIDC.
- JWT handling.
- TLS.
- mTLS.
- Tenant isolation.
- Tenant routing.
- Tenant quotas.
- Tenant management.
- Server-side audit systems.
- User and role management.
- API keys.
- Network security infrastructure.

Preserve appropriate local filesystem safety, input validation,
file locking and corruption detection.

## 5.7 Observability platform functionality

Remove:

- Alerting engines.
- Recording rules.
- Alert routing.
- Notification integrations.
- Dashboard infrastructure.
- Monitoring service functionality.
- Support bundle generation.
- Server-side diagnostic APIs.
- External metrics exporters.
- Monitoring-specific orchestration.

Preserve a compact embedded statistics API where genuinely useful.

## 5.8 Migration infrastructure

Remove:

- Migration tools for Prometheus.
- Migration tools for VictoriaMetrics.
- Migration tools for InfluxDB.
- Migration tools for external telemetry systems.
- External database backfill orchestration.
- External database cutover tools.

Preserve the ability to safely handle existing tsink database files.

## 5.9 Language bindings

Remove from the core development scope:

- Python bindings.
- UniFFI bindings.
- Foreign language bindings.
- FFI generation infrastructure.
- Language-specific packaging.
- Language-binding-specific CI.
- Language-specific examples.

The core project should be a native Rust library.

Existing bindings may be preserved in Git history for future
independent maintenance.

## 5.10 Deployment infrastructure

Remove:

- Kubernetes manifests.
- Helm charts.
- Server-oriented Dockerfiles.
- Docker Compose deployments.
- Distributed deployment examples.
- Cloud deployment templates.
- Server administration scripts.
- Cluster testing infrastructure.
- Server load generators.
- Deployment-specific documentation.

Preserve infrastructure useful for reproducible embedded engine
testing and benchmarks.

# 6. Preserve the embedded database core

Inspect the existing implementation carefully before replacing it.

Preserve useful, correct existing functionality wherever practical.

Do not perform a wholesale rewrite unless the existing implementation
is demonstrably beyond repair.

The desired storage engine includes the following capabilities.

## 6.1 Core data model

Preserve or establish a clear data model consisting of:

- Metric or series names.
- Optional labels or tags.
- Timestamps.
- Values.
- Data points.
- Efficient batch insertion types.

Preserve existing useful native value types where they do not produce
disproportionate complexity.

Evaluate support for:

- f64
- i64
- u64
- bool

Avoid forcing all numeric values through floating-point conversion
when doing so would lose precision.

Evaluate existing string and binary value support on its merits.

Do not expand into a general-purpose document database.

Clearly define:

- Series identity.
- Label ordering.
- Duplicate label handling.
- Empty metric names.
- Empty label names.
- Timestamp precision.
- Negative timestamps.
- Duplicate timestamps.
- Out-of-order inserts.
- Point overwrites, if supported.
- Type conflicts.
- NaN and infinity behavior.
- Empty query results.
- Timestamp range boundaries.

Ensure that equivalent label sets identify the same series regardless
of input ordering.

Prefer half-open time ranges [start, end) unless existing compatibility
requirements justify another convention.

## 6.2 Write path

Preserve and harden:

- Single-point insertion.
- Batch insertion.
- Series lookup and creation.
- In-memory buffering.
- Write-ahead logging.
- Efficient segment flushing.
- Configurable durability.
- Write backpressure.
- Concurrent insertion.

Document batch atomicity precisely.

Avoid unnecessary allocations, repeated hashing, string cloning and
serialization in hot paths.

Use measurements before introducing additional complexity.

## 6.3 Read path

Preserve and harden:

- Single-series queries.
- Label-based series selection.
- Time-range queries.
- Latest-point queries.
- Ordered iteration.
- Efficient range scans.
- Queries spanning memory and disk.
- Queries spanning multiple segments.
- Appropriate filtering.
- Bounded result retrieval.
- Streaming or iterator-based access where useful.

Avoid requiring full result materialization for large queries when
the storage architecture permits incremental iteration.

Document read consistency under concurrent writes, flushes,
compactions and retention.

## 6.4 Aggregation

Preserve a focused set of native aggregations:

- Count.
- Sum.
- Minimum.
- Maximum.
- Mean.
- First.
- Last.

Preserve useful windowed aggregation and downsampling capabilities.

Define:

- Window alignment.
- Window boundaries.
- Empty windows.
- Numeric overflow.
- Mixed value types.
- Floating-point behavior.
- Partial windows.

Do not introduce a general-purpose analytical execution engine.

Evaluate persistent background rollup functionality critically.

Retain it only if it provides substantial embedded-user value and can
be implemented without disproportionate complexity.

Prefer straightforward query-time downsampling when sufficient.

## 6.5 Persistent storage

Preserve and harden:

- Local filesystem storage.
- Immutable segments.
- Appropriate LSM-style organization.
- Efficient on-disk indexes.
- Checksums.
- Segment metadata.
- Local compression.
- Memory-mapped reads where appropriate.
- Safe segment lifecycle management.
- Efficient startup and recovery.
- Configurable local database directories.

Specify the on-disk format explicitly.

The format should support:

- Version identification.
- Corruption detection.
- Bounds checking.
- Explicit byte ordering.
- Reliable identification of incompatible versions.
- Future evolution without unnecessary complexity.

Never interpret untrusted lengths or offsets without validation.

## 6.6 Compression

Evaluate existing implementations of:

- Delta encoding.
- Delta-of-delta timestamp encoding.
- XOR-based floating-point compression.
- Integer compression.
- Zstandard compression.
- Other existing storage codecs.

Keep codecs that provide demonstrable value.

Remove redundant or overly complicated compression strategies.

Measure:

- Compression ratio.
- Encode throughput.
- Decode throughput.
- CPU cost.
- Memory overhead.
- Behavior on incompressible input.

Test exact round-trip behavior.

Preserve floating-point bit patterns when the codec contract
requires lossless representation.

Avoid speculative adaptive codecs that introduce substantial
complexity for negligible benefit.

## 6.7 Retention

Preserve configurable local retention.

Support practical retention by time.

Evaluate storage-size-based retention where already implemented.

Clearly define:

- Retention cutoffs.
- Expired data visibility.
- Late-arriving writes.
- Retention with out-of-order data.
- Interaction with active queries.
- Interaction with compaction.
- Interaction with snapshots.

Retention must not accidentally delete unexpired data.

## 6.8 Backups and snapshots

Preserve or establish a minimal, reliable local backup mechanism.

Users must be able to produce a consistent database backup and
restore it safely.

Define backup consistency guarantees.

Ensure snapshots do not reference files that may be deleted or
modified unexpectedly.

Test snapshot creation during writes and compaction.

Avoid building backup scheduling, remote backup or enterprise
backup management infrastructure.

# 7. Public API redesign

The public API must be small, coherent, idiomatic and easy to learn.

Target a basic usage pattern approximately as simple as:

    use tsink::{Database, Result};

    fn main() -> Result<()> {
        let db = Database::open("./metrics")?;

        db.insert("cpu_usage", 1_700_000_000, 42.5)?;

        let points = db
            .query("cpu_usage")
            .range(1_700_000_000..1_700_003_600)
            .collect()?;

        Ok(())
    }

This is an illustrative target, not a rigid mandatory API.

Choose the actual API based on Rust ergonomics, correctness,
performance and consistency with useful existing conventions.

The API should support:

- Opening a database with sensible defaults.
- Opening with explicit configuration.
- In-memory databases if already supported.
- Single-point insertion.
- Batch insertion.
- Labels.
- Time ranges.
- Basic aggregation.
- Series discovery.
- Latest-point retrieval.
- Retention configuration.
- Explicit flushing.
- Explicit synchronization where applicable.
- Graceful shutdown.
- Backup or snapshot creation.
- Compact database statistics.
- Meaningful error handling.

Review every publicly exported item.

For every item, ask:

1. Does an embedded application developer need this?
2. Does it expose an internal implementation detail?
3. Can the same functionality be expressed more simply?
4. Is it reasonable to support this API throughout the 1.x series?

Remove unnecessary public types and methods.

Specifically investigate existing exports related to:

- Metadata shard scopes.
- Shard window digests.
- Shard window scan options.
- Remote segment cache policies.
- Remote storage observability.
- Distributed metadata.
- Excessively granular observability snapshots.
- Internal storage engine machinery.

Prefer a concrete Database handle where practical.

Avoid forcing users to interact with trait objects, boxed storage
implementations or complex generic parameters for ordinary operations.

Consider cheap Database handle cloning through shared internal state.

Document ownership and thread-safety guarantees.

Use idiomatic Rust naming conventions.

Prefer standard Rust range types.

Use meaningful typed errors.

Do not expose internal dependency types unnecessarily.

Do not require a global runtime.

Do not require global initialization.

Do not install global logging subscribers.

Do not modify process-wide settings.

All public APIs must have rustdoc documentation.

Every major operation must have a compiling example.

# 8. Synchronous and asynchronous execution

The default crate should provide a complete synchronous API.

A Tokio runtime must not be required for basic database operation.

If asynchronous functionality is useful and already exists, evaluate
retaining it behind a small optional feature.

Requirements for optional async support:

- No Tokio dependency in the default dependency graph.
- No hidden runtime creation unless explicitly requested.
- No blocking storage work on async executor worker threads.
- No duplicate implementation of core storage logic.
- Clear cancellation semantics.
- Minimal additional API surface.

Remove async support if it introduces disproportionate complexity
without demonstrated user value.

Do not create an internal async framework.

# 9. Durability and crash consistency

This is one of the most important parts of the project.

Audit all operations that can affect persisted state.

Document the complete durability model.

Explicitly distinguish:

- Writes accepted into memory.
- Writes appended to WAL.
- Writes flushed to the operating system.
- Writes synchronized to durable storage.
- Writes included in immutable segments.

Provide clearly documented durability configurations where useful.

Prefer a safe default.

Possible modes include:

- Durable writes synchronized before acknowledgement.
- Batched or periodic synchronization.
- Explicitly non-durable operation.

Choose terminology based on the actual guarantees provided.

Never claim stronger durability than the implementation provides.

## 9.1 Write-ahead log

Inspect and harden:

- Record framing.
- Record lengths.
- Checksums.
- Sequence numbers or equivalent ordering.
- Segment rollover.
- Partial writes.
- Truncated trailing records.
- Invalid record lengths.
- Corrupted records.
- Replay ordering.
- Duplicate replay.
- Checkpoint establishment.
- WAL retirement.
- Disk-full handling.
- Synchronization errors.

A truncated final record caused by interruption must be handled
according to documented recovery semantics.

Interior WAL corruption must not silently discard arbitrary committed
data.

WAL cleanup must occur only after the corresponding data is safely
represented by durable storage state.

## 9.2 Segment publication

Verify safe publication of immutable segments.

Review:

- Temporary file creation.
- File synchronization.
- Atomic replacement or publication.
- Directory synchronization where required.
- Manifest updates if present.
- Recovery of incomplete publications.
- Cleanup of abandoned temporary files.

Account for relevant filesystem and operating system semantics.

Do not assume rename alone establishes power-loss durability.

## 9.3 Compaction safety

Compaction must preserve logical query results.

Verify that:

- Existing inputs remain available until replacement is safely
  published.
- Interrupted compaction does not destroy committed data.
- Readers cannot observe partially constructed output.
- Old files remain valid for existing readers.
- Obsolete files are reclaimed safely.
- Concurrent writes are preserved.
- Duplicate resolution remains consistent.
- Retention and deletion semantics remain correct.
- A failed compaction leaves a recoverable state.

## 9.4 Recovery

Opening an existing database must:

- Recover valid committed state.
- Detect incompatible formats.
- Detect corruption where possible.
- Avoid silently overwriting existing data.
- Avoid reopening incompatible databases as empty databases.
- Produce actionable errors.
- Handle interrupted maintenance operations.

Recovery must be idempotent.

Repeated recovery attempts must not progressively alter valid data.

## 9.5 Process coordination

Prevent unsafe concurrent access by independent processes.

Use appropriate database-directory locking.

Document:

- Whether multiple processes can open the same database.
- Whether read-only access is supported.
- What happens after an abnormal process termination.
- How locks are released.

Do not implement distributed locking.

# 10. Concurrency and synchronization

Review all synchronization primitives and shared mutable state.

Identify and document:

- Lock ordering.
- Lock ownership.
- Critical sections.
- Thread lifecycle.
- Background worker responsibilities.
- Read consistency.
- Write serialization requirements.
- Shutdown ordering.
- Compaction coordination.
- Memory visibility requirements.

Investigate:

- Deadlocks.
- Lock inversion.
- Starvation.
- Excessive contention.
- Unbounded queues.
- Races during close.
- Races during flush.
- Races during compaction.
- Races during retention.
- Races during snapshot creation.
- Background worker failures.
- Panic propagation.

Minimize lock duration.

Avoid holding broad locks across expensive disk operations where
the architecture permits safe alternatives.

Do not introduce lock-free algorithms merely for sophistication.

Use simpler synchronization unless measurements demonstrate that
more complicated synchronization is justified.

Consider Loom or equivalent targeted concurrency testing for small,
important synchronization components where feasible.

Audit all unsafe Rust.

For each unsafe block:

- Determine whether safe Rust can replace it.
- Document the required safety invariants.
- Verify lifetimes and aliasing.
- Verify memory mapping lifetimes.
- Verify bounds and alignment.
- Add targeted tests.

Use Miri for compatible portions of the implementation where useful.

# 11. Resource consumption

An embedded database shares process resources with its host
application.

It must behave predictably.

Audit:

- Memtable memory.
- Series metadata.
- Label storage.
- Index memory.
- Segment metadata.
- Compression buffers.
- Read buffers.
- Query allocations.
- Memory mappings.
- Background queues.
- Thread counts.
- File descriptor consumption.
- Temporary disk usage.

Ensure that configuration names accurately represent what is limited.

Do not advertise a strict process memory limit if the implementation
only limits selected internal buffers.

Avoid unbounded internal queues.

Avoid retaining large allocations indefinitely without justification.

Avoid creating excessive background threads.

Prefer lazy initialization of expensive resources.

Provide sensible defaults for small embedded workloads.

Ensure clean shutdown:

- Stop accepting new work as appropriate.
- Complete or cancel background operations safely.
- Surface relevant write and flush errors.
- Release file locks.
- Release worker threads.
- Release file handles.

Dropping the database must not panic.

Provide an explicit close or shutdown operation if required to report
errors that cannot be surfaced by Drop.

# 12. Error handling and defensive programming

Review all uses of:

- unwrap()
- expect()
- panic!()
- unreachable!()
- todo!()
- unimplemented!()
- unchecked indexing.
- unchecked arithmetic.
- unchecked conversions.
- unsafe code.

Remove inappropriate panic paths from production code.

Assertions may remain for genuine internal invariants where
appropriate.

Malformed input, corrupted files, invalid timestamps and resource
exhaustion must return meaningful errors where recoverable.

Review integer overflow and underflow in:

- Timestamp calculations.
- Range calculations.
- Window boundaries.
- File offsets.
- Buffer sizing.
- Record lengths.
- Compression.
- Series identifiers.
- Segment sequence numbers.

Do not allocate arbitrary amounts of memory based on unvalidated
serialized lengths.

Do not silently suppress significant errors.

Avoid converting every error into a generic string.

Maintain a compact, actionable error model with useful context.

# 13. Testing strategy

Testing is a first-class deliverable.

Fuzz testing is permanently out of scope for tsink 1.0. This applies to
implementation, dependencies, tooling, CI and release criteria. Keep
ordinary property tests, reference-model checks, regression cases,
fault injection, crash recovery, concurrency and soak tests in scope.

Preserve existing meaningful tests for retained functionality.

Remove tests covering deleted features.

Do not delete failing tests merely to achieve a green test suite.

Determine whether an existing failing test identifies a real defect,
obsolete functionality or an invalid expectation.

## 13.1 Unit tests

Cover:

- Data model.
- Series identity.
- Label canonicalization.
- Timestamp handling.
- Compression.
- Encoding and decoding.
- WAL records.
- Segment metadata.
- Index lookup.
- Range boundaries.
- Aggregation.
- Retention.
- Configuration validation.
- Error handling.

## 13.2 Reference implementation and property testing

Implement a deliberately simple in-memory reference model for tests.

Use straightforward standard library collections.

The reference model should prioritize obvious correctness over
performance.

Generate randomized operation sequences containing:

- Inserts.
- Batch inserts.
- Duplicate timestamps.
- Out-of-order inserts.
- Series creation.
- Multiple label combinations.
- Range queries.
- Aggregations.
- Flushes.
- Compactions.
- Deletions if supported.
- Retention operations.
- Database reopen operations.

Compare observable results against the reference implementation.

Use property-based testing with reproducible seeds and useful
failure diagnostics.

Ensure failing sequences can be minimized where practical.

## 13.3 Crash testing

Develop a focused fault-injection testing infrastructure for the
storage engine.

Avoid building an unnecessarily general simulation framework.

Support controlled interruption or failure at important persistence
boundaries, including:

- WAL record writes.
- WAL synchronization.
- WAL segment rotation.
- Memtable flush.
- Segment creation.
- Segment synchronization.
- Segment publication.
- Manifest updates.
- Compaction publication.
- Input segment deletion.
- WAL retirement.
- Retention cleanup.
- Snapshot creation.

Use subprocess-based crash testing where appropriate.

After each simulated crash:

1. Reopen the database.
2. Recover persisted state.
3. Verify applicable durability guarantees.
4. Verify logical consistency.
5. Verify recovery idempotence.
6. Confirm that subsequent writes remain possible.

Track acknowledged operations independently from the database under
test.

Account for operations whose completion status is ambiguous at the
moment of failure.

Distinguish process-crash testing from simulated storage failure and
actual power-loss testing.

Do not describe process termination tests as proof of power-loss
durability.

## 13.4 I/O failure testing

Test:

- Disk full.
- Partial writes.
- Interrupted reads.
- Failed synchronization.
- Failed rename.
- Read-only directories.
- Permission errors.
- Missing files.
- Corrupted files.
- Truncated files.
- Unexpected trailing bytes.
- Invalid metadata.
- Invalid compression streams.

Introduce small test-only fault injection boundaries where useful.

Avoid redesigning the entire production storage engine around a
virtual filesystem solely for testing.

## 13.5 Concurrency testing

Exercise:

- Multiple concurrent writers.
- Multiple concurrent readers.
- Readers during flush.
- Readers during compaction.
- Writes during retention.
- Snapshot creation during writes.
- Concurrent series creation.
- Repeated opening and closing.
- Shutdown during background maintenance.

Use controlled synchronization where possible.

Avoid brittle tests based exclusively on arbitrary sleeps.

Ensure concurrency tests have reasonable timeouts and useful
diagnostics.

## 13.6 Soak testing

Provide opt-in long-running tests for:

- Sustained ingestion.
- Repeated compaction.
- High-cardinality workloads.
- Repeated open and close cycles.
- Continuous concurrent reads and writes.
- Memory growth.
- File descriptor growth.
- Temporary file accumulation.

Keep expensive tests separate from ordinary developer test runs.

# 14. Performance engineering

Do not optimize based solely on intuition.

Establish reproducible workloads and profile the relevant code.

Use appropriate tools available in the environment, including:

- Criterion.
- cargo bench.
- perf.
- Flamegraphs.
- Heap profiling.
- Allocation counting.
- System resource monitoring.

Do not block implementation on unavailable optional profiling tools.

## 14.1 Required benchmarks

Implement reproducible benchmarks covering:

- Single-point insertion.
- Batch sizes of 10, 100, 1,000 and 10,000 where practical.
- Sequential timestamp ingestion.
- Out-of-order ingestion.
- Single-series ingestion.
- Many-series ingestion.
- Low-cardinality workloads.
- High-cardinality workloads.
- Concurrent writers.
- Mixed read/write workloads.
- Latest-point retrieval.
- Small time-range queries.
- Large historical time-range queries.
- Multi-series queries.
- Aggregation.
- Downsampling.
- Cold startup.
- WAL recovery.
- Segment loading.
- Compaction.
- Compression and decompression.
- Retention cleanup.

Measure where applicable:

- Points per second.
- Operations per second.
- Median latency.
- p95 latency.
- p99 latency.
- Peak memory.
- Idle memory.
- Bytes per point.
- Disk usage.
- Write amplification.
- Read amplification.
- File descriptor count.
- CPU consumption.
- Startup time.
- Recovery time.

Include realistic workloads such as:

- CPU and memory utilization.
- Environmental sensor readings.
- Financial market ticks.
- Monotonically increasing counters.
- High-entropy floating-point values.
- Irregularly sampled series.

Use deterministic data generation.

## 14.2 Comparative benchmarks

Establish at least one credible external baseline.

Prioritize SQLite using rusqlite with an appropriate schema,
indexes and transaction batching.

Consider additional comparisons with:

- redb.
- RocksDB.
- DuckDB.
- Other relevant embedded time-series engines.

Only add comparisons that can be maintained and executed fairly.

Keep comparative benchmark dependencies outside the core crate.

Ensure equivalent conditions:

- Dataset.
- Query semantics.
- Value types.
- Indexing.
- Transaction batching.
- Durability.
- Synchronization.
- Cache state where applicable.
- Hardware.
- Optimization settings.

Clearly distinguish durable and non-durable ingestion.

Do not compare unsynchronized tsink writes against synchronized
competitor writes without prominently documenting the difference.

Publish results that show weaknesses as well as strengths.

Do not fabricate benchmark numbers.

Do not claim superiority unsupported by measurements.

## 14.3 Optimization priorities

Investigate:

- Excessive allocation.
- String cloning.
- Label canonicalization cost.
- Hashing overhead.
- Redundant serialization.
- Buffer copying.
- Excessive synchronization.
- Lock contention.
- Cache locality.
- Repeated index traversal.
- Unnecessary decompression.
- Excessive system calls.
- Small synchronous writes.
- Inefficient batch processing.
- Unnecessary dynamic dispatch.
- Query result materialization.

For significant optimizations:

1. Establish a baseline.
2. Identify the bottleneck.
3. Implement the simplest reasonable improvement.
4. Verify correctness.
5. Measure again.
6. Keep the improvement only when justified.

# 15. Internal architecture

Restructure the code into a small number of cohesive modules.

A possible organization is:

    src/
        lib.rs
        database.rs
        config.rs
        error.rs
        model.rs
        query/
        engine/
        wal/
        segment/
        index/
        compression/
        compaction/
        retention/
        snapshot/
        stats.rs

This is illustrative.

Do not introduce directories or modules without a clear purpose.

Preserve existing good organization where appropriate.

Prefer a single core crate.

Additional workspace members are acceptable only for meaningful
development purposes such as isolated benchmarks.

Avoid:

- Excessive facade layers.
- Unnecessary builder hierarchies.
- Manager classes for every subsystem.
- Generic provider interfaces with one implementation.
- Repeated conversion layers.
- Deep trait hierarchies.
- Internal dependency injection frameworks.
- Event buses.
- Unnecessary actor systems.
- Excessive type erasure.
- Premature plugin systems.
- Duplicated sync and async implementations.

Clearly define ownership of:

- Database state.
- Active write buffers.
- Immutable segments.
- Series metadata.
- WAL state.
- Background workers.
- File lifecycle.
- Query snapshots.
- Configuration.

Document major invariants and interactions.

Split excessively large modules when doing so produces genuinely
coherent boundaries.

Do not mechanically split code into hundreds of tiny files.

# 16. Dependency and build hygiene

Review every direct dependency.

For each dependency, determine:

- What functionality requires it.
- Whether that functionality remains.
- Whether the standard library is sufficient.
- Whether an existing dependency already provides it.
- Whether its feature set can be reduced.
- Whether it can be isolated to development dependencies.

Remove unused dependencies.

Remove unused Cargo features.

Remove unused build scripts.

Remove unnecessary code generation.

Remove networking dependencies from the default embedded engine
unless an unavoidable retained dependency requires them.

Avoid unnecessary native toolchain requirements.

Avoid depending on external services for builds or tests.

Inspect the dependency graph using cargo tree.

Use cargo machete or equivalent tooling where available.

Review duplicate dependency versions.

Review build times and dependency impact.

Keep the minimum supported Rust version explicit and realistic.

Verify supported feature combinations.

Ensure the published crate excludes unrelated test artifacts,
benchmark datasets and repository-only files.

# 17. Compatibility and migration

The move from pre-1.0 versions to 1.0 may introduce intentional
breaking API changes.

Do not preserve poor API decisions solely for source compatibility.

However, existing user data must be treated carefully.

Audit historical tsink storage formats.

Identify which previous versions can be opened safely.

Where practical, preserve read compatibility with existing valid
databases.

Where incompatible format changes are justified:

- Provide explicit format versioning.
- Detect incompatible data before mutation.
- Return a meaningful error.
- Provide documented migration instructions.
- Provide a minimal local migration utility or library mechanism
  when feasible.
- Require a backup before irreversible conversion.
- Preserve source data during migration whenever possible.
- Verify migrated data against the original.

Never silently discard data.

Never automatically initialize an empty database over an
incompatible existing database.

Create representative compatibility fixtures where practical.

Document API migration from the previous published version.

Provide a clear mapping between common old operations and their
new equivalents.

Document removed features and direct users of legacy functionality
to the appropriate historical version.

Define the intended 1.x compatibility policy for:

- Public Rust API.
- On-disk format.
- Configuration.
- Error types.
- Default behavior.
- Optional features.

# 18. Documentation

Rewrite the documentation around the embedded Rust library.

The README should be concise, technically accurate and immediately
useful.

Include:

- One-sentence product description.
- Installation.
- Minimal working example.
- Batch insertion example.
- Labels and range queries.
- Aggregation example.
- Persistence.
- Durability configuration.
- Retention.
- Backup and recovery.
- Supported platforms.
- Performance summary with reproducible evidence.
- Known limitations.
- Links to detailed documentation.
- License.

Remove legacy server and distributed deployment instructions.

Create focused documentation where useful:

    docs/architecture.md
    docs/storage-format.md
    docs/durability.md
    docs/configuration.md
    docs/performance.md
    docs/benchmarks.md
    docs/recovery.md
    docs/migration.md
    docs/testing.md

Consolidate documents when a separate document is unnecessary.

Architecture documentation should explain:

- Write path.
- Read path.
- WAL lifecycle.
- Segment lifecycle.
- Index organization.
- Compaction.
- Compression.
- Concurrency.
- Retention.
- Recovery.
- Major invariants.
- Tradeoffs.

Explain why important design decisions were made.

Avoid generic filler and marketing language.

All README examples must compile.

All public APIs must be documented.

Document error conditions, thread safety, durability and relevant
performance characteristics.

Use rustdoc examples and doctests.

Enable missing documentation warnings or stricter enforcement once
the public API has been cleaned up.

Do not use meaningless comments to artificially inflate documentation
coverage.

# 19. Examples

Provide a small set of complete, runnable Rust examples.

Suggested examples:

- basic.rs
- persistent.rs
- batch_insert.rs
- labels.rs
- aggregation.rs
- retention.rs
- concurrent.rs
- backup.rs
- market_data.rs
- monitoring.rs

Keep examples independent and focused.

Avoid introducing network services or unrelated application
frameworks.

Examples should demonstrate realistic usage without requiring external
services.

# 20. Continuous integration

Provide maintainable CI covering the embedded crate.

Include where appropriate:

- cargo fmt --check
- cargo check
- cargo clippy
- cargo test
- cargo test --doc
- cargo doc
- Example compilation.
- Default feature testing.
- All supported feature testing.
- Minimum supported Rust version testing.
- Stable Rust testing.
- Linux testing.
- macOS testing.
- Windows testing where supported.

Use separate jobs for expensive checks such as:

- Extended property tests.
- Crash testing.
- Miri-compatible tests.
- Long-running stress tests.
- Benchmarks.

Avoid making ordinary pull requests excessively expensive.

Avoid unstable performance thresholds on shared CI runners.

Ensure CI actually covers retained functionality.

Remove obsolete workflows and unnecessary infrastructure.

# 21. Code quality requirements

Production code must:

- Compile without warnings under supported configurations.
- Pass rustfmt.
- Pass applicable Clippy checks.
- Contain no abandoned implementations.
- Contain no obsolete feature branches.
- Contain no unused private abstractions.
- Contain no misleading documentation.
- Contain no obsolete references to removed product functionality.
- Avoid unnecessary unsafe code.
- Avoid unnecessary cloning.
- Avoid unexplained magic constants.
- Avoid excessive generic complexity.
- Avoid meaningless wrapper functions.
- Avoid gratuitous public visibility.
- Avoid hidden global state.
- Avoid gratuitous background activity.

Do not silence warnings globally to achieve clean builds.

Do not add broad lint suppression attributes.

Do not weaken existing tests or assertions to make changes pass.

Do not introduce placeholder implementations.

Do not write comments that merely repeat what the next line of code
does.

Comments should explain invariants, constraints, tradeoffs, safety
requirements and non-obvious reasoning.

# 22. Implementation phases

Execute the work in the following order, adapting when technical
dependencies require it.

## Phase A — Baseline and scope reduction

- Audit the repository.
- Record initial measurements.
- Remove unrelated workspace crates.
- Remove server functionality.
- Remove distributed functionality.
- Remove remote storage.
- Remove external integrations.
- Remove query languages.
- Remove language bindings.
- Remove deployment infrastructure.
- Clean Cargo manifests and dependencies.
- Restore a clean embedded-only build.

## Phase B — Core simplification

- Identify residual distributed abstractions.
- Simplify module boundaries.
- Simplify storage engine ownership.
- Simplify configuration.
- Remove unnecessary abstractions.
- Establish a coherent public API.
- Establish explicit storage invariants.
- Address compatibility requirements.

## Phase C — Correctness and durability

- Audit persistence.
- Audit WAL handling.
- Audit segment publication.
- Audit compaction.
- Audit recovery.
- Audit retention.
- Audit concurrency.
- Audit resource management.
- Audit unsafe code.
- Implement correctness fixes.
- Build reference and fault-injection tests.

## Phase D — Performance

- Establish reproducible benchmarks.
- Implement external baselines.
- Profile significant bottlenecks.
- Improve performance where justified.
- Evaluate resource consumption.
- Record measurements.

## Phase E — Documentation and release preparation

- Complete rustdoc.
- Rewrite README.
- Write architectural documentation.
- Provide examples.
- Complete migration documentation.
- Update CI.
- Validate packaging.
- Perform a final independent review.
- Prepare release notes.
- Produce a final engineering report.

At the end of every phase:

1. Compile the retained project.
2. Execute relevant tests.
3. Review the diff.
4. Correct regressions.
5. Update the implementation checklist.
6. Continue to the next phase.

Do not wait for human confirmation between ordinary phases.

# 23. Release readiness criteria

The project is ready for a 1.0 release candidate when:

- The active repository has a coherent embedded-only identity.
- The default crate requires no external service.
- The default crate requires no async runtime.
- Distributed and server functionality has been removed.
- Public APIs are intentionally designed and documented.
- Existing data compatibility is understood and documented.
- Storage format versioning is explicit.
- Durability guarantees are explicit.
- Recovery behavior is tested.
- Compaction safety is tested.
- Concurrent operations are tested.
- Corrupted input is handled defensively.
- Property tests exercise the logical data model.
- Crash tests exercise important persistence boundaries.
- Resource consumption is understood.
- Reproducible benchmarks are available.
- At least one meaningful external baseline is available.
- Relevant examples compile and run.
- Packaging is verified.
- CI is coherent.
- Known limitations are documented.
- No known unresolved data-loss bug remains.
- No known serious correctness issue remains.

Do not falsely declare the project production-ready.

If some release criterion cannot be verified, identify it explicitly.

Do not change the published version or publish the crate without
maintainer approval.

# 24. Final engineering report

At the conclusion of the work, produce a concise evidence-based
engineering report containing:

## Scope

- Functionality removed.
- Functionality preserved.
- Functionality redesigned.
- Intentional behavioral changes.

## Before and after

Provide measured comparisons where available:

| Metric | Before | After | Change |
|--------|--------|-------|--------|
| Production Rust LOC | | | |
| Test Rust LOC | | | |
| Workspace crates | | | |
| Direct dependencies | | | |
| Transitive dependencies | | | |
| Public API items | | | |
| Clean build time | | | |
| Minimal binary size | | | |
| Idle memory | | | |
| Documentation coverage | | | |
| Test count | | | |

## Correctness

- Defects discovered.
- Defects corrected.
- Durability guarantees.
- Recovery guarantees.
- Concurrency guarantees.
- Fault-injection results.
- Property-testing results.
- Remaining limitations.

## Performance

- Benchmark environment.
- Dataset descriptions.
- Results.
- Comparison methodology.
- Bottlenecks discovered.
- Optimizations performed.
- Remaining bottlenecks.

## Compatibility

- Breaking API changes.
- On-disk compatibility.
- Migration procedure.
- Legacy feature handling.

## Release recommendation

State one of:

- Ready for 1.0.0 release candidate.
- Ready for further pre-release testing.
- Blocked by specific correctness issues.

Provide precise reasons.

# 25. Agent execution rules

You are expected to exercise independent engineering judgment.

Do not ask routine questions that can be answered through repository
inspection, measurement or established Rust engineering practices.

Do not optimize for the number of changes made.

Do not add functionality outside the stated product scope.

Do not reintroduce removed complexity under new names.

Do not claim to have executed commands that were not executed.

Do not fabricate successful builds, tests or benchmarks.

Do not abandon difficult storage engine problems by removing
essential guarantees.

Do not spend excessive time polishing disposable planning documents.

When approaching context limits, maintain a concise handoff containing:

- Current phase.
- Completed changes.
- Important architecture decisions.
- Verified commands and results.
- Known issues.
- Remaining tasks.
- Next concrete implementation step.

Continue from that handoff without repeating completed work.

When an optional tool or dependency is unavailable, attempt reasonable
alternatives and continue independent work.

If a genuine blocker prevents one task, complete all other feasible
tasks before reporting the blocker.

When uncertain whether a feature belongs in tsink, apply this test:

Would a developer embedding a local time-series database into a Rust
application reasonably expect this functionality from the database
library itself?

If the answer is no, remove it unless a concrete correctness or
compatibility requirement justifies its presence.

The final result should feel like a cohesive storage engine designed
and maintained by an experienced database engineer.

Begin by inspecting the repository and establishing the baseline.
Then proceed through the implementation.
