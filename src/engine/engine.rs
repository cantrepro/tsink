//! Core storage-engine state and subsystem wiring.
//!
//! Refactors touching ingest, lifecycle, visibility publication, retention,
//! or registry persistence should preserve the ordering guarantees
//! encoded across those owners rather than reasoning about one module in
//! isolation.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::concurrency::Semaphore;
use crate::engine::chunk::{self, Chunk, ChunkBuilder, ChunkPoint, ValueLane};
use crate::engine::compactor::Compactor;
use crate::engine::encoder::Encoder;
use crate::engine::segment::{SegmentWriter, WalHighWatermark};
use crate::engine::series::{SeriesId, SeriesRegistry, SeriesResolution, SeriesValueFamily};
use crate::engine::wal::{FramedWal, SamplesBatchFrame, SeriesDefinitionFrame};
use crate::mmap::PlatformMmap;
use crate::storage::{SeriesSelection, TimestampPrecision};
use crate::{
    Config, DataPoint, DeleteSeriesResult, Label, MetricSeries, Result, Row, TsinkError, Value,
};
use parking_lot::{Mutex, MutexGuard, RwLock};

#[path = "backup.rs"]
mod backup;
#[path = "bootstrap.rs"]
mod bootstrap;
#[path = "config.rs"]
mod config;
#[path = "construction.rs"]
mod construction;
#[path = "core_impl.rs"]
mod core_impl;
#[path = "deletion.rs"]
mod deletion;
#[path = "directory.rs"]
mod directory;
#[path = "edits.rs"]
mod edits;
#[path = "ingest.rs"]
mod ingest;
#[path = "inventory.rs"]
mod inventory;
#[path = "lifecycle.rs"]
mod lifecycle;
#[path = "maintenance/mod.rs"]
mod maintenance;
#[path = "memory_shards.rs"]
mod memory_shards;
#[path = "metrics.rs"]
mod metrics;
#[path = "process_lock.rs"]
mod process_lock;
#[path = "query_exec.rs"]
mod query_exec;
#[path = "query_read.rs"]
mod query_read;
#[path = "registry_catalog.rs"]
mod registry_catalog;
#[path = "runtime.rs"]
mod runtime;
#[path = "state.rs"]
mod state;
#[cfg(test)]
#[path = "test_hooks/mod.rs"]
mod test_hooks;
#[cfg(test)]
#[path = "test_metrics.rs"]
mod test_metrics;
#[path = "visibility.rs"]
mod visibility;
#[path = "write_buffer.rs"]
mod write_buffer;

use config::ChunkStorageOptions;
pub(in crate::engine::storage_engine) use construction::PendingPersistedSegmentDiff;
pub(in crate::engine::storage_engine) use core_impl::{
    duration_to_timestamp_units, lane_for_value, partition_id_for_timestamp,
    persisted_chunk_payload, saturating_u64_from_usize, CatalogContext, ChunkContext,
    LifecyclePublicationContext, MemoryDeltaBytes, WriteAdmissionControlContext, WriteApplyContext,
    WriteApplyPublicationContext, WriteApplyShardMutationContext, WriteApplyWalContext,
    WriteCommitContext, WriteCommitStageContext, WriteCommitWalCompletionContext,
    WritePrepareContext, WritePrepareVisibilityContext, WritePrepareWalContext,
    WriteResolveContext, WriteSeriesValidationContext,
};
use maintenance::MemoryRetention;
use metrics::EngineMetrics;
use process_lock::DataPathProcessLock;
use state::{
    ActiveSeriesState, PersistedChunkRef, PersistedIndexState, SealedChunkKey,
    SeriesVisibilityRangeSummary, SeriesVisibilitySummary, BLOB_LANE_ROOT, NUMERIC_LANE_ROOT,
    SERIES_INDEX_FILE_NAME, WAL_DIR_NAME,
};
#[cfg(test)]
use test_hooks::{IngestCommitHook, PersistTestHooks};
use visibility::Retention;

const STORAGE_OPEN: u8 = 0;
const STORAGE_CLOSING: u8 = 1;
const STORAGE_CLOSED: u8 = 2;
#[cfg(test)]
const LEGACY_FUTURE_SKEW_ALLOWANCE: Duration = Duration::from_secs(15 * 60);
const DEFAULT_COMPACTION_INTERVAL: Duration = Duration::from_secs(5);
const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_millis(250);
const DEFAULT_ADMISSION_POLL_INTERVAL: Duration = Duration::from_millis(10);
const CLOSE_COMPACTION_MAX_PASSES: usize = 128;
const IN_MEMORY_SHARD_COUNT: usize = 64;
const REGISTRY_TXN_SHARD_COUNT: usize = IN_MEMORY_SHARD_COUNT;
const REGISTRY_INCREMENTAL_CHECKPOINT_MAX_SERIES: usize = 4096;

type ActiveBuilderShard = RwLock<HashMap<SeriesId, ActiveSeriesState>>;
type SealedChunkSeriesMap = BTreeMap<SealedChunkKey, Arc<Chunk>>;
type SealedChunkShard = RwLock<HashMap<SeriesId, SealedChunkSeriesMap>>;

// Shared state is split by subsystem so most refactors can stay local to one
// state bucket. Keep the lock boundaries below aligned with those owners.
//
// Coordination notes:
// - A foreground drain acquires all writer permits, then pauses background
//   flush/refresh, then takes the compaction gate as needed. Never wait for
//   any of these while holding `flush_visibility_lock`.
// - Use `visibility_write_fence()` for persisted-view swaps. Stage
//   file work before acquiring that fence and keep the critical section short.
// - `write_txn_shards` are ingest-only identity fences; they must not be held
//   across background maintenance or persisted publication.
// - `recency_state_lock` only protects visibility-summary cache recomputation
//   and should stay disjoint from slow I/O.

/// Catalog, registry, and registry-persistence coordination state.
struct CatalogState {
    // A metadata query walks several indexes and can need its own
    // visibility fences. Exclude only edits that can replace key bindings.
    edit_publication: RwLock<()>,
    registry: RwLock<SeriesRegistry>,
    pending_series_ids: RwLock<BTreeSet<SeriesId>>,
    // Physical cleanup may outpace writer quiescence or WAL retirement.
    retention_candidates: Mutex<BTreeSet<SeriesId>>,
    delta_series_count: AtomicU64,
    write_txn_shards: [Mutex<()>; REGISTRY_TXN_SHARD_COUNT],
}

/// In-memory active heads, sealed chunks, and per-series persisted watermarks.
struct ChunkBufferState {
    // A live batch holds a shared guard while preparing changed heads and
    // installing them. Same-series writers are already fenced by the registry
    // transaction. A drain or flush snapshot must see whole batches.
    batch_gate: RwLock<()>,
    active_builders: [ActiveBuilderShard; IN_MEMORY_SHARD_COUNT],
    sealed_chunks: [SealedChunkShard; IN_MEMORY_SHARD_COUNT],
    persisted_chunk_watermarks: RwLock<HashMap<SeriesId, u64>>,
    next_chunk_sequence: AtomicU64,
    last_memory_sweep: AtomicI64,
    chunk_point_cap: usize,
}

/// Query-visible tombstones, visibility summaries, and publication fencing.
struct VisibilityState {
    tombstones: Arc<RwLock<crate::engine::tombstone::TombstoneMap>>,
    /// Serializes delete commits. True while a renamed marker awaits directory sync.
    delete_pending_sync: Mutex<bool>,
    materialized_series: RwLock<BTreeSet<SeriesId>>,
    series_visibility_summaries: RwLock<HashMap<SeriesId, state::SeriesVisibilitySummary>>,
    series_visible_max_timestamps: RwLock<HashMap<SeriesId, Option<i64>>>,
    series_visible_bounded_max_timestamps: RwLock<HashMap<SeriesId, Option<i64>>>,
    visibility_state_generation: AtomicU64,
    live_series_pruning_generation: AtomicU64,
    max_observed_timestamp: AtomicI64,
    max_bounded_observed_timestamp: AtomicI64,
    // Earliest possible change as the clock advances, or MAX if none.
    next_skew_timestamp: AtomicI64,
    recency_state_lock: Mutex<()>,
    flush_visibility_lock: RwLock<()>,
}

/// Persisted segment inventory and WAL handles.
struct PersistedStorageState {
    persisted_index: RwLock<PersistedIndexState>,
    persisted_index_dirty: Arc<AtomicBool>,
    numeric_lane_path: Option<PathBuf>,
    blob_lane_path: Option<PathBuf>,
    series_index_path: Option<PathBuf>,
    next_segment_id: Arc<AtomicU64>,
    numeric_compactor: Option<Compactor>,
    blob_compactor: Option<Compactor>,
    wal: Option<FramedWal>,
    pending_persisted_segment_diff: Arc<Mutex<PendingPersistedSegmentDiff>>,
}

impl PersistedStorageState {
    fn has_lanes(&self) -> bool {
        self.numeric_lane_path.is_some() || self.blob_lane_path.is_some()
    }
}

/// Runtime configuration that is fixed for the life of one storage instance.
struct RuntimeConfigState {
    timestamp_precision: TimestampPrecision,
    retention_window: i64,
    future_skew_window: i64,
    retention_enforced: bool,
    partition_window: i64,
    reject_late_writes: bool,
    max_active_partition_heads_per_series: usize,
    write_limiter: Semaphore,
    write_timeout: Duration,
    cardinality_limit: usize,
    wal_size_limit_bytes: u64,
    admission_poll_interval: Duration,
}

/// Memory-accounting counters and backpressure coordination.
struct MemoryAccountingState {
    accounting_enabled: bool,
    chunk_bytes: AtomicU64,
    registry_used_bytes: Arc<std::sync::atomic::AtomicUsize>,
    metadata_used_bytes: AtomicU64,
    persisted_index_used_bytes: AtomicU64,
    persisted_mmap_used_bytes: AtomicU64,
    tombstone_used_bytes: AtomicU64,
    budget_bytes: AtomicU64,
    // Estimated growth admitted but not yet reflected by the running counters.
    write_reservations: Arc<Mutex<usize>>,
    queries: crate::query_memory::QueryBudget,
    backpressure_lock: Mutex<()>,
    admission_backpressure_lock: Mutex<()>,
}

#[derive(Debug)]
struct WriteReservation {
    total: Arc<Mutex<usize>>,
    bytes: usize,
}

impl Drop for WriteReservation {
    fn drop(&mut self) {
        *self.total.lock() -= self.bytes;
    }
}

/// Storage lifecycle, process-lock ownership, and outer coordination locks.
struct CoordinationState {
    edit_recovery_required: AtomicBool,
    post_flush_maintenance_pending: AtomicBool,
    startup_metadata_reconcile_pending: AtomicBool,
    lifecycle: Arc<AtomicU8>,
    background_maintenance_lock: Mutex<()>,
    compaction_lock: Arc<Mutex<()>>,
    data_path_process_lock: Mutex<Option<DataPathProcessLock>>,
}

// Log space can only be reclaimed when a flush includes every active head.
// Ordinary wakeups must not downgrade a pending request for log space.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum FlushRequest {
    Eligible,
    IncludeCurrent,
}

/// Background worker ownership, explicit wakeup policy, and shutdown joins.
struct BackgroundWorkerSupervisorState {
    compaction_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    flush_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    wal_sync_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    flush_request: Mutex<Option<FlushRequest>>,
    persisted_refresh_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    fail_fast_enabled: bool,
}

/// The storage engine runtime composed from subsystem-scoped state buckets.
pub struct ChunkStorage {
    catalog: CatalogState,
    chunks: ChunkBufferState,
    visibility: VisibilityState,
    persisted: PersistedStorageState,
    runtime: RuntimeConfigState,
    memory: MemoryAccountingState,
    coordination: CoordinationState,
    background: BackgroundWorkerSupervisorState,
    observability: Arc<EngineMetrics>,
    #[cfg(test)]
    current_time_override: AtomicI64,
    #[cfg(test)]
    persist_test_hooks: PersistTestHooks,
}

impl ChunkStorage {
    pub fn insert_rows(&self, rows: &[Row]) -> Result<()> {
        self.insert_rows_impl(rows).map(|_| ())
    }

    #[cfg(test)]
    pub fn memory_used(&self) -> usize {
        self.memory_observability_snapshot().budgeted_bytes
    }

    #[cfg(test)]
    pub fn memory_budget(&self) -> usize {
        self.memory_budget_value()
    }

    pub fn close(&self) -> Result<()> {
        self.close_impl()
    }
}

impl Drop for ChunkStorage {
    fn drop(&mut self) {
        // Also covers internal engines used without a Database handle.
        self.shutdown_on_drop();
    }
}

pub(crate) use bootstrap::build_storage;
pub(crate) use directory::CreationPolicy;

pub fn restore_storage_from_snapshot(snapshot_path: &Path, data_path: &Path) -> Result<()> {
    backup::restore(snapshot_path, data_path)
}

#[cfg(test)]
mod tests;
