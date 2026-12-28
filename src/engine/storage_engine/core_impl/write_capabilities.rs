use super::super::{
    AtomicU64, AtomicU8, BTreeSet, BackgroundWorkerSupervisorState, Duration, EngineMetrics,
    FramedWal, MemoryRetention, Mutex, PersistedIndexState, Retention, RwLock, SeriesId,
    SeriesRegistry,
};
use super::metadata_publication::RuntimeMetadataDeltaWriteContext;
use super::write_memory::{
    PersistedSealedBudgetContext, RegistryBookkeepingContext, SealedChunkPublishContext,
};
use super::write_visibility::{
    ClockContext, MaterializedSeriesWriteContext, SeriesTimestampWriteContext,
    VisibilityCacheReadContext,
};
use super::ChunkContext;

#[derive(Clone, Copy)]
pub(in crate::engine::storage_engine) struct WritePrepareVisibilityContext<'a> {
    pub(in crate::engine::storage_engine) clock: ClockContext<'a>,
    pub(in crate::engine::storage_engine) pending_series_ids: &'a RwLock<BTreeSet<SeriesId>>,
    pub(in crate::engine::storage_engine) materialized_series: &'a RwLock<BTreeSet<SeriesId>>,
    pub(in crate::engine::storage_engine) visibility_cache: VisibilityCacheReadContext<'a>,
    pub(in crate::engine::storage_engine) retention: Option<Retention<'a>>,
}

#[derive(Clone, Copy)]
pub(in crate::engine::storage_engine) struct WritePrepareWalContext<'a> {
    pub(in crate::engine::storage_engine) wal: Option<&'a FramedWal>,
    pub(in crate::engine::storage_engine) wal_size_limit_bytes: u64,
}

#[derive(Clone, Copy)]
pub(in crate::engine::storage_engine) struct WriteAdmissionControlContext<'a> {
    pub(in crate::engine::storage_engine) lifecycle: &'a AtomicU8,
    pub(in crate::engine::storage_engine) budget: PersistedSealedBudgetContext<'a>,
    pub(in crate::engine::storage_engine) memory_retention: Option<MemoryRetention<'a>>,
    pub(in crate::engine::storage_engine) workers: &'a BackgroundWorkerSupervisorState,
    pub(in crate::engine::storage_engine) observability: &'a EngineMetrics,
    pub(in crate::engine::storage_engine) write_timeout: Duration,
    pub(in crate::engine::storage_engine) admission_poll_interval: Duration,
    pub(in crate::engine::storage_engine) admission_backpressure_lock: &'a Mutex<()>,
}

#[derive(Clone, Copy)]
pub(in crate::engine::storage_engine) struct WriteApplyShardMutationContext<'a> {
    pub(in crate::engine::storage_engine) chunks: ChunkContext<'a>,
    pub(in crate::engine::storage_engine) timestamps: SeriesTimestampWriteContext<'a>,
    pub(in crate::engine::storage_engine) chunk_point_cap: usize,
    pub(in crate::engine::storage_engine) partition_window: i64,
    pub(in crate::engine::storage_engine) max_active_partition_heads_per_series: usize,
    pub(in crate::engine::storage_engine) reject_late_writes: bool,
}

#[derive(Clone, Copy)]
pub(in crate::engine::storage_engine) struct WriteApplyPublicationContext<'a> {
    pub(in crate::engine::storage_engine) registry_bookkeeping: RegistryBookkeepingContext<'a>,
    pub(in crate::engine::storage_engine) materialized_series: MaterializedSeriesWriteContext<'a>,
    pub(in crate::engine::storage_engine) runtime_metadata_delta:
        RuntimeMetadataDeltaWriteContext<'a>,
    pub(in crate::engine::storage_engine) sealed_chunks: SealedChunkPublishContext<'a>,
}

#[derive(Clone, Copy)]
pub(in crate::engine::storage_engine) struct LifecyclePublicationContext<'a> {
    pub(in crate::engine::storage_engine) registry: &'a RwLock<SeriesRegistry>,
    pub(in crate::engine::storage_engine) persisted_index: &'a RwLock<PersistedIndexState>,
    pub(in crate::engine::storage_engine) accounting_enabled: bool,
    pub(in crate::engine::storage_engine) persisted_index_used_bytes: &'a AtomicU64,
    pub(in crate::engine::storage_engine) persisted_mmap_used_bytes: &'a AtomicU64,
    pub(in crate::engine::storage_engine) registry_bookkeeping: RegistryBookkeepingContext<'a>,
    pub(in crate::engine::storage_engine) materialized_series: MaterializedSeriesWriteContext<'a>,
    pub(in crate::engine::storage_engine) runtime_metadata_delta:
        RuntimeMetadataDeltaWriteContext<'a>,
}
