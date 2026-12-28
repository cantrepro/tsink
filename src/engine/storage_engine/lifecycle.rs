//! Lifecycle orchestration for flush, replay, persisted-state install, and shutdown.
//!
//! This parent stays as the lifecycle entry point while detailed stages live
//! under `src/engine/storage_engine/lifecycle/`.

mod flush;
mod persisted_state;
mod replay;
mod shutdown;

use super::{
    saturating_u64_from_usize, state, Arc, Chunk, ChunkStorage, Compactor, EngineMetrics, HashMap,
    Label, LifecyclePublicationContext, Ordering, Path, PathBuf, PendingPersistedSegmentDiff,
    PersistedChunkRef, PersistedIndexState, Result, SegmentWriter, SeriesId, SeriesRegistry,
    TsinkError, ValueLane, WalHighWatermark, CLOSE_COMPACTION_MAX_PASSES,
};
