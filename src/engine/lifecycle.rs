//! Lifecycle orchestration for flush, replay, persisted-state install, and shutdown.
//!
//! This parent stays as the lifecycle entry point while detailed stages live
//! under `src/engine/lifecycle/`.

#[path = "lifecycle/flush.rs"]
mod flush;
#[path = "lifecycle/persisted_state.rs"]
mod persisted_state;
#[path = "lifecycle/replay.rs"]
mod replay;
#[path = "lifecycle/shutdown.rs"]
mod shutdown;

use super::{
    saturating_u64_from_usize, state, Arc, Chunk, ChunkStorage, Compactor, EngineMetrics, HashMap,
    Label, LifecyclePublicationContext, Ordering, Path, PathBuf, PendingPersistedSegmentDiff,
    PersistedChunkRef, PersistedIndexState, Result, SegmentWriter, SeriesId, SeriesRegistry,
    TsinkError, ValueLane, WalHighWatermark, CLOSE_COMPACTION_MAX_PASSES,
};
