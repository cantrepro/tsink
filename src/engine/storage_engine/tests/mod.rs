//! Shared engine test scaffolding and contributor guardrails.
//!
//! Prefer the smallest fixture that can expose the invariant under test:
//! - pure ingest or in-memory behavior should avoid a data path entirely
//! - persistence and recovery tests should reuse the persistent storage helpers
//! - dual-lane tests should opt into both lanes explicitly instead of
//!   open-coding a larger `ChunkStorageOptions` block
//!
//! CI runs the full default suite on each supported platform. When a refactor
//! changes an engine invariant, tighten the narrowest affected suite before
//! broadening an end-to-end fixture.
//!
//! `src/engine/storage_engine/tests/mod.rs` is the shared test prelude and suite registry.
//! Reusable storage-shape fixtures live under `src/engine/storage_engine/tests/fixtures/`.

pub(super) use std::collections::HashMap;
pub(super) use std::path::Path;
pub(super) use std::sync::Arc;
pub(super) use std::time::Duration;

pub(super) use tempfile::TempDir;

pub(super) use super::bootstrap::merge_loaded_segment_indexes;
pub(super) use super::{
    ChunkStorage, ChunkStorageOptions, BLOB_LANE_ROOT, DEFAULT_ADMISSION_POLL_INTERVAL,
    DEFAULT_COMPACTION_INTERVAL, NUMERIC_LANE_ROOT, SERIES_INDEX_FILE_NAME, WAL_DIR_NAME,
};
pub(super) use crate::engine::chunk::{
    Chunk, ChunkHeader, ChunkPoint, TimestampCodecId, ValueCodecId, ValueLane,
};
pub(super) use crate::engine::encoder::Encoder;
pub(super) use crate::engine::segment::{
    load_segment_index, load_segment_indexes, load_segments_for_level, SegmentWriter,
    WalHighWatermark,
};
pub(super) use crate::engine::series::{SeriesRegistry, SeriesValueFamily};
pub(super) use crate::engine::wal::WalSyncMode;
pub(super) use crate::engine::wal::{
    FramedWal, ReplayFrame, SamplesBatchFrame, SeriesDefinitionFrame,
};
pub(super) use crate::{
    Config, DataPoint, Label, MetricSeries, Row, SeriesMatcher, SeriesPoints, SeriesSelection,
    TimestampPrecision, TsinkError, Value,
};

mod fixtures;

pub(in crate::engine::storage_engine::tests) use self::fixtures::{
    base_storage_test_options, builder_at_time, default_future_skew_window,
    live_numeric_storage_with_config, make_persisted_numeric_chunk,
    open_raw_numeric_storage_from_data_path,
    open_raw_numeric_storage_from_data_path_with_background_fail_fast,
    open_raw_numeric_storage_with_registry_snapshot_from_data_path, persistent_numeric_storage,
    reopen_persistent_numeric_storage,
};

mod admission_control;
mod capacity;
mod crash;
mod deletion;
mod failure_modes;
mod incident;
mod ingest_concurrency;
mod ingest_core;
mod ingest_failures;
mod integration;
mod memory_retention;
mod model;
mod performance;
mod persistence_background;
mod persistence_recovery;
mod persistence_segments;
mod query_options;
mod reclamation;
mod reliability;
mod retention_policy;
mod series_selection;
mod typed_value_behaviors;

fn count_calls(counter: &Arc<std::sync::atomic::AtomicUsize>) -> impl Fn() + 'static {
    let counter = Arc::clone(counter);
    move || {
        counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

fn assert_io_error(error: TsinkError, expected: std::io::ErrorKind) {
    match error {
        TsinkError::Io(e) | TsinkError::IoWithPath { source: e, .. } => {
            assert_eq!(e.kind(), expected)
        }
        other => panic!("expected {expected:?}, got {other}"),
    }
}

pub(crate) fn assert_engine_memory_usage_reconciled(storage: &ChunkStorage) {
    if !storage.memory.accounting_enabled {
        return;
    }

    let incremental = storage.memory_observability_snapshot();
    let reconciled_total = storage.refresh_memory_usage();
    let reconciled = storage.memory_observability_snapshot();

    assert_eq!(
        incremental.budgeted_bytes, reconciled_total,
        "incremental engine memory accounting drifted from a full recompute: incremental={incremental:?} reconciled={reconciled:?}",
    );
    assert_eq!(incremental, reconciled);
}

/// Low-level fixtures bypass normal directory creation to install specific
/// combinations of log frames or segment files for recovery tests.
fn identify_fixture(path: &Path, precision: TimestampPrecision) {
    super::directory::write_identity(path, precision, false).unwrap();
}
