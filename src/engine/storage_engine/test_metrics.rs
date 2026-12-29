//! Test-only counters for query plans, admission and background work.

use super::*;

#[derive(Default)]
pub(super) struct FlushCounters {
    pub(super) admission_backpressure_delays_total: AtomicU64,
    pub(super) admission_pressure_relief_requests_total: AtomicU64,
    pub(super) admission_pressure_relief_observed_total: AtomicU64,
    pub(super) persisted_segments_total: AtomicU64,
    pub(super) expired_segments_total: AtomicU64,
}

#[derive(Default)]
pub(super) struct QueryCounters {
    pub(super) merge_path_queries_total: AtomicU64,
    pub(super) merge_path_shard_snapshots_total: AtomicU64,
    pub(super) append_sort_path_queries_total: AtomicU64,
}

#[derive(Debug)]
pub(super) struct EngineSnapshot {
    pub(super) memory: metrics::MemoryUsage,
    pub(super) flush: FlushSnapshot,
    pub(super) query: QuerySnapshot,
    pub(super) health: HealthSnapshot,
}

#[derive(Debug)]
pub(super) struct FlushSnapshot {
    pub(super) admission_backpressure_delays_total: u64,
    pub(super) admission_pressure_relief_requests_total: u64,
    pub(super) admission_pressure_relief_observed_total: u64,
    pub(super) persisted_segments_total: u64,
    pub(super) expired_segments_total: u64,
    pub(super) segments_visible: u64,
}

#[derive(Debug)]
pub(super) struct QuerySnapshot {
    pub(super) merge_path_queries_total: u64,
    pub(super) merge_path_shard_snapshots_total: u64,
    pub(super) append_sort_path_queries_total: u64,
}

#[derive(Debug)]
pub(super) struct HealthSnapshot {
    pub(super) background_errors_total: u64,
    pub(super) maintenance_errors_total: u64,
    pub(super) degraded: bool,
    pub(super) fail_fast_enabled: bool,
    pub(super) fail_fast_triggered: bool,
    pub(super) last_background_error: Option<String>,
    pub(super) last_maintenance_error: Option<String>,
}

impl ChunkStorage {
    pub(super) fn observability_snapshot(&self) -> EngineSnapshot {
        let counters = &self.observability;
        let flush = &counters.flush;
        let query = &counters.query;
        let health = &counters.health;
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let background_errors_total = read(&health.background_errors_total);
        let maintenance_errors_total = read(&health.maintenance_errors_total);
        EngineSnapshot {
            memory: self.memory_observability_snapshot(),
            flush: FlushSnapshot {
                admission_backpressure_delays_total: read(
                    &flush.admission_backpressure_delays_total,
                ),
                admission_pressure_relief_requests_total: read(
                    &flush.admission_pressure_relief_requests_total,
                ),
                admission_pressure_relief_observed_total: read(
                    &flush.admission_pressure_relief_observed_total,
                ),
                persisted_segments_total: read(&flush.persisted_segments_total),
                expired_segments_total: read(&flush.expired_segments_total),
                segments_visible: self.persisted.persisted_index.read().segments_by_root.len()
                    as u64,
            },
            query: QuerySnapshot {
                merge_path_queries_total: read(&query.merge_path_queries_total),
                merge_path_shard_snapshots_total: read(&query.merge_path_shard_snapshots_total),
                append_sort_path_queries_total: read(&query.append_sort_path_queries_total),
            },
            health: HealthSnapshot {
                background_errors_total,
                maintenance_errors_total,
                degraded: background_errors_total > 0 || maintenance_errors_total > 0,
                fail_fast_enabled: self.background.fail_fast_enabled,
                fail_fast_triggered: health.fail_fast_triggered.load(Ordering::SeqCst),
                last_background_error: health.last_background_error.read().clone(),
                last_maintenance_error: health.last_maintenance_error.read().clone(),
            },
        }
    }
}
