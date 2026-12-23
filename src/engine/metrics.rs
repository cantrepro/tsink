//! Resource accounting and worker health for Database::stats.

use super::*;

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct MemoryUsage {
    pub(super) budgeted_bytes: usize,
    pub(super) active_and_sealed_bytes: usize,
    pub(super) registry_bytes: usize,
    pub(super) metadata_cache_bytes: usize,
    pub(super) persisted_index_bytes: usize,
    pub(super) persisted_mmap_bytes: usize,
    pub(super) tombstone_bytes: usize,
}

#[derive(Default)]
pub(super) struct EngineMetrics {
    pub(super) compactions: AtomicU64,
    pub(super) health: WorkerHealth,
    #[cfg(test)]
    pub(super) retention: test_metrics::RetentionCounters,
    #[cfg(test)]
    pub(super) flush: test_metrics::FlushCounters,
    #[cfg(test)]
    pub(super) query: test_metrics::QueryCounters,
}

#[derive(Default)]
pub(super) struct WorkerHealth {
    pub(super) fail_fast_triggered: AtomicBool,
    pub(super) last_background_error: RwLock<Option<String>>,
    pub(super) last_maintenance_error: RwLock<Option<String>>,
    #[cfg(test)]
    pub(super) background_errors_total: AtomicU64,
    #[cfg(test)]
    pub(super) maintenance_errors_total: AtomicU64,
}

impl EngineMetrics {
    pub(super) fn record_background_worker_error(
        &self,
        worker: &'static str,
        error: &TsinkError,
        fail_fast_enabled: bool,
    ) {
        #[cfg(test)]
        self.health
            .background_errors_total
            .fetch_add(1, Ordering::Relaxed);
        *self.health.last_background_error.write() =
            Some(format!("{worker} worker error: {error}"));
        if fail_fast_enabled {
            self.health
                .fail_fast_triggered
                .store(true, Ordering::SeqCst);
        }
    }

    pub(super) fn record_maintenance_error(&self, operation: &'static str, error: &TsinkError) {
        #[cfg(test)]
        self.health
            .maintenance_errors_total
            .fetch_add(1, Ordering::Relaxed);
        *self.health.last_maintenance_error.write() = Some(format!("{operation}: {error}"));
    }
}
