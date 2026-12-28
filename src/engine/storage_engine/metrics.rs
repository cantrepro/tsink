//! Resource accounting and worker health for Database::stats.

#[cfg(test)]
use super::test_metrics;
use super::{AtomicBool, AtomicU64, ChunkStorage, FramedWal, Ordering, RwLock, TsinkError};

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

impl ChunkStorage {
    pub(crate) fn stats(&self) -> crate::Stats {
        let memory = self.memory_observability_snapshot();
        let series = self.catalog.registry.read().series_count();
        let segments = self.persisted.persisted_index.read().segments_by_root.len();
        let retention_cutoff = self.active_retention_cutoff().unwrap_or_else(|err| {
            self.observability
                .record_maintenance_error("refresh retention cutoff", &err);
            None
        });
        crate::Stats {
            series,
            segments,
            retention_cutoff,
            memory_bytes: memory.budgeted_bytes,
            reserved_write_bytes: *self.memory.write_reservations.lock(),
            query_memory_bytes: self.memory.queries.used(),
            buffer_bytes: memory.active_and_sealed_bytes,
            index_bytes: memory
                .registry_bytes
                .saturating_add(memory.metadata_cache_bytes)
                .saturating_add(memory.persisted_index_bytes)
                .saturating_add(memory.tombstone_bytes),
            mapped_bytes: if cfg!(windows) {
                0
            } else {
                memory.persisted_mmap_bytes
            },
            owned_segment_bytes: if cfg!(windows) {
                memory.persisted_mmap_bytes
            } else {
                0
            },
            wal_bytes: self
                .persisted
                .wal
                .as_ref()
                .map_or(0, |wal| wal.total_size_bytes()),
            wal_sync_pending: self
                .persisted
                .wal
                .as_ref()
                .is_some_and(FramedWal::sync_pending),
            compactions: self.observability.compactions.load(Ordering::Relaxed),
            background_error: self
                .observability
                .health
                .last_background_error
                .read()
                .clone(),
            maintenance_error: self
                .observability
                .health
                .last_maintenance_error
                .read()
                .clone(),
        }
    }
}
