use super::super::super::*;
use crate::MemoryObservabilitySnapshot;

fn tracked_bytes(counter: &AtomicU64) -> usize {
    counter.load(Ordering::Relaxed).min(usize::MAX as u64) as usize
}

impl MemoryObservabilitySnapshot {
    fn with_total(mut self) -> Self {
        self.budgeted_bytes = self
            .active_and_sealed_bytes
            .saturating_add(self.registry_bytes)
            .saturating_add(self.metadata_cache_bytes)
            .saturating_add(self.persisted_index_bytes)
            .saturating_add(self.persisted_mmap_bytes)
            .saturating_add(self.tombstone_bytes);
        self
    }
}

impl MemoryAccountingState {
    // A sampled total may straddle concurrent changes. Derive it from
    // one read per component so there is no duplicate counter to drift.
    fn snapshot(&self) -> MemoryObservabilitySnapshot {
        MemoryObservabilitySnapshot {
            active_and_sealed_bytes: tracked_bytes(&self.chunk_bytes),
            registry_bytes: self.registry_used_bytes.load(Ordering::Acquire),
            metadata_cache_bytes: tracked_bytes(&self.metadata_used_bytes),
            persisted_index_bytes: tracked_bytes(&self.persisted_index_used_bytes),
            persisted_mmap_bytes: tracked_bytes(&self.persisted_mmap_used_bytes),
            tombstone_bytes: tracked_bytes(&self.tombstone_used_bytes),
            ..Default::default()
        }
        .with_total()
    }

    pub(in crate::engine::storage_engine) fn used_bytes_value(&self) -> usize {
        self.snapshot().budgeted_bytes
    }

    pub(in crate::engine::storage_engine) fn budget(&self) -> usize {
        tracked_bytes(&self.budget_bytes)
    }

    pub(in crate::engine::storage_engine) fn shortfall(
        &self,
        growth: usize,
    ) -> Option<(usize, usize)> {
        let budget = self.budget();
        if budget == usize::MAX {
            return None;
        }
        let required = self.used_bytes_value().saturating_add(growth);
        (required > budget).then_some((budget, required))
    }

    pub(in crate::engine::storage_engine) fn account_chunks(&self, delta: MemoryDeltaBytes) {
        if self.accounting_enabled {
            delta.apply(&self.chunk_bytes);
        }
    }
}

impl ChunkStorage {
    pub(in crate::engine::storage_engine) fn memory_budget_value(&self) -> usize {
        self.memory.budget()
    }

    fn measure_buffers(&self) -> usize {
        let mut total = 0usize;
        for shard in &self.chunks.active_builders {
            for state in shard.read().values() {
                total =
                    total.saturating_add(Self::active_state_memory_usage_bytes_reconciled(state));
            }
        }
        for shard in &self.chunks.sealed_chunks {
            for chunk in shard.read().values().flat_map(|by_key| by_key.values()) {
                total = total.saturating_add(Self::chunk_memory_usage_bytes(chunk));
            }
        }
        total
    }

    fn measure_metadata(&self) -> usize {
        let pending =
            Self::btree_set_series_id_memory_usage_bytes(&self.catalog.pending_series_ids.read());
        let materialized = Self::btree_set_series_id_memory_usage_bytes(
            &self.visibility.materialized_series.read(),
        );
        let watermarks =
            Self::hash_map_memory_usage_bytes(&self.chunks.persisted_chunk_watermarks.read());
        let visibility = Self::series_visibility_state_memory_usage_bytes(
            &self.visibility.series_visibility_summaries.read(),
            &self.visibility.series_visible_max_timestamps.read(),
            &self.visibility.series_visible_bounded_max_timestamps.read(),
        );
        pending
            .saturating_add(materialized)
            .saturating_add(watermarks)
            .saturating_add(visibility)
    }

    fn measure_memory(&self) -> MemoryObservabilitySnapshot {
        let active_and_sealed_bytes = self.measure_buffers();
        let metadata_cache_bytes = self.measure_metadata();
        let registry_bytes = self.catalog.registry.read().memory_usage_bytes();
        let tombstone_bytes =
            Self::tombstone_map_memory_usage_bytes(&self.visibility.tombstones.read());
        let index = self.persisted.persisted_index.read();
        MemoryObservabilitySnapshot {
            active_and_sealed_bytes,
            registry_bytes,
            metadata_cache_bytes,
            persisted_index_bytes: Self::persisted_index_included_memory_usage_bytes(&index),
            persisted_mmap_bytes: Self::persisted_index_persisted_mmap_bytes(&index),
            tombstone_bytes,
            ..Default::default()
        }
        .with_total()
    }

    pub(in crate::engine::storage_engine) fn memory_observability_snapshot(
        &self,
    ) -> MemoryObservabilitySnapshot {
        if self.memory.accounting_enabled {
            self.memory.snapshot()
        } else {
            self.measure_memory()
        }
    }

    // Initialization and shutdown only. Replacing running counters with
    // independently sampled totals could discard concurrent write deltas.
    pub(in crate::engine::storage_engine) fn refresh_memory_usage(&self) -> usize {
        let measured = self.measure_memory();
        let memory = &self.memory;
        for (counter, bytes) in [
            (&memory.chunk_bytes, measured.active_and_sealed_bytes),
            (&memory.metadata_used_bytes, measured.metadata_cache_bytes),
            (
                &memory.persisted_index_used_bytes,
                measured.persisted_index_bytes,
            ),
            (
                &memory.persisted_mmap_used_bytes,
                measured.persisted_mmap_bytes,
            ),
            (&memory.tombstone_used_bytes, measured.tombstone_bytes),
        ] {
            counter.store(saturating_u64_from_usize(bytes), Ordering::Relaxed);
        }
        measured.budgeted_bytes
    }
}
