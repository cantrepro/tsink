use super::*;

impl ChunkStorage {
    pub(in super::super) fn compact_until_settled(&self) -> Result<()> {
        let _compaction = self.compaction_gate();
        for _ in 0..CLOSE_COMPACTION_MAX_PASSES {
            let changes = Self::compact_compactors_with_changes(
                self.persisted.numeric_compactor.as_ref(),
                self.persisted.blob_compactor.as_ref(),
                &self.observability,
            )
            .inspect_err(|_| {
                *self.persisted.pending_persisted_segment_diff.lock() =
                    PendingPersistedSegmentDiff::default();
                self.persisted
                    .persisted_index_dirty
                    .store(true, Ordering::Release);
            })?;
            if changes.is_empty() {
                break;
            }
            self.persisted
                .pending_persisted_segment_diff
                .lock()
                .record_compaction(&self.persisted.persisted_index_dirty, changes);
        }
        Ok(())
    }

    pub(in super::super) fn compact_compactors_with_changes(
        numeric_compactor: Option<&Compactor>,
        blob_compactor: Option<&Compactor>,
        metrics: &EngineMetrics,
    ) -> Result<PendingPersistedSegmentDiff> {
        let mut changes = PendingPersistedSegmentDiff::default();
        for compactor in [numeric_compactor, blob_compactor].into_iter().flatten() {
            let outcome = compactor.compact_once_with_changes()?;
            if !outcome.source_roots.is_empty() {
                metrics.compactions.fetch_add(1, Ordering::Relaxed);
                changes.record_changes(outcome.output_roots, outcome.source_roots);
            }
        }
        Ok(changes)
    }

    fn execute_close_pipeline(&self) -> Result<()> {
        let _drain = self.drain_writers_and_maintenance()?;
        self.flush_all_active()?;
        self.persist_segment()?;
        self.sweep_expired_persisted_segments()?;
        if self.memory_budget_value() != usize::MAX {
            self.refresh_memory_usage();
        }
        self.compact_until_settled()?;
        self.sync_persisted_segments_from_disk_if_dirty()?;
        self.sync_tombstones()?;
        self.checkpoint_series_registry_index()
    }

    pub(in super::super) fn close_impl(&self) -> Result<()> {
        self.start_close_transition()?;
        let close_result = self.execute_close_pipeline();
        self.finish_close_transition(close_result)
    }
}
