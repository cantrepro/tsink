use super::*;
use parking_lot::Mutex;
use std::sync::atomic::AtomicBool;

impl ChunkStorage {
    pub(in super::super) fn compact_until_settled(&self) -> Result<()> {
        let _compaction = self.compaction_gate();
        for _ in 0..CLOSE_COMPACTION_MAX_PASSES {
            if !Self::compact_and_record(
                self.persisted.numeric_compactor.as_ref(),
                self.persisted.blob_compactor.as_ref(),
                &self.observability,
                &self.persisted.pending_persisted_segment_diff,
                &self.persisted.persisted_index_dirty,
            )? {
                break;
            }
        }
        Ok(())
    }

    // Caller holds the compaction gate through the inventory change and
    // its publication to the refresh worker.
    pub(in super::super) fn compact_and_record(
        numeric_compactor: Option<&Compactor>,
        blob_compactor: Option<&Compactor>,
        metrics: &EngineMetrics,
        pending: &Mutex<PendingPersistedSegmentDiff>,
        dirty: &AtomicBool,
    ) -> Result<bool> {
        let mut changes = PendingPersistedSegmentDiff::default();
        for compactor in [numeric_compactor, blob_compactor].into_iter().flatten() {
            let outcome = compactor.compact_once_with_changes().inspect_err(|_| {
                // Either lane might already have published roots. A partial
                // diff cannot describe this pass, so request a full scan.
                *pending.lock() = PendingPersistedSegmentDiff::default();
                dirty.store(true, Ordering::Release);
            })?;
            if !outcome.source_roots.is_empty() {
                metrics.compactions.fetch_add(1, Ordering::Relaxed);
                changes.record_changes(outcome.output_roots, outcome.source_roots);
            }
        }
        if changes.is_empty() {
            return Ok(false);
        }
        pending.lock().record_compaction(dirty, changes);
        Ok(true)
    }

    fn execute_close_pipeline(&self) -> Result<()> {
        let _drain = self.drain_writers_and_maintenance()?;
        // Once a paired inventory has been renamed, recovery owns the
        // output roots. Do not overwrite that decision during shutdown.
        if self
            .coordination
            .edit_recovery_required
            .load(Ordering::Acquire)
        {
            return Ok(());
        }
        let sealed_through = self.flush_all_active()?;
        self.persist_segment_through(sealed_through)?;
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
