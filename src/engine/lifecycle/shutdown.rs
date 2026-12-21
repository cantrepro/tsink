use super::*;

impl ChunkStorage {
    pub(in super::super) fn compact_until_settled(&self) -> Result<()> {
        let _compaction = self.compaction_gate();
        for _ in 0..CLOSE_COMPACTION_MAX_PASSES {
            let changes = Self::compact_compactors_with_changes(
                self.persisted.numeric_compactor.as_ref(),
                self.persisted.blob_compactor.as_ref(),
                Some(&self.observability),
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
        observability: Option<&StorageObservabilityCounters>,
    ) -> Result<PendingPersistedSegmentDiff> {
        let mut changes = PendingPersistedSegmentDiff::default();
        if let Some(compactor) = numeric_compactor {
            changes.merge(Self::run_compactor_once(compactor, observability)?);
        }
        if let Some(compactor) = blob_compactor {
            changes.merge(Self::run_compactor_once(compactor, observability)?);
        }
        Ok(changes)
    }

    fn run_compactor_once(
        compactor: &Compactor,
        observability: Option<&StorageObservabilityCounters>,
    ) -> Result<PendingPersistedSegmentDiff> {
        let started = Instant::now();
        match compactor.compact_once_with_changes() {
            Ok(outcome) => {
                let stats = outcome.stats;
                if let Some(obs) = observability {
                    obs.record_compaction_result(stats, elapsed_nanos_u64(started));
                }
                let mut changes = PendingPersistedSegmentDiff::default();
                if stats.compacted {
                    changes.record_changes(outcome.output_roots, outcome.source_roots);
                }
                Ok(changes)
            }
            Err(err) => {
                if let Some(obs) = observability {
                    obs.record_compaction_error(elapsed_nanos_u64(started));
                }
                Err(err)
            }
        }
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
