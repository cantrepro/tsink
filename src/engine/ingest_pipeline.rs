use super::super::{ChunkStorage, Result, Row, SamplesBatchFrame};
use crate::WriteAcknowledgement;

#[path = "ingest_pipeline/apply.rs"]
mod apply;
#[path = "ingest_pipeline/capabilities.rs"]
mod capabilities;
#[path = "ingest_pipeline/commit.rs"]
mod commit;
#[path = "ingest_pipeline/phases.rs"]
mod phases;
#[path = "ingest_pipeline/prepare.rs"]
mod prepare;
#[path = "ingest_pipeline/resolve.rs"]
mod resolve;

use apply::WriteApplier;
use commit::WriteCommitter;
use phases::PendingPoint;
use prepare::WritePreparer;
use resolve::WriteResolver;

// Internal coordinator for live writes and WAL replay.
pub(super) struct IngestPipeline<'a> {
    storage: &'a ChunkStorage,
}

impl<'a> IngestPipeline<'a> {
    pub(super) fn new(storage: &'a ChunkStorage) -> Self {
        Self { storage }
    }

    pub(super) fn insert_rows(&self, rows: &[Row]) -> Result<WriteAcknowledgement> {
        self.storage.ensure_open()?;
        if rows.is_empty() {
            return Ok(WriteAcknowledgement::Durable);
        }
        // Keep the permit through post-commit pressure relief. It may still
        // publish segments and must finish before close releases the lock.
        let write_permit = self
            .storage
            .runtime
            .write_limiter
            .try_acquire_for(self.storage.runtime.write_timeout)?;
        // A write may pass the first lifecycle check and then block on permits while close starts.
        // Re-check after acquiring a permit so shutdown cannot race new writes through.
        self.storage.ensure_open()?;
        // Check the complete batch before hashing identities, taking registry
        // locks, or assigning an ID. This also bounds work for invalid input.
        crate::validation::validate_batch(rows)?;
        self.storage
            .check_masked_rows(rows.iter().map(Row::parts))?;
        if let Some(retention) = self.storage.memory_retention() {
            retention.reclaim_if_due()?;
            if self.storage.retention_prune_pending() {
                if let Some(_drain) = write_permit.try_drain_others() {
                    self.storage.reclaim_after_drain(|_| false)?;
                }
            }
        }
        let acknowledgement = {
            // This outer transaction lock is only about series-definition visibility. Once a
            // writer creates a series id, same-shard followers must stay behind it until the
            // defining WAL entry is either published or rolled back.
            let _registry_write_txn = self.storage.lock_registry_write_shards_for_rows(rows);

            let resolver = self.resolver();
            let preparer = self.preparer();
            let applier = self.applier();
            let committer = self.committer();

            let resolved = resolver.resolve_write_rows(rows)?;
            #[cfg(test)]
            super::super::test_hooks::invoke_commit_hook(
                &self.storage.persist_test_hooks.post_resolve_hook,
            );
            let prepared = preparer.prepare_resolved_write_or_rollback(&resolver, resolved)?;
            let staged = committer.stage_prepared_write_or_rollback(&applier, prepared)?;
            let applied = applier.apply_staged_write_or_rollback(staged)?;
            committer.publish_applied_write(&applier, applied)?
        };

        if self.storage.memory_budget_value() != usize::MAX {
            if let Err(err) = self.storage.enforce_memory_budget_if_needed() {
                self.storage
                    .observability
                    .record_maintenance_error("post-commit memory budget enforcement", &err);
                tracing::warn!(
                    error = %err,
                    "Committed write left post-commit memory maintenance degraded"
                );
            }
        }

        // Logged writes are checked together on the next worker tick.
        // Admission can still request an immediate pass. Without a WAL,
        // keep the prompt handoff of completed chunks to the disk worker.
        if self.storage.persisted.wal.is_none() && self.storage.persisted.has_lanes() {
            self.storage.notify_flush_thread();
        }
        Ok(acknowledgement)
    }

    pub(super) fn replay_wal_sample_batches(
        &self,
        sample_batches: Vec<SamplesBatchFrame>,
    ) -> Result<()> {
        if sample_batches.is_empty() {
            return Ok(());
        }

        // Grow only as successful decodes produce actual points. Counts in
        // a log record are untrusted until the payload has been validated.
        let mut pending_points = Vec::new();
        for batch in sample_batches {
            let series_id = batch.series_id;
            let lane = batch.lane;
            let points = batch.decode_points()?;
            pending_points.extend(points.into_iter().map(|point| PendingPoint {
                series_id,
                lane,
                ts: point.ts,
                value: point.value,
            }));
        }

        self.applier()
            .ingest_replayed_pending_points(pending_points)
    }

    fn resolver(&self) -> WriteResolver<'a> {
        WriteResolver::new(self.storage.write_resolve_context())
    }

    fn preparer(&self) -> WritePreparer<'a> {
        WritePreparer::new(self.storage.write_prepare_context())
    }

    fn applier(&self) -> WriteApplier<'a> {
        WriteApplier::new(self.storage.write_apply_context())
    }

    fn committer(&self) -> WriteCommitter<'a> {
        WriteCommitter::new(self.storage.write_commit_context())
    }
}
