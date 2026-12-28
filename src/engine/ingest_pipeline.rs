//! Coordinate live batches and WAL replay. Each phase gets only its own state.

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

use phases::PendingPoint;

impl ChunkStorage {
    pub(in crate::engine::storage_engine) fn insert_rows_impl(
        &self,
        rows: &[Row],
    ) -> Result<WriteAcknowledgement> {
        self.ensure_open()?;
        if rows.is_empty() {
            return Ok(WriteAcknowledgement::Durable);
        }
        // Keep the permit through post-commit pressure relief. It may still
        // publish segments and must finish before close releases the lock.
        let write_permit = self
            .runtime
            .write_limiter
            .try_acquire_for(self.runtime.write_timeout)?;
        // A write may pass the first lifecycle check and then block on permits while close starts.
        // Re-check after acquiring a permit so shutdown cannot race new writes through.
        self.ensure_open()?;
        // Check the complete batch before hashing identities, taking registry
        // locks, or assigning an ID. This also bounds work for invalid input.
        crate::validation::validate_batch(rows)?;
        self.check_masked_rows(rows.iter().map(Row::parts))?;
        if let Some(retention) = self.memory_retention() {
            retention.reclaim_if_due()?;
            if self.retention_prune_pending() {
                if let Some(_drain) = write_permit.try_drain_others() {
                    self.reclaim_after_drain(|_| false)?;
                }
            }
        }
        let acknowledgement = {
            // This outer transaction lock is only about series-definition visibility. Once a
            // writer creates a series id, same-shard followers must stay behind it until the
            // defining WAL entry is either published or rolled back.
            let _registry_write_txn = self.catalog.lock_write_shards_for_rows(rows);

            let resolver = self.write_resolve_context();
            let preparer = self.write_prepare_context();
            let applier = self.write_apply_context();
            let committer = self.write_commit_context();

            let resolved = resolver.resolve(rows)?;
            #[cfg(test)]
            super::super::test_hooks::invoke_commit_hook(
                &self.persist_test_hooks.post_resolve_hook,
            );
            let prepared = preparer.prepare_or_rollback(resolved)?;
            let staged = committer.stage_or_rollback(&applier, prepared)?;
            let applied = applier.apply_or_rollback(staged)?;
            committer.publish(&applier, applied)?
        };

        if self.memory_budget_value() != usize::MAX {
            if let Err(err) = self.enforce_memory_budget_if_needed() {
                self.observability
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
        if self.persisted.wal.is_none() && self.persisted.has_lanes() {
            self.notify_flush_thread();
        }
        Ok(acknowledgement)
    }

    pub(in crate::engine::storage_engine) fn replay_wal_sample_batches(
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

        self.write_apply_context().replay(pending_points)
    }
}
