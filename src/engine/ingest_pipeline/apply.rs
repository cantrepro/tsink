use super::super::super::{Result, TsinkError, WriteApplyContext};
use super::phases::{
    AppliedWrite, ApplyStagedWriteError, PendingPoint, PreparedWrite, StagedWrite,
};

pub(super) struct WriteApplier<'a> {
    engine: WriteApplyContext<'a>,
}

impl<'a> WriteApplier<'a> {
    pub(super) fn new(engine: WriteApplyContext<'a>) -> Self {
        Self { engine }
    }

    pub(super) fn rollback_prepared_write(&self, prepared: PreparedWrite) {
        self.engine
            .series_validation
            .rollback_created_series(&prepared.resolved.created_series);
    }

    pub(super) fn rollback_prepared_write_error(
        &self,
        prepared: PreparedWrite,
        err: TsinkError,
    ) -> TsinkError {
        self.rollback_prepared_write(prepared);
        err
    }

    pub(super) fn rollback_staged_write(
        &self,
        staged: StagedWrite<'a>,
        err: TsinkError,
    ) -> TsinkError {
        let StagedWrite {
            prepared,
            staged_wal,
            reserved_series,
            assigned_series_families,
        } = staged;
        let err = if let Some(staged_wal) = staged_wal {
            staged_wal.abort(err)
        } else {
            err
        };
        self.engine
            .series_validation
            .rollback_series_value_family_reservations(&assigned_series_families);
        self.engine
            .shard_mutation
            .rollback_empty_series_lane_reservations(self.engine.memory, &reserved_series);
        self.rollback_prepared_write(prepared);
        err
    }

    pub(super) fn apply_staged_write(
        &self,
        mut staged: StagedWrite<'a>,
    ) -> std::result::Result<AppliedWrite<'a>, ApplyStagedWriteError<'a>> {
        staged.reserved_series = match self
            .engine
            .shard_mutation
            .reserve_series_lanes(self.engine.memory, &staged.prepared.resolved.pending_points)
        {
            Ok(reserved_series) => reserved_series,
            Err(err) => return Err(Box::new((staged, err))),
        };

        #[cfg(test)]
        if staged.prepared.prepared_wal.is_some() {
            let hooks = self.engine.test_hooks;
            if let Some(hook) = hooks.post_samples_append_hook.read().clone() {
                hook();
            }
            if hooks
                .crash_after_samples_persisted
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                if let Some(wal) = staged.staged_wal.take() {
                    wal.wal_write.abandon();
                }
                panic!("simulated crash after WAL persistence before in-memory ingest");
            }
        }

        staged.assigned_series_families = match self
            .engine
            .series_validation
            .reserve_series_value_families(&staged.prepared.pending_series_families)
        {
            Ok(assigned_series_families) => assigned_series_families,
            Err(err) => return Err(Box::new((staged, err))),
        };

        let mutation = self.engine.shard_mutation;
        let stable = mutation.chunks.batch_gate.read();
        let points = std::mem::take(&mut staged.prepared.resolved.pending_points);
        let changes = match mutation.prepare_changes(points, false) {
            Ok(changes) => changes,
            Err(err) => return Err(Box::new((staged, err))),
        };
        if let Some(reservation) = &mut staged.prepared.reservation {
            let growth = mutation
                .buffer_growth(&changes)
                .saturating_add(staged.prepared.metadata_growth);
            if let Err(error) = self.engine.memory.resize_write(reservation, growth) {
                return Err(Box::new((staged, error)));
            }
        }
        Ok(AppliedWrite {
            staged,
            changes,
            _stable: stable,
        })
    }

    pub(super) fn install(&self, applied: AppliedWrite<'a>) {
        let created = &applied.staged.prepared.resolved.created_series;
        if !created.is_empty() {
            self.engine.series_validation.with_registry(|registry| {
                registry.commit_created_series(created);
            });
        }
        self.engine.shard_mutation.install_changes(
            self.engine.memory,
            self.engine.publication,
            applied.changes,
        );
        self.engine
            .publication
            .mark_series_pending(created.iter().map(|resolution| resolution.series_id));
    }

    pub(super) fn apply_staged_write_or_rollback(
        &self,
        staged: StagedWrite<'a>,
    ) -> Result<AppliedWrite<'a>> {
        match self.apply_staged_write(staged) {
            Ok(applied) => Ok(applied),
            Err(err) => {
                let (staged, err) = *err;
                Err(self.rollback_staged_write(staged, err))
            }
        }
    }
    pub(super) fn ingest_replayed_pending_points(
        &self,
        pending_points: Vec<PendingPoint>,
    ) -> Result<()> {
        if pending_points.is_empty() {
            return Ok(());
        }

        let grouped_points = PendingPoint::group_indexes_by_series(&pending_points)?;
        for (series_id, (lane, _)) in &grouped_points {
            self.engine
                .series_validation
                .validate_lane(*series_id, *lane)?;
        }
        let pending_series_families = self
            .engine
            .series_validation
            .validate_families(&pending_points, &grouped_points)?;
        let reserved_series = self
            .engine
            .shard_mutation
            .reserve_series_lanes(self.engine.memory, &pending_points)?;
        // Recovery is replaying already-committed WAL writes, so it must rebuild the in-memory
        // state without re-running admission-control or retention rejections from live ingest.
        let assigned_series_families = match self
            .engine
            .series_validation
            .reserve_series_value_families(&pending_series_families)
        {
            Ok(assigned_series_families) => assigned_series_families,
            Err(err) => {
                self.engine
                    .shard_mutation
                    .rollback_empty_series_lane_reservations(self.engine.memory, &reserved_series);
                return Err(err);
            }
        };

        let mutation = self.engine.shard_mutation;
        let _stable = mutation.chunks.batch_gate.read();
        match mutation.prepare_changes(pending_points, true) {
            Ok(changes) => {
                mutation.install_changes(self.engine.memory, self.engine.publication, changes)
            }
            Err(err) => {
                self.engine
                    .series_validation
                    .rollback_series_value_family_reservations(&assigned_series_families);
                self.engine
                    .shard_mutation
                    .rollback_empty_series_lane_reservations(self.engine.memory, &reserved_series);
                return Err(err);
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::commit::WriteCommitter;
    use super::super::prepare::WritePreparer;
    use super::super::resolve::WriteResolver;
    use super::WriteApplier;
    use crate::engine::storage_engine::{
        ChunkStorage, ChunkStorageOptions, ValueLane, WAL_DIR_NAME,
    };
    use crate::engine::wal::WalSyncMode;
    use crate::engine::wal::{FramedWal, ReplayFrame};
    use crate::TsinkError;
    use crate::{DataPoint, Label, Row};
    use tempfile::TempDir;

    fn assert_engine_memory_usage_reconciled(storage: &ChunkStorage) {
        if !storage.memory.accounting_enabled {
            return;
        }

        let incremental = storage.memory_observability_snapshot();
        let reconciled_total = storage.refresh_memory_usage();
        let reconciled = storage.memory_observability_snapshot();

        assert_eq!(incremental.budgeted_bytes, reconciled_total);
        assert_eq!(incremental, reconciled);
    }

    #[test]
    fn staged_rollback_aborts_wal_bytes_before_error_returns() {
        let temp_dir = TempDir::new().unwrap();
        let wal =
            FramedWal::open(temp_dir.path().join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
        let storage = ChunkStorage::new_with_data_path_and_options(
            2,
            Some(wal),
            None,
            None,
            1,
            ChunkStorageOptions {
                memory_budget_bytes: 1_000_000,
                ..ChunkStorageOptions::default()
            },
        )
        .unwrap();
        let labels = vec![Label::new("host", "a")];
        let metric = "staged_rollback_metric";

        storage
            .insert_rows(&[Row::with_labels(
                metric,
                labels.clone(),
                DataPoint::new(1, 1.0),
            )])
            .unwrap();

        let sample_batches_before: usize = storage
            .persisted
            .wal
            .as_ref()
            .unwrap()
            .replay_frames()
            .unwrap()
            .into_iter()
            .map(|frame| match frame {
                ReplayFrame::Samples(batches) => batches.len(),
                ReplayFrame::SeriesDefinition(_) => 0,
            })
            .sum();

        let resolver = WriteResolver::new(storage.write_resolve_context());
        let preparer = WritePreparer::new(storage.write_prepare_context());
        let applier = WriteApplier::new(storage.write_apply_context());
        let committer = WriteCommitter::new(storage.write_commit_context());

        let resolved = resolver
            .resolve_write_rows(&[Row::with_labels(
                metric,
                labels.clone(),
                DataPoint::new(2, 2.0),
            )])
            .unwrap();
        let prepared = preparer
            .prepare_resolved_write(resolved)
            .expect("prepare should succeed");
        let staged = committer
            .stage_prepared_write(prepared)
            .expect("stage should succeed");

        let series_id = storage
            .catalog
            .registry
            .read()
            .resolve_existing(metric, &labels)
            .unwrap()
            .series_id;
        storage
            .active_shard(series_id)
            .write()
            .get_mut(&series_id)
            .unwrap()
            .lane = ValueLane::Blob;

        let err = match applier.apply_staged_write_or_rollback(staged) {
            Ok(_) => panic!("apply should fail after the injected lane drift"),
            Err(err) => err,
        };
        assert!(matches!(
            err,
            TsinkError::ValueTypeMismatch { expected, actual }
                if expected == "blob" && actual == "numeric"
        ));

        let sample_batches_after: usize = storage
            .persisted
            .wal
            .as_ref()
            .unwrap()
            .replay_frames()
            .unwrap()
            .into_iter()
            .map(|frame| match frame {
                ReplayFrame::Samples(batches) => batches.len(),
                ReplayFrame::SeriesDefinition(_) => 0,
            })
            .sum();
        assert_eq!(sample_batches_after, sample_batches_before);
        assert_engine_memory_usage_reconciled(&storage);
    }
}
