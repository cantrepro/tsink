use super::super::super::{Result, WriteApplyContext, WriteCommitContext};
use super::phases::{AppliedWrite, PreparedWrite, StagePreparedWriteError, StagedWrite};
use crate::WriteAcknowledgement;

impl<'a> WriteCommitContext<'a> {
    pub(super) fn stage(
        &self,
        prepared: PreparedWrite,
    ) -> std::result::Result<StagedWrite<'a>, StagePreparedWriteError> {
        let staged_wal = match self.stage_wal_write(
            &prepared.resolved.pending_points,
            prepared.prepared_wal.as_ref(),
        ) {
            Ok(staged_wal) => staged_wal,
            Err(err) => return Err(Box::new((prepared, err))),
        };

        Ok(StagedWrite {
            prepared,
            staged_wal,
            reserved_series: Vec::new(),
            assigned_series_families: Vec::new(),
        })
    }

    pub(super) fn stage_or_rollback(
        &self,
        applier: &WriteApplyContext<'a>,
        prepared: PreparedWrite,
    ) -> Result<StagedWrite<'a>> {
        match self.stage(prepared) {
            Ok(staged) => Ok(staged),
            Err(err) => {
                let (prepared, err) = *err;
                applier.rollback_prepared(prepared);
                Err(err)
            }
        }
    }

    pub(super) fn publish(
        &self,
        applier: &WriteApplyContext<'a>,
        mut applied: AppliedWrite<'a>,
    ) -> Result<WriteAcknowledgement> {
        #[cfg(test)]
        if self
            .test_hooks
            .crash_before_publish_persisted
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            if let Some(staged) = applied.staged.staged_wal.take() {
                staged.wal_write.abandon();
            }
            panic!("simulated crash after staging before WAL publish");
        }
        let result = match (self.wal, &mut applied.staged.staged_wal) {
            (Some(wal), Some(staged)) => staged.publish(wal),
            _ => Ok(WriteAcknowledgement::Volatile),
        };
        match result {
            Ok(acknowledgement) => {
                #[cfg(test)]
                crate::engine::interruption::hit("wal.before_install");
                applier.install(applied);
                #[cfg(test)]
                crate::engine::interruption::hit("wal.installed");
                Ok(acknowledgement)
            }
            Err(err @ crate::TsinkError::CommitUncertain { .. }) => {
                // The new marker is visible. Complete the in-memory handoff,
                // but never report a durable acknowledgement.
                applier.install(applied);
                Err(err)
            }
            Err(err) => Err(applier.rollback_staged(applied.staged, err)),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::storage_engine::{ChunkStorage, WAL_DIR_NAME};
    use crate::engine::wal::FramedWal;
    use crate::engine::wal::WalSyncMode;
    use crate::WriteAcknowledgement;
    use crate::{DataPoint, Label, Row};
    use tempfile::TempDir;

    #[test]
    fn publish_phase_is_the_only_step_that_advances_committed_visibility() {
        let temp_dir = TempDir::new().unwrap();
        let wal =
            FramedWal::open(temp_dir.path().join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
        let storage = ChunkStorage::new(2, Some(wal));
        let labels = vec![Label::new("host", "a")];
        let metric = "phase_boundary_metric";

        let resolver = storage.write_resolve_context();
        let preparer = storage.write_prepare_context();
        let applier = storage.write_apply_context();
        let committer = storage.write_commit_context();

        let resolved = resolver
            .resolve(&[Row::with_labels(
                metric,
                labels.clone(),
                DataPoint::new(1, 1.0),
            )])
            .unwrap();
        let prepared = preparer
            .prepare_or_rollback(resolved)
            .expect("prepare should succeed");
        let staged = committer
            .stage_or_rollback(&applier, prepared)
            .expect("stage should succeed");

        assert!(storage
            .persisted
            .wal
            .as_ref()
            .unwrap()
            .replay_committed_writes()
            .unwrap()
            .is_empty());

        let applied = match applier.apply_or_rollback(staged) {
            Ok(applied) => applied,
            Err(_) => panic!("apply should succeed before publish"),
        };
        assert_eq!(
            storage.select(metric, &labels, 0, 10).unwrap(),
            Vec::<DataPoint>::new()
        );
        assert!(
            storage
                .persisted
                .wal
                .as_ref()
                .unwrap()
                .replay_committed_writes()
                .unwrap()
                .is_empty(),
            "applied-but-unpublished writes must stay behind the logical WAL boundary"
        );
        assert!(
            !storage
                .persisted
                .wal
                .as_ref()
                .unwrap()
                .replay_frames()
                .unwrap()
                .is_empty(),
            "the stage phase should persist WAL bytes before publish"
        );

        let committed = committer.publish(&applier, applied).unwrap();
        assert_eq!(
            storage.select(metric, &labels, 0, 10).unwrap(),
            vec![DataPoint::new(1, 1.0)]
        );
        assert!(matches!(
            committed,
            WriteAcknowledgement::Durable | WriteAcknowledgement::Appended
        ));
        assert_eq!(
            storage
                .persisted
                .wal
                .as_ref()
                .unwrap()
                .replay_committed_writes()
                .unwrap()
                .len(),
            1
        );
    }
}
