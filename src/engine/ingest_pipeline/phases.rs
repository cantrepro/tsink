use std::collections::BTreeMap;

use super::super::super::{
    SeriesId, SeriesResolution, SeriesValueFamily, TsinkError, Value, ValueLane, WalHighWatermark,
};
use crate::engine::wal::{FramedWal, LogicalWalWrite};
use crate::{Result, WriteAcknowledgement};

#[derive(Debug)]
pub(super) struct PendingPoint {
    pub(super) series_id: SeriesId,
    pub(super) lane: ValueLane,
    pub(super) ts: i64,
    pub(super) value: Value,
}

#[derive(Debug)]
pub(super) struct PreparedWalWrite {
    pub(super) encoded_series_definition_payloads: Vec<Vec<u8>>,
    pub(super) encoded_samples_payload: Option<Vec<u8>>,
    pub(super) encoded_bytes: u64,
}

#[derive(Debug)]
pub(super) struct ResolvedWrite {
    pub(super) pending_points: Vec<PendingPoint>,
    pub(super) created_series: Vec<SeriesResolution>,
    // Already included in the registry counter when admission runs.
    pub(super) registry_growth_bytes: usize,
}

#[derive(Debug)]
pub(super) struct PreparedWrite {
    pub(super) resolved: ResolvedWrite,
    pub(super) prepared_wal: Option<PreparedWalWrite>,
    pub(super) reservation: Option<super::super::super::WriteReservation>,
    pub(super) metadata_growth: usize,
    pub(super) pending_series_families: BTreeMap<SeriesId, SeriesValueFamily>,
}

pub(super) struct StagedWalWrite<'a> {
    pub(super) wal_write: LogicalWalWrite<'a>,
    pub(super) committed_highwater: WalHighWatermark,
}

impl StagedWalWrite<'_> {
    pub(super) fn publish(&mut self, wal: &FramedWal) -> Result<WriteAcknowledgement> {
        let published = self.wal_write.publish()?;
        debug_assert_eq!(published, self.committed_highwater);
        Ok(if wal.current_durable_highwater() >= published {
            WriteAcknowledgement::Durable
        } else {
            WriteAcknowledgement::Appended
        })
    }

    pub(super) fn abort(self, err: TsinkError) -> TsinkError {
        match self.wal_write.abort() {
            Ok(()) => err,
            Err(abort_err) => TsinkError::Wal {
                operation: "abort staged logical write".to_string(),
                details: format!("write failed: {err}; WAL rollback failed: {abort_err}"),
            },
        }
    }
}

pub(super) struct StagedWrite<'a> {
    pub(super) prepared: PreparedWrite,
    pub(super) staged_wal: Option<StagedWalWrite<'a>>,
    pub(super) reserved_series: Vec<SeriesId>,
    pub(super) assigned_series_families: Vec<SeriesId>,
}

pub(super) struct PreparedShard {
    pub(super) index: usize,
    pub(super) states: BTreeMap<SeriesId, super::super::super::ActiveSeriesState>,
    pub(super) finalized: Vec<(SeriesId, super::super::super::Chunk)>,
    pub(super) timestamps: Vec<(SeriesId, i64)>,
}

pub(super) struct AppliedWrite<'a> {
    pub(super) staged: StagedWrite<'a>,
    pub(super) changes: Vec<PreparedShard>,
    pub(super) _stable: parking_lot::RwLockReadGuard<'a, ()>,
}

pub(super) type PrepareResolvedWriteError = Box<(ResolvedWrite, TsinkError)>;
pub(super) type StagePreparedWriteError = Box<(PreparedWrite, TsinkError)>;
pub(super) type ApplyStagedWriteError<'a> = Box<(StagedWrite<'a>, TsinkError)>;
