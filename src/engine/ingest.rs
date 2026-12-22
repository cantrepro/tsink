use super::{ChunkStorage, Result, Row, SamplesBatchFrame, ValueLane};
use crate::WriteAcknowledgement;

#[path = "ingest_pipeline.rs"]
mod pipeline;

impl ChunkStorage {
    fn ingest_pipeline(&self) -> pipeline::IngestPipeline<'_> {
        pipeline::IngestPipeline::new(self)
    }

    pub(super) fn insert_rows_impl(&self, rows: &[Row]) -> Result<WriteAcknowledgement> {
        self.ingest_pipeline().insert_rows(rows)
    }

    pub(super) fn replay_wal_sample_batches(
        &self,
        sample_batches: Vec<SamplesBatchFrame>,
    ) -> Result<()> {
        self.ingest_pipeline()
            .replay_wal_sample_batches(sample_batches)
    }
}

fn lane_name(lane: ValueLane) -> &'static str {
    match lane {
        ValueLane::Numeric => "numeric",
        ValueLane::Blob => "blob",
    }
}
