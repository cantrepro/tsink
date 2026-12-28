use super::*;

mod materialized_series;
mod summaries;

impl ChunkStorage {
    pub(in crate::engine::storage_engine) fn with_series_visibility_summaries<R>(
        &self,
        f: impl FnOnce(&HashMap<SeriesId, SeriesVisibilitySummary>) -> R,
    ) -> R {
        let summaries = self.visibility.series_visibility_summaries.read();
        f(&summaries)
    }
}
