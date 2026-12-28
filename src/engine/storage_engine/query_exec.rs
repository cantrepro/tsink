use std::sync::atomic::Ordering;

use crate::engine::series::{SeriesId, SeriesRegistry};
use crate::{MetricSeries, Result};

#[cfg(test)]
use super::IngestCommitHook;
use super::{
    state, Chunk, ChunkStorage, PersistedChunkRef, PersistedIndexState, SealedChunkKey,
    SeriesVisibilitySummary,
};

mod candidate_planner;
mod metadata_api;
mod metadata_postings;
mod metadata_series_selection;
mod select_api;
mod time_range_filter;
mod time_range_planner;

impl ChunkStorage {
    fn request_background_persisted_refresh_if_needed(&self) {
        if self.persisted.persisted_index_dirty.load(Ordering::SeqCst) {
            self.notify_persisted_refresh_thread();
        }
    }
}

impl ChunkStorage {
    pub(super) fn metric_series_for_ids<I>(&self, series_ids: I) -> Vec<MetricSeries>
    where
        I: IntoIterator<Item = SeriesId>,
    {
        let registry = self.catalog.registry.read();
        series_ids
            .into_iter()
            .filter_map(|series_id| {
                registry
                    .decode_series_key(series_id)
                    .map(|series_key| MetricSeries {
                        name: series_key.metric,
                        labels: series_key.labels,
                    })
            })
            .collect()
    }

    pub(super) fn resolve_series_batch(
        &self,
        series: &[MetricSeries],
        output: &mut crate::query_memory::ReadCharge,
    ) -> Result<Vec<(MetricSeries, Option<SeriesId>)>> {
        let registry = self.catalog.registry.read();
        let mut resolved = Vec::new();
        for item in series {
            output.series(item)?;
            let series_id = registry
                .resolve_existing(&item.name, &item.labels)
                .map(|resolution| resolution.series_id);
            resolved.push((item.clone(), series_id));
        }
        Ok(resolved)
    }
}
