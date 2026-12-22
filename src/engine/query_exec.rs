use std::sync::atomic::Ordering;

use crate::engine::series::{SeriesId, SeriesRegistry};
use crate::{MetricSeries, Result};

use super::query_read::RawSeriesPagination;
#[cfg(test)]
use super::IngestCommitHook;
use super::{
    saturating_u64_from_usize, state, Chunk, ChunkStorage, PersistedChunkRef, PersistedIndexState,
    SealedChunkKey, SeriesVisibilitySummary,
};

#[path = "query_exec/candidate_planner.rs"]
mod candidate_planner;
#[path = "query_exec/metadata_api.rs"]
mod metadata_api;
#[path = "query_exec/metadata_postings.rs"]
mod metadata_postings;
#[path = "query_exec/metadata_series_selection.rs"]
mod metadata_series_selection;
#[path = "query_exec/scan_api.rs"]
mod scan_api;
#[path = "query_exec/select_api.rs"]
mod select_api;
#[path = "query_exec/time_range_filter.rs"]
mod time_range_filter;
#[path = "query_exec/time_range_planner.rs"]
mod time_range_planner;

impl ChunkStorage {
    fn request_background_persisted_refresh_if_needed(&self) {
        if self.persisted.persisted_index_dirty.load(Ordering::SeqCst) {
            self.notify_persisted_refresh_thread();
        }
    }
}

impl ChunkStorage {
    pub(super) fn resolve_series_batch(
        &self,
        series: &[MetricSeries],
    ) -> Vec<(MetricSeries, Option<SeriesId>)> {
        let registry = self.catalog.registry.read();
        let mut resolved = Vec::with_capacity(series.len());
        for item in series {
            let series_id = registry
                .resolve_existing(&item.name, &item.labels)
                .map(|resolution| resolution.series_id);
            resolved.push((item.clone(), series_id));
        }
        resolved
    }

    pub(super) fn resolved_series_for_metric(&self, metric: &str) -> Vec<(SeriesId, MetricSeries)> {
        let registry = self.catalog.registry.read();
        registry
            .series_ids_for_metric(metric)
            .into_iter()
            .map(|series_id| {
                let labels = registry
                    .decode_series_key(series_id)
                    .map(|key| key.labels)
                    .unwrap_or_default();
                (
                    series_id,
                    MetricSeries {
                        name: metric.to_string(),
                        labels,
                    },
                )
            })
            .collect()
    }
}
