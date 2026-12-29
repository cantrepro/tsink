use roaring::RoaringTreemap;

use crate::engine::series::SeriesId;
use crate::query_matcher::CompiledSelection;
use crate::SeriesSelection;

use super::candidate_planner::CandidatePlanner;
use super::metadata_postings::HybridPostings;
use super::{ChunkStorage, MetricSeries, Result};

impl ChunkStorage {
    pub(in crate::engine::storage_engine) fn selection_candidates(
        &self,
        filter: &CompiledSelection<'_>,
    ) -> RoaringTreemap {
        let use_persisted;
        let plan = {
            let registry = self.catalog.registry.read();
            let index = self.persisted.persisted_index.read();
            #[cfg(test)]
            let all_series = self
                .persist_test_hooks
                .metadata_all_series_postings_hook
                .read()
                .clone();
            #[cfg(test)]
            let direct_scan = || self.invoke_metadata_direct_candidate_scan_hook();

            use_persisted = !index.merged_postings.metric_postings.is_empty();
            if use_persisted {
                let postings = HybridPostings::new(&registry, &index);
                CandidatePlanner::plan(
                    &postings,
                    &registry,
                    filter,
                    #[cfg(test)]
                    Some(&direct_scan),
                    #[cfg(test)]
                    all_series.as_deref(),
                )
            } else {
                CandidatePlanner::plan(
                    &*registry,
                    &registry,
                    filter,
                    #[cfg(test)]
                    Some(&direct_scan),
                    #[cfg(test)]
                    all_series.as_deref(),
                )
            }
        };

        #[cfg(test)]
        {
            if plan.used_all_series_seed {
                self.invoke_metadata_all_series_seed_hook();
            }
            if use_persisted && !filter.matchers.is_empty() {
                self.invoke_metadata_persisted_postings_hook();
            }
        }
        plan.candidate_series_ids
    }

    fn live_candidates(
        &self,
        filter: &CompiledSelection<'_>,
        cutoff: i64,
    ) -> Result<RoaringTreemap> {
        let mut ids = self.live_series_postings(self.selection_candidates(filter), cutoff, true)?;
        if let Some((start, end)) = filter.range {
            ids = self.series_postings_with_data_in_time_range(ids, start.max(cutoff), end)?;
        }
        Ok(ids)
    }

    // An edit already has the IDs and excludes concurrent writers. Avoid
    // collecting, sorting and re-resolving every matching metric and label set.
    pub(in crate::engine::storage_engine) fn matching_series_ids(
        &self,
        filter: &CompiledSelection<'_>,
        cutoff: i64,
    ) -> Result<Vec<SeriesId>> {
        let ids = self.live_candidates(filter, cutoff)?;
        if filter.selection.metric.is_none() && filter.matchers.is_empty() {
            return Ok(ids.into_iter().collect());
        }
        let registry = self.catalog.registry.read();
        Ok(ids
            .into_iter()
            .filter(|&id| {
                registry
                    .decode_series_key(id)
                    .is_some_and(|key| filter.matches_key(&key.metric, &key.labels))
            })
            .collect())
    }

    pub(super) fn select_series_impl(
        &self,
        selection: &SeriesSelection,
    ) -> Result<Vec<MetricSeries>> {
        let filter = selection.compile()?;
        let cutoff = self.active_retention_cutoff().unwrap_or(i64::MIN);
        let mut series = self.metric_series_for_ids(self.live_candidates(&filter, cutoff)?);
        series.retain(|item| filter.matches_key(&item.name, item.labels()));
        series.sort_unstable();
        Ok(series)
    }
}
