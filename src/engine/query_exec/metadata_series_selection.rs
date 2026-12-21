use roaring::RoaringTreemap;

use crate::query_matcher::CompiledSeriesMatcher;
use crate::SeriesSelection;

use super::candidate_planner::{CandidatePlanningResult, MetadataCandidatePlanner};
use super::metadata_postings::RuntimeMetadataPostingsProvider;
use super::{ChunkStorage, MetricSeries, Result};
pub(super) struct RuntimeMetadataCandidatePlan {
    pub(super) candidate_series_ids: RoaringTreemap,
    #[cfg(test)]
    pub(super) used_all_series_seed: bool,
    #[cfg(test)]
    pub(super) used_persisted_postings: bool,
}

impl ChunkStorage {
    pub(super) fn runtime_metadata_candidate_plan(
        &self,
        selection: &SeriesSelection,
        compiled_matchers: &[CompiledSeriesMatcher],
    ) -> RuntimeMetadataCandidatePlan {
        {
            let registry = self.catalog.registry.read();
            let persisted_index = self.persisted.persisted_index.read();
            #[cfg(test)]
            let all_series_postings_hook = self
                .persist_test_hooks
                .metadata_all_series_postings_hook
                .read()
                .clone();
            #[cfg(test)]
            let postings = RuntimeMetadataPostingsProvider::new(
                &registry,
                &persisted_index,
                all_series_postings_hook,
            );
            #[cfg(not(test))]
            let postings = RuntimeMetadataPostingsProvider::new(&registry, &persisted_index);

            #[cfg(test)]
            let direct_scan_hook = || self.invoke_metadata_direct_candidate_scan_hook();
            #[cfg(test)]
            let planner =
                MetadataCandidatePlanner::new(&postings, &registry, Some(&direct_scan_hook));
            #[cfg(not(test))]
            let planner = MetadataCandidatePlanner::new(&postings, &registry, None);

            #[cfg(test)]
            {
                let CandidatePlanningResult {
                    candidate_series_ids,
                    used_all_series_seed,
                } = planner.plan_series_candidates(selection, compiled_matchers);
                let used_persisted_postings = postings.uses_persisted_postings();
                RuntimeMetadataCandidatePlan {
                    candidate_series_ids,
                    used_all_series_seed,
                    used_persisted_postings,
                }
            }
            #[cfg(not(test))]
            {
                let CandidatePlanningResult {
                    candidate_series_ids,
                    ..
                } = planner.plan_series_candidates(selection, compiled_matchers);
                RuntimeMetadataCandidatePlan {
                    candidate_series_ids,
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) fn record_runtime_metadata_candidate_plan_hooks(
        &self,
        plan: &RuntimeMetadataCandidatePlan,
        compiled_matchers: &[CompiledSeriesMatcher],
    ) {
        if plan.used_all_series_seed {
            self.invoke_metadata_all_series_seed_hook();
        }
        if plan.used_persisted_postings && !compiled_matchers.is_empty() {
            self.invoke_metadata_persisted_postings_hook();
        }
    }

    pub(in crate::engine) fn select_series_impl(
        &self,
        selection: &SeriesSelection,
    ) -> Result<Vec<MetricSeries>> {
        if let Some(metric) = &selection.metric {
            crate::validation::validate_metric(metric)?;
        }
        let time_range = selection.normalized_time_range()?;
        let matchers = crate::query_matcher::compile_series_matchers(&selection.matchers)?;
        let plan = self.runtime_metadata_candidate_plan(selection, &matchers);
        #[cfg(test)]
        self.record_runtime_metadata_candidate_plan_hooks(&plan, &matchers);
        let mut ids = self.live_series_postings(plan.candidate_series_ids, true)?;
        if let Some((start, end)) = time_range {
            #[cfg(test)]
            if !ids.is_empty() {
                self.invoke_metadata_time_range_summary_hook();
            }
            ids = self.series_postings_with_data_in_time_range(ids, start, end)?;
        }
        let mut series = self.metric_series_for_ids(ids);
        series.retain(|item| {
            selection
                .metric
                .as_ref()
                .is_none_or(|name| item.name == *name)
                && matchers
                    .iter()
                    .all(|matcher| matcher.matches(&item.name, &item.labels))
        });
        series.sort();
        Ok(series)
    }
}
