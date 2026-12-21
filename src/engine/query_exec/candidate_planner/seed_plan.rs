use roaring::RoaringTreemap;

use crate::query_matcher::CompiledSeriesMatcher;
use crate::storage::SeriesMatcherOp;
use crate::SeriesSelection;

use super::bitmap_ops::bitmap_cardinality;
use super::{CandidateSeed, MatcherSeedMode, MetadataCandidatePlanner};

impl<'a, P: super::MetadataPostingsProvider + ?Sized> MetadataCandidatePlanner<'a, P> {
    fn coarse_seed_bitmap_for_matcher(
        &self,
        matcher: &CompiledSeriesMatcher,
    ) -> Option<RoaringTreemap> {
        if matcher.name == "__name__" || matcher.matches_empty {
            return None;
        }

        Some(
            self.postings
                .series_id_postings_for_label_name(&matcher.name)
                .unwrap_or_default(),
        )
    }

    pub(super) fn matcher_global_scan_cost(&self, matcher: &CompiledSeriesMatcher) -> usize {
        if matcher.name == "__name__" {
            return self.postings.metric_postings_count();
        }

        self.postings
            .series_id_postings_for_label_name(&matcher.name)
            .map(|bitmap| bitmap_cardinality(&bitmap))
            .unwrap_or_else(|| {
                if matcher.matches_empty {
                    self.postings.series_count()
                } else {
                    0
                }
            })
    }

    pub(super) fn indexed_execution_cost_for_matcher(
        &self,
        matcher: &CompiledSeriesMatcher,
    ) -> Option<usize> {
        if matcher.name == "__name__" {
            return match matcher.op {
                SeriesMatcherOp::Equal => Some(1),
                SeriesMatcherOp::RegexMatch => matcher
                    .finite_literal_values
                    .as_ref()
                    .map(|values| values.iter().filter(|value| !value.is_empty()).count()),
                SeriesMatcherOp::NotEqual | SeriesMatcherOp::RegexNoMatch => None,
            };
        }

        match matcher.op {
            SeriesMatcherOp::Equal | SeriesMatcherOp::NotEqual => Some(1),
            SeriesMatcherOp::RegexMatch | SeriesMatcherOp::RegexNoMatch => {
                matcher.finite_literal_values.as_ref().map(|values| {
                    let literal_cost = values.len();
                    literal_cost + usize::from(matcher.matches_empty)
                })
            }
        }
    }

    // Compute each potential seed once. A presence bitmap is only a
    // superset and needs a second filtering pass. Prefer an exact bitmap
    // on a tie and retain only the smallest one while planning.
    pub(super) fn initial_series_candidates(
        &self,
        selection: &SeriesSelection,
        matchers: &[CompiledSeriesMatcher],
    ) -> (RoaringTreemap, CandidateSeed, Vec<usize>) {
        let mut best = selection.metric.as_ref().map(|metric| {
            (
                self.postings
                    .series_id_postings_for_metric(metric)
                    .unwrap_or_default(),
                CandidateSeed::Metric,
            )
        });
        let mut costs = Vec::with_capacity(matchers.len());
        for (idx, matcher) in matchers.iter().enumerate() {
            let candidate = self
                .exact_lookup_bitmap_for_matcher(matcher)
                .map(|bitmap| (bitmap, MatcherSeedMode::Exact))
                .or_else(|| {
                    self.coarse_seed_bitmap_for_matcher(matcher)
                        .map(|bitmap| (bitmap, MatcherSeedMode::Coarse))
                });
            if let Some((bitmap, mode)) = candidate {
                costs.push((false, bitmap_cardinality(&bitmap), idx));
                if best.as_ref().is_none_or(|(current, seed)| {
                    bitmap.len() < current.len()
                        || (bitmap.len() == current.len()
                            && mode == MatcherSeedMode::Exact
                            && matches!(
                                seed,
                                CandidateSeed::Matcher {
                                    mode: MatcherSeedMode::Coarse,
                                    ..
                                }
                            ))
                }) {
                    best = Some((bitmap, CandidateSeed::Matcher { idx, mode }));
                }
            } else {
                let cost = self
                    .indexed_execution_cost_for_matcher(matcher)
                    .unwrap_or_else(|| self.matcher_global_scan_cost(matcher));
                costs.push((true, cost, idx));
            }
        }
        costs.sort_unstable();
        let (bitmap, seed) = best.unwrap_or_else(|| {
            if let Some(&(_, _, idx)) = costs.first() {
                (
                    self.exact_result_bitmap_for_matcher(&matchers[idx]),
                    CandidateSeed::Matcher {
                        idx,
                        mode: MatcherSeedMode::Exact,
                    },
                )
            } else {
                (
                    self.postings.all_series_postings(),
                    CandidateSeed::AllSeries,
                )
            }
        });
        (
            bitmap,
            seed,
            costs.into_iter().map(|(_, _, idx)| idx).collect(),
        )
    }
}
