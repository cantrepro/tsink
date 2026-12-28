use crate::engine::series::PostingList;
use roaring::RoaringTreemap;

#[cfg(test)]
use super::SeriesId;
use super::{PersistedIndexState, SeriesRegistry};

pub(super) trait MetadataPostingsProvider {
    fn all_series_postings(&self) -> RoaringTreemap;
    fn series_count(&self) -> usize;
    fn series_id_postings_for_metric(&self, metric: &str) -> Option<RoaringTreemap>;
    fn series_id_postings_for_label_name(&self, label_name: &str) -> Option<RoaringTreemap>;
    fn missing_label_postings_for_name(&self, label_name: &str) -> Option<RoaringTreemap>;
    fn postings_for_label(&self, label_name: &str, label_value: &str) -> Option<RoaringTreemap>;
    fn for_each_postings_for_label_name(
        &self,
        label_name: &str,
        visit: impl FnMut(&str, &PostingList),
    );

    fn label_postings_where_for_name(
        &self,
        label_name: &str,
        mut predicate: impl FnMut(&str) -> bool,
    ) -> RoaringTreemap {
        let mut matched = RoaringTreemap::new();
        self.for_each_postings_for_label_name(label_name, |label_value, series_ids| {
            if predicate(label_value) {
                series_ids.union_into(&mut matched);
            }
        });
        matched
    }
}

impl MetadataPostingsProvider for SeriesRegistry {
    fn all_series_postings(&self) -> RoaringTreemap {
        self.all_series_postings()
    }

    fn series_count(&self) -> usize {
        self.series_count()
    }

    fn series_id_postings_for_metric(&self, metric: &str) -> Option<RoaringTreemap> {
        self.series_id_postings_for_metric(metric)
    }

    fn series_id_postings_for_label_name(&self, label_name: &str) -> Option<RoaringTreemap> {
        self.series_id_postings_for_label_name(label_name)
    }

    fn missing_label_postings_for_name(&self, label_name: &str) -> Option<RoaringTreemap> {
        let name_id = self.label_name_id(label_name)?;
        Some(self.missing_label_postings_for_id(name_id))
    }

    fn postings_for_label(&self, label_name: &str, label_value: &str) -> Option<RoaringTreemap> {
        self.postings_for_label(label_name, label_value)
    }

    fn for_each_postings_for_label_name(
        &self,
        label_name: &str,
        visit: impl FnMut(&str, &PostingList),
    ) {
        let Some(label_name_id) = self.label_name_id(label_name) else {
            return;
        };

        self.for_each_postings_for_label_name_id(label_name_id, visit);
    }
}

pub(super) struct HybridPostings<'a> {
    registry: &'a SeriesRegistry,
    index: &'a PersistedIndexState,
}

impl<'a> HybridPostings<'a> {
    pub(super) fn new(registry: &'a SeriesRegistry, index: &'a PersistedIndexState) -> Self {
        Self { registry, index }
    }

    fn union_postings(
        left: Option<RoaringTreemap>,
        right: Option<RoaringTreemap>,
    ) -> Option<RoaringTreemap> {
        match (left, right) {
            (Some(mut left), Some(right)) => {
                left |= right;
                Some(left)
            }
            (Some(left), None) => Some(left),
            (None, Some(right)) => Some(right),
            (None, None) => None,
        }
    }

    fn delta_bitmap(&self, bitmap: Option<RoaringTreemap>) -> Option<RoaringTreemap> {
        let mut bitmap = bitmap?;
        bitmap &= self.delta_series_ids();
        (!bitmap.is_empty()).then_some(bitmap)
    }

    fn delta_series_ids(&self) -> &RoaringTreemap {
        &self.index.runtime_metadata_delta_series_ids
    }
}

impl MetadataPostingsProvider for HybridPostings<'_> {
    fn all_series_postings(&self) -> RoaringTreemap {
        let mut merged = self.index.merged_postings.series_postings.clone();
        merged |= self.delta_series_ids();
        merged
    }

    fn series_count(&self) -> usize {
        self.registry.series_count()
    }

    fn series_id_postings_for_metric(&self, metric: &str) -> Option<RoaringTreemap> {
        Self::union_postings(
            self.index
                .merged_postings
                .series_id_postings_for_metric(metric)
                .cloned(),
            self.delta_bitmap(self.registry.series_id_postings_for_metric(metric)),
        )
    }

    fn series_id_postings_for_label_name(&self, label_name: &str) -> Option<RoaringTreemap> {
        Self::union_postings(
            self.index
                .merged_postings
                .series_id_postings_for_label_name(label_name)
                .cloned(),
            self.delta_bitmap(self.registry.series_id_postings_for_label_name(label_name)),
        )
    }

    fn missing_label_postings_for_name(&self, label_name: &str) -> Option<RoaringTreemap> {
        let mut missing = self
            .index
            .merged_postings
            .missing_label_postings_for_name(label_name);
        if let Some(name_id) = self.registry.label_name_id(label_name) {
            let mut delta = self.registry.missing_label_postings_for_id(name_id);
            delta &= self.delta_series_ids();
            missing |= delta;
        } else {
            missing |= self.delta_series_ids();
        }
        Some(missing)
    }

    fn postings_for_label(&self, label_name: &str, label_value: &str) -> Option<RoaringTreemap> {
        Self::union_postings(
            self.index
                .merged_postings
                .postings_for_label(label_name, label_value),
            self.delta_bitmap(self.registry.postings_for_label(label_name, label_value)),
        )
    }

    fn for_each_postings_for_label_name(
        &self,
        label_name: &str,
        mut visit: impl FnMut(&str, &PostingList),
    ) {
        self.index
            .merged_postings
            .for_each_postings_for_label_name(label_name, &mut visit);
        let Some(label_name_id) = self.registry.label_name_id(label_name) else {
            return;
        };
        self.registry.for_each_postings_for_label_name_id(
            label_name_id,
            |label_value, series_ids| {
                let delta_series_ids = series_ids.intersection(self.delta_series_ids());
                if !delta_series_ids.is_empty() {
                    visit(label_value, &delta_series_ids);
                }
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use roaring::RoaringTreemap;

    use super::*;
    use crate::engine::segment::SegmentPostingsIndex;
    use crate::Label;

    fn bitmap(series_ids: &[SeriesId]) -> RoaringTreemap {
        series_ids.iter().copied().collect()
    }

    #[test]
    fn hybrid_postings_union_persisted_and_runtime_delta_series() {
        let registry = SeriesRegistry::new();
        let persisted = registry
            .register_series_with_id(1, "cpu", &[Label::new("host", "persisted")])
            .unwrap();
        let runtime = registry
            .register_series_with_id(
                2,
                "cpu",
                &[Label::new("host", "runtime"), Label::new("job", "api")],
            )
            .unwrap();

        let mut persisted_index = PersistedIndexState::default();
        let mut merged_postings =
            SegmentPostingsIndex::from_series_postings(bitmap(&[persisted.series_id]));
        merged_postings
            .metric_postings
            .insert("cpu".to_string(), bitmap(&[persisted.series_id]));
        merged_postings
            .label_name_postings
            .insert("host".to_string(), bitmap(&[persisted.series_id]));
        merged_postings.label_postings.insert(
            ("host".to_string(), "persisted".to_string()),
            PostingList::Single(persisted.series_id),
        );
        persisted_index.merged_postings = merged_postings;
        persisted_index.runtime_metadata_delta_series_ids = bitmap(&[runtime.series_id]);

        let hybrid = HybridPostings::new(&registry, &persisted_index);

        let both = bitmap(&[persisted.series_id, runtime.series_id]);
        let mut candidates = hybrid.all_series_postings();
        assert_eq!(candidates, both);
        candidates.remove(runtime.series_id);
        assert_eq!(hybrid.missing_label_postings_for_name("absent"), Some(both));
        assert_eq!(
            persisted_index.runtime_metadata_delta_series_ids,
            bitmap(&[runtime.series_id])
        );
        assert_eq!(
            hybrid
                .series_id_postings_for_metric("cpu")
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![persisted.series_id, runtime.series_id],
        );
        assert_eq!(
            hybrid
                .postings_for_label("host", "runtime")
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![runtime.series_id],
        );
        assert_eq!(
            hybrid
                .missing_label_postings_for_name("job")
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![persisted.series_id],
        );
    }
}
