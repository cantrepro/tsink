use crate::engine::series::PostingList;
use roaring::RoaringTreemap;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default)]
pub(crate) struct SegmentPostingsIndex {
    pub(crate) series_postings: RoaringTreemap,
    pub(crate) metric_postings: BTreeMap<String, RoaringTreemap>,
    pub(crate) label_name_postings: BTreeMap<String, RoaringTreemap>,
    pub(in crate::engine) label_postings: BTreeMap<(String, String), PostingList>,
}

impl SegmentPostingsIndex {
    pub(crate) fn from_series_postings(series_postings: RoaringTreemap) -> Self {
        Self {
            series_postings,
            ..Default::default()
        }
    }

    fn bitmap_memory_usage_bytes(bitmap: &RoaringTreemap) -> usize {
        std::mem::size_of::<RoaringTreemap>().saturating_add(bitmap.serialized_size())
    }

    pub(crate) fn memory_usage_bytes(&self) -> usize {
        let mut bytes = std::mem::size_of::<Self>()
            .saturating_add(Self::bitmap_memory_usage_bytes(&self.series_postings));
        for (metric, series_ids) in &self.metric_postings {
            bytes = bytes
                .saturating_add(std::mem::size_of::<(String, RoaringTreemap)>())
                .saturating_add(metric.capacity())
                .saturating_add(Self::bitmap_memory_usage_bytes(series_ids));
        }
        for (label_name, series_ids) in &self.label_name_postings {
            bytes = bytes
                .saturating_add(std::mem::size_of::<(String, RoaringTreemap)>())
                .saturating_add(label_name.capacity())
                .saturating_add(Self::bitmap_memory_usage_bytes(series_ids));
        }
        for ((label_name, label_value), series_ids) in &self.label_postings {
            bytes = bytes
                .saturating_add(std::mem::size_of::<(String, String)>())
                .saturating_add(label_name.capacity())
                .saturating_add(label_value.capacity())
                .saturating_add(series_ids.estimated_bytes());
        }
        bytes
    }

    pub(crate) fn series_id_postings_for_metric(&self, metric: &str) -> Option<&RoaringTreemap> {
        self.metric_postings.get(metric)
    }

    pub(crate) fn missing_label_postings_for_name(&self, label_name: &str) -> RoaringTreemap {
        let mut missing = self.series_postings.clone();
        if let Some(present) = self.label_name_postings.get(label_name) {
            missing -= present;
        }
        missing
    }

    pub(crate) fn series_id_postings_for_label_name(
        &self,
        label_name: &str,
    ) -> Option<&RoaringTreemap> {
        self.label_name_postings.get(label_name)
    }

    pub(crate) fn postings_for_label(
        &self,
        label_name: &str,
        label_value: &str,
    ) -> Option<RoaringTreemap> {
        self.label_postings
            .get(&(label_name.to_string(), label_value.to_string()))
            .map(|list| list.bitmap().into_owned())
    }

    pub(crate) fn for_each_metric_postings(&self, mut visitor: impl FnMut(&str, &RoaringTreemap)) {
        for (metric, series_ids) in &self.metric_postings {
            visitor(metric, series_ids);
        }
    }

    pub(in crate::engine) fn for_each_postings_for_label_name(
        &self,
        label_name: &str,
        mut visitor: impl FnMut(&str, &PostingList),
    ) {
        let start = (label_name.to_string(), String::new());
        for ((candidate_name, label_value), series_ids) in self.label_postings.range(start..) {
            if candidate_name != label_name {
                break;
            }
            visitor(label_value, series_ids);
        }
    }
}
