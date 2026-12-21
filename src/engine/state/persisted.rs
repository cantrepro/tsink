use std::sync::OnceLock;

use roaring::RoaringTreemap;

use super::super::inventory::SegmentLaneFamily;
use super::super::*;
use crate::engine::encoder::TimestampSearchIndex;
use crate::engine::segment::SegmentManifest;

const PERSISTED_SEGMENT_TIME_BUCKET_TARGET_COUNT: u64 = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine::storage_engine) struct PersistedChunkRef {
    pub(in crate::engine::storage_engine) level: u8,
    pub(in crate::engine::storage_engine) min_ts: i64,
    pub(in crate::engine::storage_engine) max_ts: i64,
    pub(in crate::engine::storage_engine) point_count: u16,
    pub(in crate::engine::storage_engine) sequence: u64,
    pub(in crate::engine::storage_engine) chunk_offset: u64,
    pub(in crate::engine::storage_engine) chunk_len: u32,
    pub(in crate::engine::storage_engine) lane: ValueLane,
    pub(in crate::engine::storage_engine) ts_codec: chunk::TimestampCodecId,
    pub(in crate::engine::storage_engine) value_codec: chunk::ValueCodecId,
    pub(in crate::engine::storage_engine) segment_slot: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine::storage_engine) struct PersistedSeriesTimeRangeSummary {
    pub(in crate::engine::storage_engine) min_ts: i64,
    pub(in crate::engine::storage_engine) max_ts: i64,
}

#[derive(Debug, Clone)]
pub(in crate::engine::storage_engine) struct PersistedSegmentTimeBucketIndex {
    pub(in crate::engine::storage_engine) min_ts: i64,
    pub(in crate::engine::storage_engine) max_ts: i64,
    bucket_width: u64,
    pub(in crate::engine::storage_engine) buckets: Vec<RoaringTreemap>,
}

impl PersistedSegmentTimeBucketIndex {
    pub(in crate::engine::storage_engine) fn new(min_ts: i64, max_ts: i64) -> Self {
        // The inclusive span can contain 2^64 units. Work with the
        // distance between endpoints so both halves of the signed domain
        // receive buckets without adding one to u64::MAX.
        let distance = min_ts.abs_diff(max_ts);
        let bucket_width = distance / PERSISTED_SEGMENT_TIME_BUCKET_TARGET_COUNT + 1;
        // Bounded above by the target count, including on 32-bit hosts.
        let bucket_count = (distance / bucket_width) as usize + 1;

        Self {
            min_ts,
            max_ts,
            bucket_width,
            buckets: vec![RoaringTreemap::new(); bucket_count],
        }
    }

    fn bucket_idx_for_timestamp(&self, timestamp: i64) -> usize {
        let clamped = timestamp.clamp(self.min_ts, self.max_ts);
        (clamped.abs_diff(self.min_ts) / self.bucket_width) as usize
    }

    pub(in crate::engine::storage_engine) fn insert_series_range(
        &mut self,
        series_id: SeriesId,
        min_ts: i64,
        max_ts: i64,
    ) {
        if min_ts > max_ts || max_ts < self.min_ts || min_ts > self.max_ts {
            return;
        }

        let start_idx = self.bucket_idx_for_timestamp(min_ts);
        let end_idx = self.bucket_idx_for_timestamp(max_ts);
        for bucket in &mut self.buckets[start_idx..=end_idx] {
            bucket.insert(series_id);
        }
    }

    pub(in crate::engine::storage_engine) fn series_ids_in_time_range(
        &self,
        start: i64,
        end: i64,
    ) -> RoaringTreemap {
        if start >= end || end <= self.min_ts || start > self.max_ts {
            return RoaringTreemap::new();
        }

        let start_idx = self.bucket_idx_for_timestamp(start.max(self.min_ts));
        let end_idx = self.bucket_idx_for_timestamp(end.saturating_sub(1).min(self.max_ts));
        let mut merged = self.buckets[start_idx].clone();
        for bucket in self.buckets[start_idx..=end_idx].iter().skip(1) {
            merged |= bucket;
        }
        merged
    }
}

#[derive(Debug, Clone)]
pub(in crate::engine::storage_engine) struct PersistedSegmentState {
    pub(in crate::engine::storage_engine) segment_slot: usize,
    pub(in crate::engine::storage_engine) lane: SegmentLaneFamily,
    pub(in crate::engine::storage_engine) manifest: SegmentManifest,
    pub(in crate::engine::storage_engine) time_bucket_postings:
        Option<PersistedSegmentTimeBucketIndex>,
    pub(in crate::engine::storage_engine) series_time_summaries:
        HashMap<SeriesId, PersistedSeriesTimeRangeSummary>,
    pub(in crate::engine::storage_engine) chunk_refs_by_series:
        HashMap<SeriesId, Vec<PersistedChunkRef>>,
}

#[derive(Default)]
pub(in crate::engine::storage_engine) struct PersistedIndexState {
    pub(in crate::engine::storage_engine) chunk_refs: HashMap<SeriesId, Vec<PersistedChunkRef>>,
    pub(in crate::engine::storage_engine) chunk_timestamp_indexes:
        HashMap<u64, OnceLock<TimestampSearchIndex>>,
    pub(in crate::engine::storage_engine) segment_maps: HashMap<usize, Arc<PlatformMmap>>,
    pub(in crate::engine::storage_engine) segments_by_root:
        BTreeMap<PathBuf, PersistedSegmentState>,
    pub(in crate::engine::storage_engine) merged_postings:
        crate::engine::segment::SegmentPostingsIndex,
    pub(in crate::engine::storage_engine) runtime_metadata_delta_series_ids: RoaringTreemap,
    pub(in crate::engine::storage_engine) next_segment_slot: usize,
    pub(in crate::engine::storage_engine) next_chunk_sequence: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn time_buckets_cover_the_signed_domain_without_clamping_the_upper_half() {
        let mut index = PersistedSegmentTimeBucketIndex::new(i64::MIN, i64::MAX);
        assert_eq!(index.buckets.len(), 32);
        for (id, ts) in [(1, i64::MIN), (2, -1), (3, 0), (4, i64::MAX - 1)] {
            index.insert_series_range(id, ts, ts);
        }
        for (ts, expected) in [(i64::MIN, 1), (-1, 2), (0, 3), (i64::MAX - 1, 4)] {
            assert_eq!(
                index
                    .series_ids_in_time_range(ts, ts + 1)
                    .iter()
                    .collect::<Vec<_>>(),
                vec![expected]
            );
        }
        assert!(index.series_ids_in_time_range(0, 0).is_empty());
        assert!(index
            .series_ids_in_time_range(i64::MAX, i64::MIN)
            .is_empty());
        assert_eq!(index.series_ids_in_time_range(i64::MIN, i64::MAX).len(), 4);
    }
}
