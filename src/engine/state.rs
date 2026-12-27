#[path = "state/active.rs"]
mod active;
#[path = "state/persisted.rs"]
mod persisted;
#[path = "state/sealed.rs"]
mod sealed;
#[path = "state/snapshot.rs"]
mod snapshot;

pub(super) use active::{partition_to_evict, ActivePartitionHead, ActiveSeriesState};
pub(super) use persisted::{
    PersistedChunkRef, PersistedIndexState, PersistedSegmentState, PersistedSegmentTimeBucketIndex,
};
pub(super) use sealed::SealedChunkKey;
#[cfg(test)]
pub(in crate::engine) use snapshot::{
    active_series_snapshot_flatten_count, active_series_snapshot_point_count,
    reset_active_series_snapshot_flatten_count, reset_active_series_snapshot_point_count,
};
pub(super) use snapshot::{ActiveSeriesSnapshot, ActiveSeriesSnapshotCursor};

pub(super) const SERIES_VISIBILITY_SUMMARY_MAX_RANGES: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SeriesVisibilityRangeSummary {
    pub(super) min_ts: i64,
    pub(super) max_ts: i64,
    pub(super) exact: bool,
}

#[derive(Debug, Clone, Default)]
pub(super) struct SeriesVisibilitySummary {
    pub(super) latest_visible_timestamp: Option<i64>,
    pub(super) latest_bounded_visible_timestamp: Option<i64>,
    pub(super) exhaustive_floor_inclusive: Option<i64>,
    pub(super) truncated_before_floor: bool,
    pub(super) ranges: Vec<SeriesVisibilityRangeSummary>,
}

impl SeriesVisibilitySummary {
    pub(super) fn range_bytes(&self) -> usize {
        self.ranges
            .capacity()
            .saturating_mul(size_of::<SeriesVisibilityRangeSummary>())
    }

    // Vec::extend may double the buffer before normalization. Charge at
    // most the space that can remain in the cache after publication.
    pub(super) fn range_growth_bytes(summary: Option<&Self>, incoming: usize) -> usize {
        let (len, cap) = summary.map_or((0, 0), |s| (s.ranges.len(), s.ranges.capacity()));
        let required = len.saturating_add(incoming);
        if required <= cap {
            return 0;
        }
        let retained = required
            .max(cap.saturating_mul(2))
            .clamp(4, SERIES_VISIBILITY_SUMMARY_MAX_RANGES);
        retained.saturating_sub(cap) * std::mem::size_of::<SeriesVisibilityRangeSummary>()
    }

    // Normalize both incremental and rebuilt summaries the same way.
    // Limit the allocation as well as the number of ranges. A single large
    // batch may collapse from a million timestamps to just one interval.
    pub(super) fn normalize_ranges(ranges: &mut Vec<SeriesVisibilityRangeSummary>) -> bool {
        ranges.sort_unstable_by_key(|range| (range.min_ts, range.max_ts, !range.exact));
        ranges.dedup_by(|next, previous| {
            if next.min_ts > previous.max_ts.saturating_add(1) {
                return false;
            }
            previous.max_ts = previous.max_ts.max(next.max_ts);
            previous.exact &= next.exact;
            true
        });
        let truncated = ranges.len() > SERIES_VISIBILITY_SUMMARY_MAX_RANGES;
        if truncated {
            ranges.drain(..ranges.len() - SERIES_VISIBILITY_SUMMARY_MAX_RANGES);
        }
        if ranges.capacity() > SERIES_VISIBILITY_SUMMARY_MAX_RANGES {
            ranges.shrink_to_fit();
        }
        truncated
    }
}

pub(super) const NUMERIC_LANE_ROOT: &str = "lane_numeric";
pub(super) const BLOB_LANE_ROOT: &str = "lane_blob";
pub(super) const WAL_DIR_NAME: &str = "wal";
pub(super) const SERIES_INDEX_FILE_NAME: &str = "series_index.bin";
