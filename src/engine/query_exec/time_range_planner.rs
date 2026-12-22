use roaring::RoaringTreemap;

use super::state::{PersistedChunkRef, PersistedSegmentState};

fn persisted_segment_overlaps_time_range(
    segment: &PersistedSegmentState,
    start: i64,
    end: i64,
) -> bool {
    let (Some(min_ts), Some(max_ts)) = (segment.manifest.min_ts, segment.manifest.max_ts) else {
        return false;
    };
    max_ts >= start && min_ts < end
}

fn persisted_segment_candidate_series_ids_for_time_range(
    segment: &PersistedSegmentState,
    start: i64,
    end: i64,
) -> RoaringTreemap {
    segment
        .time_bucket_postings
        .as_ref()
        .map(|time_bucket_postings| time_bucket_postings.series_ids_in_time_range(start, end))
        .unwrap_or_else(|| {
            let mut series_ids = RoaringTreemap::new();
            for series_id in segment.chunk_refs_by_series.keys().copied() {
                series_ids.insert(series_id);
            }
            series_ids
        })
}

// Per-segment and merged references are sorted by minimum timestamp.
// Earlier chunks can still contain a match when newer chunks have gaps.
pub(super) fn overlapping_chunks(
    chunks: &[PersistedChunkRef],
    start: i64,
    end: i64,
) -> impl Iterator<Item = &PersistedChunkRef> {
    let hi = chunks.partition_point(|chunk| chunk.min_ts < end);
    chunks[..hi]
        .iter()
        .rev()
        .filter(move |chunk| chunk.max_ts >= start)
}

pub(super) fn prune_persisted_exact_scan_candidates<'a>(
    segments: impl IntoIterator<Item = &'a PersistedSegmentState>,
    series_ids: &RoaringTreemap,
    start: i64,
    end: i64,
) -> RoaringTreemap {
    if series_ids.is_empty() {
        return RoaringTreemap::new();
    }

    let mut result = RoaringTreemap::new();
    for segment in segments {
        if !persisted_segment_overlaps_time_range(segment, start, end) {
            continue;
        }

        let mut overlapping_candidates =
            persisted_segment_candidate_series_ids_for_time_range(segment, start, end);
        overlapping_candidates &= series_ids;
        overlapping_candidates -= &result;
        for series_id in overlapping_candidates {
            if segment
                .chunk_refs_by_series
                .get(&series_id)
                .is_some_and(|refs| overlapping_chunks(refs, start, end).next().is_some())
            {
                result.insert(series_id);
            }
        }
        if result.len() == series_ids.len() {
            break;
        }
    }

    result
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use roaring::RoaringTreemap;

    use super::super::super::inventory::SegmentLaneFamily;
    use super::super::state::PersistedSegmentTimeBucketIndex;
    use super::super::SeriesId;
    use super::*;
    use crate::engine::chunk::{TimestampCodecId, ValueCodecId, ValueLane};
    use crate::engine::segment::{SegmentManifest, WalHighWatermark};

    fn bitmap(series_ids: &[SeriesId]) -> RoaringTreemap {
        series_ids.iter().copied().collect()
    }

    fn chunk_ref(segment_slot: usize, min_ts: i64, max_ts: i64) -> PersistedChunkRef {
        PersistedChunkRef {
            level: 0,
            min_ts,
            max_ts,
            point_count: 1,
            sequence: 0,
            chunk_offset: 0,
            chunk_len: 0,
            lane: ValueLane::Numeric,
            ts_codec: TimestampCodecId::DeltaVarint,
            value_codec: ValueCodecId::GorillaXorF64,
            segment_slot,
        }
    }

    fn segment(
        slot: usize,
        min_ts: i64,
        max_ts: i64,
        chunk_refs_by_series: HashMap<SeriesId, Vec<PersistedChunkRef>>,
        time_bucket_members: Option<&[(SeriesId, i64, i64)]>,
    ) -> PersistedSegmentState {
        let time_bucket_postings = time_bucket_members.map(|members| {
            let mut index = PersistedSegmentTimeBucketIndex::new(min_ts, max_ts);
            for (series_id, series_min_ts, series_max_ts) in members {
                index.insert_series_range(*series_id, *series_min_ts, *series_max_ts);
            }
            index
        });

        PersistedSegmentState {
            segment_slot: slot,
            lane: SegmentLaneFamily::Numeric,
            manifest: SegmentManifest {
                content_hash: 0,
                segment_id: slot as u64,
                level: 0,
                chunk_count: chunk_refs_by_series.values().map(Vec::len).sum(),
                point_count: 0,
                series_count: chunk_refs_by_series.len(),
                min_ts: Some(min_ts),
                max_ts: Some(max_ts),
                wal_highwater: WalHighWatermark::default(),
            },
            time_bucket_postings,
            chunk_refs_by_series,
        }
    }

    #[test]
    fn prune_result_stays_bounded_to_candidate_series_ids() {
        let series_id = 7;
        let spill_series_id = 9;
        let segment = segment(
            1,
            0,
            100,
            HashMap::from([
                (series_id, vec![chunk_ref(1, 40, 50)]),
                (spill_series_id, vec![chunk_ref(1, 40, 50)]),
            ]),
            Some(&[(series_id, 40, 50), (spill_series_id, 40, 50)]),
        );
        let candidates = bitmap(&[series_id]);

        let result = prune_persisted_exact_scan_candidates([&segment], &candidates, 45, 46);

        assert_eq!(result, candidates);
    }

    #[test]
    fn exact_scans_include_later_chunks_of_an_already_seen_series() {
        // The first chunk can straddle the requested interval with a gap.
        // A later segment can hold the only matching point for that same series.
        let wide = segment(
            1,
            0,
            100,
            HashMap::from([(7, vec![chunk_ref(1, 0, 100)])]),
            None,
        );
        let hit = segment(
            2,
            45,
            45,
            HashMap::from([(7, vec![chunk_ref(2, 45, 45)])]),
            None,
        );
        for order in [[&wide, &hit], [&hit, &wide]] {
            let result = prune_persisted_exact_scan_candidates(order, &bitmap(&[7]), 45, 46);
            assert_eq!(result, bitmap(&[7]));
        }
        let merged = [
            chunk_ref(3, 10, 44),
            chunk_ref(1, 40, 100),
            chunk_ref(2, 45, 45),
            chunk_ref(4, 46, 80),
        ];
        assert_eq!(
            overlapping_chunks(&merged, 45, 46).collect::<Vec<_>>(),
            [&merged[2], &merged[1]],
        );
    }
}
