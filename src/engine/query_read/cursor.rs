//! Owned series snapshot. Readers never retain storage locks between iterator
//! calls. Immutable mappings keep decoded slices valid across file replacement.

use super::snapshot::SeriesReadSnapshot;
use super::*;
use crate::engine::merge::{compare, PointMerge};
use crate::engine::tombstone::{timestamp_is_tombstoned, TombstoneRange};

enum Input {
    Persisted(PersistedChunkRef),
    Sealed(Arc<Chunk>),
}

impl Input {
    fn min_ts(&self) -> i64 {
        match self {
            Self::Persisted(chunk) => chunk.min_ts,
            Self::Sealed(chunk) => chunk.header.min_ts,
        }
    }

    fn max_ts(&self) -> i64 {
        match self {
            Self::Persisted(chunk) => chunk.max_ts,
            Self::Sealed(chunk) => chunk.header.max_ts,
        }
    }
}

struct Sources {
    series_id: SeriesId,
    family: Option<SeriesValueFamily>,
    inputs: Vec<Input>,
    maps: HashMap<usize, Arc<PlatformMmap>>,
    range: std::ops::Range<i64>,
    tombstones: Vec<TombstoneRange>,
    reads: PersistedReads,
    #[cfg(test)]
    decode_hook: Option<Arc<IngestCommitHook>>,
}

impl Sources {
    fn visible(&self, ts: i64) -> bool {
        self.range.contains(&ts) && !timestamp_is_tombstoned(ts, &self.tombstones)
    }

    fn decode(&mut self, input: Input, start: i64) -> Result<Vec<DataPoint>> {
        let mut points = Vec::new();
        let end = self.range.end;
        match input {
            Input::Persisted(chunk) => {
                #[cfg(test)]
                if let Some(hook) = self.decode_hook.as_ref() {
                    hook();
                }
                let payload = persisted_chunk_payload(&self.maps, &chunk)?;
                decode_encoded_chunk_payload_in_range_into(
                    &chunk::ChunkHeader {
                        series_id: self.series_id,
                        value_family: self.family,
                        min_ts: chunk.min_ts,
                        max_ts: chunk.max_ts,
                        lane: chunk.lane,
                        ts_codec: chunk.ts_codec,
                        value_codec: chunk.value_codec,
                        point_count: chunk.point_count,
                    },
                    payload.as_ref(),
                    start,
                    end,
                    &mut points,
                )?;
                self.reads.record_chunk();
            }
            Input::Sealed(chunk) => {
                decode_chunk_points_in_range_into(&chunk, start, end, &mut points)?
            }
        }
        if !self.tombstones.is_empty() {
            points.retain(|p| !timestamp_is_tombstoned(p.timestamp, &self.tombstones));
        }
        Ok(points)
    }
}

/// Holds a reference to each matching input and decoded buffers only for
/// currently overlapping chunks. Ordered active blocks can be read in place.
pub(in super::super) struct SeriesCursor {
    sources: Sources,
    active: ActiveSeriesSnapshotCursor,
    merge: PointMerge<DataPoint>,
    #[cfg(test)]
    pub(super) reordered: bool,
}

impl SeriesCursor {
    pub(super) fn new(snapshot: SeriesReadSnapshot, start: i64, end: i64) -> Self {
        let SeriesReadSnapshot {
            series_id,
            family,
            persisted,
            sealed_chunks,
            active_points,
            tombstones,
            cutoff,
            #[cfg(test)]
            decode_hook,
        } = snapshot;
        let mut inputs: Vec<_> = persisted
            .chunks
            .into_iter()
            .map(Input::Persisted)
            .chain(sealed_chunks.into_iter().map(Input::Sealed))
            .collect();
        let range = cutoff.map_or(start, |ts| ts.max(start))..end;
        inputs.retain(|input| input.max_ts() >= range.start);
        // A reverse sorted vector lets us free sealed references as we go.
        inputs.sort_unstable_by_key(|input| std::cmp::Reverse(input.min_ts()));
        let sources = Sources {
            series_id,
            family,
            inputs,
            maps: persisted.segment_maps,
            range,
            tombstones,
            reads: PersistedReads::default(),
            #[cfg(test)]
            decode_hook,
        };
        let mut merge = PointMerge::new();
        let sorted = active_points
            .iter_points_in_partition_order()
            .is_sorted_by(|a, b| !compare(*a, *b).is_gt());
        let active = if sorted {
            active_points.into_cursor()
        } else {
            // Only out-of-order active heads require materialization.
            merge.add(
                active_points
                    .into_points_in_partition_order()
                    .into_iter()
                    .filter(|p| sources.visible(p.ts))
                    .map(|p| DataPoint::new(p.ts, p.value))
                    .collect(),
            );
            ActiveSeriesSnapshot::default().into_cursor()
        };
        Self {
            sources,
            active,
            merge,
            #[cfg(test)]
            reordered: !sorted,
        }
    }

    pub(in super::super) fn reads(&self) -> PersistedReads {
        self.sources.reads
    }

    pub(in super::super) fn next_visible(&mut self) -> Result<Option<DataPoint>> {
        loop {
            // Include ties so identical points are collapsed even across
            // a boundary between two chunks or compaction generations.
            let active = self.active.peek();
            let decoded = self.merge.peek();
            let next_ts = active
                .map_or(i64::MAX, |p| p.ts)
                .min(decoded.map_or(i64::MAX, |p| p.timestamp));
            if self
                .sources
                .inputs
                .last()
                .is_some_and(|chunk| chunk.min_ts() <= next_ts)
            {
                if let Some(input) = self.sources.inputs.pop() {
                    self.merge
                        .add(self.sources.decode(input, self.sources.range.start)?);
                    continue;
                }
            }
            let Some(head) = active else {
                return Ok(self.merge.pop());
            };
            if decoded.is_some_and(|p| compare(p, head).is_lt()) {
                return Ok(self.merge.pop());
            }
            if !self.sources.visible(head.ts) || decoded.is_some_and(|p| compare(p, head).is_eq()) {
                self.active.advance();
                continue;
            }
            let point = DataPoint::new(head.ts, head.value.clone());
            self.active.advance();
            while self
                .active
                .peek()
                .is_some_and(|p| compare(&point, p).is_eq())
            {
                self.active.advance();
            }
            return Ok(Some(point));
        }
    }

    /// Search newest upper bounds first. Once the next bound is strictly
    /// earlier, no older chunk can change the answer, even with tombstones.
    pub(in super::super) fn latest(&mut self) -> Result<Option<DataPoint>> {
        self.sources.inputs.sort_unstable_by_key(Input::max_ts);
        let mut best = None;
        while let Some(point) = self.active.peek() {
            if self.sources.visible(point.ts)
                && best.as_ref().is_none_or(|old| compare(point, old).is_gt())
            {
                best = Some(DataPoint::new(point.ts, point.value.clone()));
            }
            self.active.advance();
        }
        while let Some(point) = self.merge.pop() {
            if best.as_ref().is_none_or(|old| compare(&point, old).is_gt()) {
                best = Some(point);
            }
        }
        while let Some(input) = self.sources.inputs.pop() {
            if best.as_ref().is_some_and(|p| p.timestamp > input.max_ts()) {
                break;
            }
            // A visible upper bound is an actual point in this chunk. Decode
            // all ties at that timestamp. A tombstone or range end can hide
            // the upper bound, in which case earlier values still matter.
            let start = if self.sources.visible(input.max_ts()) {
                input.max_ts()
            } else {
                self.sources.range.start
            };
            if let Some(new) = self
                .sources
                .decode(input, start)?
                .into_iter()
                .max_by(compare)
            {
                if best.as_ref().is_none_or(|old| compare(&new, old).is_gt()) {
                    best = Some(new);
                }
            }
        }
        Ok(best)
    }
}
