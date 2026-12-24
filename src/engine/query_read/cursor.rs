//! Owned series snapshot. Readers never retain storage locks between iterator
//! calls. Immutable mappings keep decoded slices valid across file replacement.

use super::snapshot::SeriesReadSnapshot;
use super::*;
use crate::engine::merge::{compare, sort_points, PointMerge};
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

fn reserve_decode(
    charge: &mut ReadCharge,
    count: u16,
    lane: ValueLane,
    codec: chunk::ValueCodecId,
    payload: &[u8],
) -> Result<()> {
    if !charge.enabled() {
        return Ok(());
    }
    // Charge the peak decode buffers before decoding, including repeated
    // variable values that can expand well beyond their encoded length.
    let count = usize::from(count);
    let bytes =
        count.saturating_mul(size_of::<DataPoint>() + size_of::<i64>() + size_of::<Value>());
    let variable = if lane == ValueLane::Blob && !payload.is_empty() {
        let (_, values) = crate::engine::encoder::split_chunk_payload(payload)?;
        if codec == chunk::ValueCodecId::ConstantRle {
            values.len().saturating_mul(count)
        } else {
            values.len()
        }
    } else {
        0
    };
    charge.add(bytes.saturating_add(variable))
}

struct Sources {
    charge: ReadCharge,
    series_id: SeriesId,
    family: Option<SeriesValueFamily>,
    inputs: Vec<Input>,
    maps: HashMap<usize, Arc<PlatformMmap>>,
    range: std::ops::Range<i64>,
    tombstones: Vec<TombstoneRange>,
    #[cfg(test)]
    decode_hook: Option<Arc<IngestCommitHook>>,
}

impl Sources {
    // Called only for strictly disjoint inputs. Sorting and deduplication
    // are local to each chunk because no timestamp can span a boundary.
    fn next_disjoint_chunk(&mut self) -> Result<Option<Vec<DataPoint>>> {
        debug_assert!(!self.charge.enabled());
        let Some(input) = self.inputs.pop() else {
            return Ok(None);
        };
        let (mut points, _) = self.decode(input, self.range.start)?;
        sort_points(&mut points);
        points.dedup_by(|a, b| compare(a, b).is_eq());
        Ok(Some(points))
    }

    fn visible(&self, ts: i64) -> bool {
        self.range.contains(&ts) && !timestamp_is_tombstoned(ts, &self.tombstones)
    }

    fn decode(&mut self, input: Input, start: i64) -> Result<(Vec<DataPoint>, ReadCharge)> {
        let mut charge = self.charge.separate();
        let mut points = Vec::new();
        let end = self.range.end;
        match input {
            Input::Persisted(chunk) => {
                #[cfg(test)]
                if let Some(hook) = self.decode_hook.as_ref() {
                    hook();
                }
                let mut scratch = self.charge.separate();
                let payload =
                    core_impl::persisted_payload_for_read(&self.maps, &chunk, &mut scratch)?;
                reserve_decode(
                    &mut charge,
                    chunk.point_count,
                    chunk.lane,
                    chunk.value_codec,
                    &payload,
                )?;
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
            }
            Input::Sealed(chunk) => {
                let h = &chunk.header;
                reserve_decode(
                    &mut charge,
                    h.point_count,
                    h.lane,
                    h.value_codec,
                    &chunk.encoded_payload,
                )?;
                decode_chunk_points_in_range_into(&chunk, start, end, &mut points)?
            }
        }
        if !self.tombstones.is_empty() {
            points.retain(|p| !timestamp_is_tombstoned(p.timestamp, &self.tombstones));
        }
        if charge.enabled() {
            let retained = points.iter().fold(
                points.capacity().saturating_mul(size_of::<DataPoint>()),
                |bytes, p| bytes.saturating_add(p.value.heap_bytes()),
            );
            charge.resize(retained)?;
        }
        Ok((points, charge))
    }
}

/// Holds a reference to each matching input and decoded buffers only for
/// currently overlapping chunks. Ordered active blocks can be read in place.
pub(in super::super) struct SeriesCursor {
    sources: Sources,
    active: ActiveSeriesSnapshotCursor,
    merge: PointMerge<DataPoint>,
    sequential: Option<std::vec::IntoIter<DataPoint>>,
    #[cfg(test)]
    pub(super) reordered: bool,
}

impl SeriesCursor {
    pub(super) fn new(snapshot: SeriesReadSnapshot, start: i64, end: i64) -> Self {
        let SeriesReadSnapshot {
            charge,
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
            charge,
            series_id,
            family,
            inputs,
            maps: persisted.segment_maps,
            range,
            tombstones,
            #[cfg(test)]
            decode_hook,
        };
        let mut merge = PointMerge::new();
        let sorted = active_points
            .iter_points_in_partition_order()
            .is_sorted_by(|a, b| !compare(*a, *b).is_gt());
        let mut active = if sorted {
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
        // Inputs are in reverse time order. Budgeted reads use the
        // merge heap to retain the charge for each decoded buffer.
        let sequential = (!sources.charge.enabled()
            && active.peek().is_none()
            && merge.peek().is_none()
            && sources
                .inputs
                .windows(2)
                .all(|w| w[1].max_ts() < w[0].min_ts()))
        .then(std::vec::IntoIter::default);
        Self {
            sources,
            active,
            merge,
            sequential,
            #[cfg(test)]
            reordered: !sorted,
        }
    }

    // Keep pagination and optional accounting out of the default point loop.
    pub(in super::super) fn collect_into(
        &mut self,
        out: &mut Vec<DataPoint>,
        charge: &mut ReadCharge,
    ) -> Result<()> {
        if charge.enabled() {
            while let Some(point) = self.next_visible()? {
                charge.push(out, point)?;
            }
        } else if let Some(run) = &mut self.sequential {
            out.extend(run.by_ref());
            while let Some(mut points) = self.sources.next_disjoint_chunk()? {
                out.append(&mut points);
            }
        } else {
            while let Some(point) = self.next_visible()? {
                out.push(point);
            }
        }
        Ok(())
    }

    #[inline]
    pub(in super::super) fn next_visible(&mut self) -> Result<Option<DataPoint>> {
        let Some(run) = &mut self.sequential else {
            return self.next_merged();
        };
        while run.as_slice().is_empty() {
            let Some(points) = self.sources.next_disjoint_chunk()? else {
                return Ok(None);
            };
            *run = points.into_iter();
        }
        Ok(run.next())
    }

    fn next_merged(&mut self) -> Result<Option<DataPoint>> {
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
                    let (points, charge) = self.sources.decode(input, self.sources.range.start)?;
                    self.merge.add_charged(points, charge);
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
        let mut best = self.sequential.take().and_then(Iterator::last);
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
            let (points, _charge) = self.sources.decode(input, start)?;
            if let Some(new) = points.into_iter().max_by(compare) {
                if best.as_ref().is_none_or(|old| compare(&new, old).is_gt()) {
                    best = Some(new);
                }
            }
        }
        Ok(best)
    }
}
