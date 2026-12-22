use super::*;

pub(super) fn choose_best_timestamp_codec<P: EncodablePoint>(
    points: &[P],
) -> Result<(TimestampCodecId, Vec<u8>)> {
    let mut candidates = Vec::with_capacity(3);

    if let Some(payload) = encode_timestamps_fixed_step_rle(points) {
        // A varint stream needs at least one byte per following point.
        if points.len() >= 9 {
            return Ok((TimestampCodecId::FixedStepRle, payload));
        }
        candidates.push((TimestampCodecId::FixedStepRle, payload));
    }
    // Delta-of-delta can overflow even when all first differences fit.
    if let Ok(payload) = encode_timestamps_delta_of_delta(points) {
        candidates.push((TimestampCodecId::DeltaOfDeltaVarint, payload));
    }
    match encode_timestamps_delta_varint(points) {
        Ok(payload) => candidates.push((TimestampCodecId::DeltaVarint, payload)),
        Err(_) => {
            // Two valid timestamps can differ by more than i64::MAX,
            // especially in an unordered WAL batch.
            let mut payload = Vec::with_capacity(points.len() * 8);
            for point in points {
                payload.extend_from_slice(&point.ts().to_le_bytes());
            }
            return Ok((TimestampCodecId::RawI64, payload));
        }
    }
    choose_smallest(candidates)
}

fn encode_timestamps_fixed_step_rle<P: EncodablePoint>(points: &[P]) -> Option<Vec<u8>> {
    let first = points.first()?.ts();
    let step = points.get(1)?.ts().checked_sub(first)?;
    if points
        .windows(2)
        .skip(1)
        .any(|pair| pair[1].ts().checked_sub(pair[0].ts()) != Some(step))
    {
        return None;
    }
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(&first.to_le_bytes());
    out.extend_from_slice(&step.to_le_bytes());
    Some(out)
}

fn encode_timestamps_delta_of_delta<P: EncodablePoint>(points: &[P]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.extend_from_slice(&points[0].ts().to_le_bytes());

    if points.len() == 1 {
        return Ok(out);
    }

    let mut prev_delta = points[1].ts().checked_sub(points[0].ts()).ok_or_else(|| {
        TsinkError::Codec(
            "timestamp delta overflow while encoding delta-of-delta timestamps".to_string(),
        )
    })?;
    out.extend_from_slice(&prev_delta.to_le_bytes());

    for window in points.windows(2).skip(1) {
        let delta = window[1].ts().checked_sub(window[0].ts()).ok_or_else(|| {
            TsinkError::Codec(
                "timestamp delta overflow while encoding delta-of-delta timestamps".to_string(),
            )
        })?;
        let dod = delta.checked_sub(prev_delta).ok_or_else(|| {
            TsinkError::Codec(
                "timestamp delta-of-delta overflow while encoding timestamps".to_string(),
            )
        })?;
        encode_svarint(dod, &mut out);
        prev_delta = delta;
    }

    Ok(out)
}

pub(super) fn encode_timestamps_delta_varint<P: EncodablePoint>(points: &[P]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.extend_from_slice(&points[0].ts().to_le_bytes());

    for window in points.windows(2) {
        let delta = window[1].ts().checked_sub(window[0].ts()).ok_or_else(|| {
            TsinkError::Codec(
                "timestamp delta overflow while encoding delta-varint timestamps".to_string(),
            )
        })?;
        encode_svarint(delta, &mut out);
    }

    Ok(out)
}

const BLOCK_POINTS: usize = 64;

fn validate_count(count: usize) -> Result<()> {
    if !(1..=usize::from(u16::MAX)).contains(&count) {
        return Err(TsinkError::DataCorruption(format!(
            "invalid chunk point count {count}"
        )));
    }
    Ok(())
}

fn fixed_fields(bytes: &[u8], count: usize) -> Result<(i64, i64)> {
    if bytes.len() != 16 {
        return Err(TsinkError::DataCorruption(
            "fixed-step payload must be exactly 16 bytes".into(),
        ));
    }
    let mut pos = 0;
    let first = read_i64(bytes, &mut pos)?;
    let step = read_i64(bytes, &mut pos)?;
    fixed_timestamp(first, step, count - 1)?;
    Ok((first, step))
}

fn fixed_timestamp(first: i64, step: i64, index: usize) -> Result<i64> {
    // A valid series may straddle zero and span more than i64::MAX ticks.
    i64::try_from(i128::from(first) + i128::from(step) * index as i128)
        .map_err(|_| TsinkError::DataCorruption("fixed-step timestamp overflow".into()))
}

// A position immediately after a sample. The same state advances a full
// decode, constructs the sparse search index and resumes at any block.
#[derive(Debug, Clone, Copy)]
struct Position {
    ts: i64,
    delta: i64,
    offset: usize,
}

impl Position {
    fn first(bytes: &[u8]) -> Result<Self> {
        let mut offset = 0;
        let ts = read_i64(bytes, &mut offset)?;
        Ok(Self {
            ts,
            delta: 0,
            offset,
        })
    }
    fn advance(&mut self, bytes: &[u8], codec: TimestampCodecId, idx: usize) -> Result<()> {
        let overflow = || TsinkError::DataCorruption("timestamp delta overflow".into());
        self.delta = match codec {
            TimestampCodecId::RawI64 => {
                self.ts = read_i64(bytes, &mut self.offset)?;
                return Ok(());
            }
            TimestampCodecId::DeltaVarint => decode_svarint(bytes, &mut self.offset)?,
            TimestampCodecId::DeltaOfDeltaVarint if idx == 1 => read_i64(bytes, &mut self.offset)?,
            TimestampCodecId::DeltaOfDeltaVarint => self
                .delta
                .checked_add(decode_svarint(bytes, &mut self.offset)?)
                .ok_or_else(overflow)?,
            TimestampCodecId::FixedStepRle => {
                return Err(TsinkError::DataCorruption(
                    "fixed step in variable timestamp stream".into(),
                ))
            }
        };
        self.ts = self.ts.checked_add(self.delta).ok_or_else(overflow)?;
        Ok(())
    }
    fn finish(self, bytes: &[u8]) -> Result<()> {
        if self.offset != bytes.len() {
            return Err(TsinkError::DataCorruption(
                "timestamp payload has trailing bytes".into(),
            ));
        }
        Ok(())
    }
}

pub(super) fn decode_timestamps(
    codec: TimestampCodecId,
    bytes: &[u8],
    count: usize,
) -> Result<Vec<i64>> {
    validate_count(count)?;
    if codec == TimestampCodecId::FixedStepRle {
        let (first, step) = fixed_fields(bytes, count)?;
        return (0..count)
            .map(|idx| fixed_timestamp(first, step, idx))
            .collect();
    }
    let mut at = Position::first(bytes)?;
    let mut out = Vec::with_capacity(count);
    out.push(at.ts);
    for idx in 1..count {
        at.advance(bytes, codec, idx)?;
        out.push(at.ts);
    }
    at.finish(bytes)?;
    Ok(out)
}

#[derive(Debug, Clone)]
pub(crate) struct TimestampSearchIndex {
    codec: TimestampCodecId,
    anchors: Vec<Position>,
}

pub(super) fn build_timestamp_search_index(
    codec: TimestampCodecId,
    count: usize,
    bytes: &[u8],
) -> Result<TimestampSearchIndex> {
    validate_count(count)?;
    let mut anchors = Vec::new();
    if codec == TimestampCodecId::FixedStepRle {
        let (ts, delta) = fixed_fields(bytes, count)?;
        if count > 1 && delta < 0 {
            return Err(TsinkError::DataCorruption(
                "negative step in sorted chunk".into(),
            ));
        }
        anchors = vec![Position {
            ts,
            delta,
            offset: 16,
        }];
    } else {
        let mut at = Position::first(bytes)?;
        anchors.reserve(count.div_ceil(BLOCK_POINTS));
        anchors.push(at);
        for idx in 1..count {
            let prev = at.ts;
            at.advance(bytes, codec, idx)?;
            if at.ts < prev {
                return Err(TsinkError::DataCorruption(
                    "non-monotonic timestamps in sorted chunk".into(),
                ));
            }
            if idx.is_multiple_of(BLOCK_POINTS) {
                anchors.push(at);
            }
        }
        at.finish(bytes)?;
    }
    Ok(TimestampSearchIndex { codec, anchors })
}

impl TimestampSearchIndex {
    pub(crate) fn memory_usage_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.anchors.capacity() * std::mem::size_of::<Position>()
    }
    pub(crate) fn candidate_block_for_ceiling(&self, count: usize, ceiling: i64) -> Option<usize> {
        if self.codec == TimestampCodecId::FixedStepRle {
            let first = self.anchors.first()?;
            if first.ts > ceiling {
                return None;
            }
            let mut last = count.checked_sub(1)?;
            if first.delta > 0 {
                let steps = (i128::from(ceiling) - i128::from(first.ts)) / i128::from(first.delta);
                last = last.min(usize::try_from(steps).unwrap_or(usize::MAX));
            }
            return Some(last / BLOCK_POINTS);
        }
        self.anchors
            .partition_point(|p| p.ts <= ceiling)
            .checked_sub(1)
    }

    // The next timestamp is in the block containing the ceiling or at
    // the start of the following block, including across duplicate runs.
    pub(crate) fn first_after(
        &self,
        count: usize,
        bytes: &[u8],
        ceiling: i64,
    ) -> Result<Option<i64>> {
        let block = self
            .candidate_block_for_ceiling(count, ceiling)
            .unwrap_or(0);
        let values = self.decode_block(count, bytes, block)?;
        if let Some(&next) = values.get(values.partition_point(|ts| *ts <= ceiling)) {
            return Ok(Some(next));
        }
        if (block + 1) * BLOCK_POINTS < count {
            return Ok(self.decode_block(count, bytes, block + 1)?.first().copied());
        }
        Ok(None)
    }

    pub(crate) fn decode_block(
        &self,
        count: usize,
        bytes: &[u8],
        block: usize,
    ) -> Result<Vec<i64>> {
        validate_count(count)?;
        let start = block.saturating_mul(BLOCK_POINTS);
        if start >= count {
            return Err(TsinkError::DataCorruption(format!(
                "timestamp block {block} exceeds point count {count}"
            )));
        }
        let end = count.min(start + BLOCK_POINTS);
        if self.codec == TimestampCodecId::FixedStepRle {
            let first = self.anchors[0];
            return (start..end)
                .map(|idx| fixed_timestamp(first.ts, first.delta, idx))
                .collect();
        }
        let mut at = *self.anchors.get(block).ok_or_else(|| {
            TsinkError::DataCorruption(format!("missing timestamp block {block}"))
        })?;
        let mut out = Vec::with_capacity(end - start);
        out.push(at.ts);
        for idx in start + 1..end {
            at.advance(bytes, self.codec, idx)?;
            out.push(at.ts);
        }
        Ok(out)
    }
}
