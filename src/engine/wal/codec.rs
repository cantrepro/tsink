use super::*;

impl FramedWal {
    #[cfg(test)]
    pub fn estimate_series_definition_frame_bytes(
        definition: &SeriesDefinitionFrame,
    ) -> Result<u64> {
        let payload = Self::encode_series_definition_frame_payload(definition)?;
        Ok(Self::frame_size_bytes_for_payload_len(payload.len()))
    }

    #[cfg(test)]
    pub fn estimate_samples_frame_bytes(batches: &[SamplesBatchFrame]) -> Result<u64> {
        if batches.is_empty() {
            return Ok(0);
        }
        let payload = Self::encode_samples_frame_payload(batches)?;
        Ok(Self::frame_size_bytes_for_payload_len(payload.len()))
    }

    pub fn frame_size_bytes_for_payload_len(payload_len: usize) -> u64 {
        FRAME_HEADER_LEN as u64 + payload_len as u64
    }

    pub fn encode_series_definition_frame_payload(
        definition: &SeriesDefinitionFrame,
    ) -> Result<Vec<u8>> {
        encode_series_definition(definition)
    }

    pub fn encode_samples_frame_payload(batches: &[SamplesBatchFrame]) -> Result<Vec<u8>> {
        encode_samples_payload(batches)
    }
}

pub(super) fn encode_series_definition(definition: &SeriesDefinitionFrame) -> Result<Vec<u8>> {
    if matches!(definition.series_id, 0 | u64::MAX) {
        return Err(TsinkError::Codec("reserved WAL series id".into()));
    }
    let mut payload = Vec::new();
    append_u64(&mut payload, definition.series_id);

    crate::engine::series::write_key(&mut payload, &definition.metric, &definition.labels)?;
    Ok(payload)
}

pub(super) fn decode_series_definition(payload: &[u8]) -> Result<SeriesDefinitionFrame> {
    let mut pos = 0usize;
    let series_id = read_u64(payload, &mut pos)?;
    if matches!(series_id, 0 | u64::MAX) {
        return Err(TsinkError::DataCorruption("reserved WAL series id".into()));
    }
    let mut key = &payload[pos..];
    let available = key.len() as u64;
    let crate::engine::series::SeriesKey { metric, labels } =
        crate::engine::series::read_key(&mut key, available)?;
    if !key.is_empty() {
        return Err(TsinkError::DataCorruption(
            "series-definition payload has trailing bytes".to_string(),
        ));
    }

    crate::validation::validate_metric(&metric).map_err(TsinkError::decode)?;
    crate::validation::validate_labels(&labels).map_err(TsinkError::decode)?;
    Ok(SeriesDefinitionFrame {
        series_id,
        metric,
        labels,
    })
}

// Series id, lane, codecs, flags, count, base timestamp and two lengths.
const SAMPLE_HEADER_BYTES: usize = 8 + 4 + 2 + 8 + 4 + 4;

pub(super) fn encode_samples_payload(batches: &[SamplesBatchFrame]) -> Result<Vec<u8>> {
    let count = u16::try_from(batches.len()).map_err(|_| TsinkError::BatchTooLarge {
        unit: "WAL sample groups",
        actual: batches.len(),
        limit: usize::from(u16::MAX),
    })?;
    let total = batches.iter().fold(2usize, |len, b| {
        len.saturating_add(SAMPLE_HEADER_BYTES)
            .saturating_add(b.ts_payload.len())
            .saturating_add(b.value_payload.len())
    });
    if total > MAX_FRAME_PAYLOAD_BYTES {
        return Err(TsinkError::BatchTooLarge {
            unit: "encoded WAL bytes",
            actual: total,
            limit: MAX_FRAME_PAYLOAD_BYTES,
        });
    }
    let mut payload = Vec::with_capacity(total);
    append_u16(&mut payload, count);

    for batch in batches {
        append_u64(&mut payload, batch.series_id);
        append_u8(&mut payload, batch.lane as u8);
        append_u8(&mut payload, batch.ts_codec as u8);
        append_u8(&mut payload, batch.value_codec as u8);
        append_u8(&mut payload, 0u8);
        append_u16(&mut payload, batch.point_count);
        append_i64(&mut payload, batch.base_ts);

        let ts_len = u32::try_from(batch.ts_payload.len()).map_err(|_| {
            TsinkError::InvalidConfiguration("WAL ts payload exceeds u32".to_string())
        })?;
        let value_len = u32::try_from(batch.value_payload.len()).map_err(|_| {
            TsinkError::InvalidConfiguration("WAL value payload exceeds u32".to_string())
        })?;

        append_u32(&mut payload, ts_len);
        append_u32(&mut payload, value_len);
        payload.extend_from_slice(&batch.ts_payload);
        payload.extend_from_slice(&batch.value_payload);
    }

    Ok(payload)
}

pub(super) fn decode_samples_payload(payload: &[u8]) -> Result<Vec<SamplesBatchFrame>> {
    let mut pos = 0usize;
    let count = read_u16(payload, &mut pos)? as usize;
    if count == 0 || count > (payload.len() - pos) / SAMPLE_HEADER_BYTES {
        return Err(TsinkError::DataCorruption(
            "impossible WAL sample group count".into(),
        ));
    }
    let mut batches = Vec::with_capacity(count);
    let mut points = 0usize;
    let mut expanded = 0usize;

    for _ in 0..count {
        let series_id = read_u64(payload, &mut pos)?;

        let lane = ValueLane::try_from(read_u8(payload, &mut pos)?)?;
        let ts_codec = TimestampCodecId::try_from(read_u8(payload, &mut pos)?)?;
        let value_codec = ValueCodecId::try_from(read_u8(payload, &mut pos)?)?;
        let flags = read_u8(payload, &mut pos)?;

        let point_count = read_u16(payload, &mut pos)?;
        let base_ts = read_i64(payload, &mut pos)?;
        let ts_len = read_u32(payload, &mut pos)? as usize;
        let value_len = read_u32(payload, &mut pos)? as usize;

        // Bound the entire transaction, not only individual groups. One
        // frame could otherwise describe billions of RLE-compressed points.
        points = points.saturating_add(usize::from(point_count));
        let copies = if value_codec == ValueCodecId::ConstantRle {
            usize::from(point_count)
        } else {
            1
        };
        expanded = expanded.saturating_add(value_len.saturating_mul(copies));
        if flags != 0
            || matches!(series_id, 0 | u64::MAX)
            || point_count == 0
            || matches!(base_ts, i64::MIN | i64::MAX)
            || ts_len < 8
            || value_len == 0
            || points > crate::validation::MAX_WRITE_ROWS
            || expanded > crate::engine::encoder::MAX_CHUNK_BYTES
        {
            return Err(TsinkError::DataCorruption(
                "invalid or oversized WAL sample group".into(),
            ));
        }
        let ts_payload = read_bytes(payload, &mut pos, ts_len)?.to_vec();
        let value_payload = read_bytes(payload, &mut pos, value_len)?.to_vec();

        batches.push(SamplesBatchFrame {
            series_id,
            lane,
            ts_codec,
            value_codec,
            point_count,
            base_ts,
            ts_payload,
            value_payload,
        });
    }

    if pos != payload.len() {
        return Err(TsinkError::DataCorruption(
            "samples payload has trailing bytes".to_string(),
        ));
    }

    Ok(batches)
}
