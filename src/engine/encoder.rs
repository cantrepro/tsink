use crate::{DataPoint, Result, TsinkError, Value};

use super::binio::{read_array, read_bytes, read_i64, read_u32, read_u64};
use super::chunk::{ChunkHeader, ChunkPoint, TimestampCodecId, ValueCodecId, ValueLane};
use super::series::SeriesValueFamily;

// A chunk rolls after 8 MiB of variable data, plus at most one 64 MiB
// value. Leave space for timestamp varints and per-value lengths.
pub(in crate::engine) const ROLL_VARIABLE_BYTES: usize = 8 * 1024 * 1024;
pub(in crate::engine) const MAX_CHUNK_BYTES: usize =
    crate::validation::MAX_WRITE_BYTES + 2 * ROLL_VARIABLE_BYTES;

pub(crate) fn variable_bytes(value: &Value) -> usize {
    match value {
        Value::String(s) => s.len(),
        Value::Bytes(b) => b.len(),
        Value::Histogram(h) => histogram::encoded_len(h),
        _ => 0,
    }
}

mod histogram;
mod timestamps;
mod values;

use self::values::{choose_best_value_codec, decode_values_in_index_range, infer_value_family};
#[cfg(test)]
use self::values::{decode_values_f64_xor, decode_values_f64_xor_range, encode_values_f64_xor};
pub(crate) use timestamps::TimestampSearchIndex;
use timestamps::{build_timestamp_search_index, choose_best_timestamp_codec, decode_timestamps};

#[derive(Debug, Clone)]
pub struct EncodedChunk {
    #[cfg(test)]
    pub lane: ValueLane,
    pub ts_codec: TimestampCodecId,
    pub value_codec: ValueCodecId,
    #[cfg(test)]
    pub point_count: usize,
    pub payload: Vec<u8>,
}

pub(super) struct EncodedColumns {
    pub ts_codec: TimestampCodecId,
    pub value_codec: ValueCodecId,
    pub ts_payload: Vec<u8>,
    pub value_payload: Vec<u8>,
}

pub(super) fn split_chunk_payload(payload: &[u8]) -> Result<(&[u8], &[u8])> {
    if payload.len() > MAX_CHUNK_BYTES {
        return Err(TsinkError::DataCorruption(
            "chunk exceeds decoding limit".into(),
        ));
    }
    let mut pos = 0usize;
    let ts_len = read_u32(payload, &mut pos)? as usize;
    let ts_payload = read_bytes(payload, &mut pos, ts_len)?;
    let value_len = read_u32(payload, &mut pos)? as usize;
    let value_payload = read_bytes(payload, &mut pos, value_len)?;

    if pos != payload.len() {
        return Err(TsinkError::DataCorruption(
            "encoded chunk payload has trailing bytes".to_string(),
        ));
    }

    Ok((ts_payload, value_payload))
}

pub(super) trait EncodablePoint {
    fn ts(&self) -> i64;
    fn value(&self) -> &Value;
}

impl EncodablePoint for DataPoint {
    fn ts(&self) -> i64 {
        self.timestamp
    }

    fn value(&self) -> &Value {
        &self.value
    }
}

impl EncodablePoint for ChunkPoint {
    fn ts(&self) -> i64 {
        self.ts
    }

    fn value(&self) -> &Value {
        &self.value
    }
}

impl EncodablePoint for (i64, &Value) {
    fn ts(&self) -> i64 {
        self.0
    }
    fn value(&self) -> &Value {
        self.1
    }
}

pub struct Encoder;

impl Encoder {
    #[cfg(test)]
    pub fn choose_lane(points: &[DataPoint]) -> ValueLane {
        if points.iter().any(|point| {
            matches!(
                point.value,
                Value::Bytes(_) | Value::String(_) | Value::Histogram(_)
            )
        }) {
            ValueLane::Blob
        } else {
            ValueLane::Numeric
        }
    }

    #[cfg(test)]
    pub fn encode(points: &[DataPoint]) -> Result<EncodedChunk> {
        if points.is_empty() {
            return Err(TsinkError::InvalidConfiguration(
                "cannot encode empty chunk".to_string(),
            ));
        }

        let lane = Self::choose_lane(points);
        Self::encode_points(points, lane)
    }

    #[cfg(test)]
    pub fn decode(encoded: &EncodedChunk) -> Result<Vec<DataPoint>> {
        Self::decode_chunk_points(encoded).map(|points| {
            points
                .into_iter()
                .map(|point| DataPoint::new(point.ts, point.value))
                .collect()
        })
    }

    pub fn encode_chunk_points(points: &[ChunkPoint], lane: ValueLane) -> Result<EncodedChunk> {
        Self::encode_points(points, lane)
    }

    pub(crate) fn infer_series_value_family(
        points: &[ChunkPoint],
        lane: ValueLane,
    ) -> Result<SeriesValueFamily> {
        infer_value_family(points, lane)
    }

    pub(super) fn encode_columns<P: EncodablePoint>(
        points: &[P],
        lane: ValueLane,
    ) -> Result<EncodedColumns> {
        if points.is_empty() || points.len() > usize::from(u16::MAX) {
            return Err(TsinkError::Codec(format!(
                "invalid chunk length {}",
                points.len()
            )));
        }
        let (ts_codec, ts_payload) = choose_best_timestamp_codec(points)?;
        let (value_codec, value_payload) = choose_best_value_codec(points, lane)?;
        if 8 + ts_payload.len() + value_payload.len() > MAX_CHUNK_BYTES
            || (value_codec == ValueCodecId::ConstantRle
                && value_payload.len().saturating_mul(points.len()) > MAX_CHUNK_BYTES)
        {
            return Err(TsinkError::Codec("chunk exceeds encoding limit".into()));
        }
        Ok(EncodedColumns {
            ts_codec,
            ts_payload,
            value_codec,
            value_payload,
        })
    }

    fn encode_points<P: EncodablePoint>(points: &[P], lane: ValueLane) -> Result<EncodedChunk> {
        let EncodedColumns {
            ts_codec,
            ts_payload,
            value_codec,
            value_payload,
        } = Self::encode_columns(points, lane)?;
        let mut payload = Vec::with_capacity(8 + ts_payload.len() + value_payload.len());
        payload.extend_from_slice(&(ts_payload.len() as u32).to_le_bytes());
        payload.extend_from_slice(&ts_payload);
        payload.extend_from_slice(&(value_payload.len() as u32).to_le_bytes());
        payload.extend_from_slice(&value_payload);

        Ok(EncodedChunk {
            #[cfg(test)]
            lane,
            ts_codec,
            value_codec,
            #[cfg(test)]
            point_count: points.len(),
            payload,
        })
    }

    #[cfg(test)]
    pub fn decode_chunk_points(encoded: &EncodedChunk) -> Result<Vec<ChunkPoint>> {
        Self::decode_chunk_points_from_payload(
            encoded.lane,
            encoded.ts_codec,
            encoded.value_codec,
            encoded.point_count,
            &encoded.payload,
        )
    }

    pub fn decode_chunk_points_from_payload(
        lane: ValueLane,
        ts_codec: TimestampCodecId,
        value_codec: ValueCodecId,
        point_count: usize,
        payload: &[u8],
    ) -> Result<Vec<ChunkPoint>> {
        let (ts_payload, value_payload) = split_chunk_payload(payload)?;
        Self::decode_columns(
            lane,
            ts_codec,
            value_codec,
            point_count,
            ts_payload,
            value_payload,
        )
    }

    pub(super) fn decode_columns(
        lane: ValueLane,
        ts_codec: TimestampCodecId,
        value_codec: ValueCodecId,
        point_count: usize,
        ts_payload: &[u8],
        value_payload: &[u8],
    ) -> Result<Vec<ChunkPoint>> {
        let timestamps = decode_timestamps(ts_codec, ts_payload, point_count)?;
        let values = decode_values_in_index_range(
            value_codec,
            lane,
            value_payload,
            point_count,
            0,
            point_count,
        )?;

        if timestamps.len() != values.len() {
            return Err(TsinkError::DataCorruption(
                "timestamp/value count mismatch after decode".to_string(),
            ));
        }

        Ok(timestamps
            .into_iter()
            .zip(values)
            .map(|(ts, value)| ChunkPoint { ts, value })
            .collect())
    }

    pub(crate) fn timestamp_payload_from_chunk_payload(payload: &[u8]) -> Result<&[u8]> {
        let (ts_payload, _value_payload) = split_chunk_payload(payload)?;
        Ok(ts_payload)
    }

    pub(crate) fn build_timestamp_search_index_from_payload(
        ts_codec: TimestampCodecId,
        point_count: usize,
        payload: &[u8],
    ) -> Result<TimestampSearchIndex> {
        let ts_payload = Self::timestamp_payload_from_chunk_payload(payload)?;
        build_timestamp_search_index(ts_codec, point_count, ts_payload)
    }

    // Only sealed chunks are sorted. The WAL also accepts unordered input.
    pub(super) fn decode_sorted(
        header: &ChunkHeader,
        payload: &[u8],
        range: std::ops::Range<i64>,
    ) -> Result<impl ExactSizeIterator<Item = ChunkPoint>> {
        let point_count = usize::from(header.point_count);
        let (ts_payload, value_payload) = split_chunk_payload(payload)?;
        let timestamps = decode_timestamps(header.ts_codec, ts_payload, point_count)?;
        if timestamps.first() != Some(&header.min_ts)
            || timestamps.last() != Some(&header.max_ts)
            || !timestamps.is_sorted()
        {
            return Err(TsinkError::DataCorruption(format!(
                "timestamps disagree with index for series {}",
                header.series_id
            )));
        }
        let start = range.start;
        let end = range.end;
        let first = timestamps.partition_point(|ts| *ts < start);
        let last = timestamps.partition_point(|ts| *ts < end);

        let values = if first < last {
            decode_values_in_index_range(
                header.value_codec,
                header.lane,
                value_payload,
                point_count,
                first,
                last,
            )?
        } else {
            Vec::new()
        };

        if values.len() != last.saturating_sub(first) {
            return Err(TsinkError::DataCorruption(
                "timestamp/value count mismatch after range decode".to_string(),
            ));
        }

        if let (Some(expected), Some(value)) = (header.value_family, values.first()) {
            if expected != SeriesValueFamily::from_value(value, header.lane)? {
                return Err(TsinkError::DataCorruption(format!(
                    "value family disagrees with index for series {}",
                    header.series_id
                )));
            }
        }
        // Let queries and compaction collect directly into their own point type.
        Ok(timestamps
            .into_iter()
            .skip(first)
            .zip(values)
            .map(|(ts, value)| ChunkPoint { ts, value }))
    }
}

fn choose_smallest<T>(mut candidates: Vec<(T, Vec<u8>)>) -> Result<(T, Vec<u8>)> {
    if candidates.is_empty() {
        return Err(TsinkError::Codec(
            "no codec candidates produced for chunk".to_string(),
        ));
    }

    candidates.sort_by_key(|(_, payload)| payload.len());
    Ok(candidates.swap_remove(0))
}

fn encode_uvarint(mut value: u64, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn decode_uvarint(bytes: &[u8], pos: &mut usize) -> Result<u64> {
    let mut x = 0u64;
    let mut shift = 0u32;

    while shift <= 63 {
        let byte = *bytes.get(*pos).ok_or_else(|| {
            TsinkError::DataCorruption("uvarint is truncated at end of payload".to_string())
        })?;
        *pos += 1;

        if byte < 0x80 {
            if shift != 0 && byte == 0 {
                return Err(TsinkError::DataCorruption("non-canonical uvarint".into()));
            }
            if shift == 63 && byte > 1 {
                return Err(TsinkError::DataCorruption(
                    "uvarint overflow while decoding".to_string(),
                ));
            }
            return Ok(x | ((byte as u64) << shift));
        }

        x |= ((byte & 0x7F) as u64) << shift;
        shift += 7;
    }

    Err(TsinkError::DataCorruption(
        "uvarint overflow while decoding".to_string(),
    ))
}

fn encode_svarint(value: i64, out: &mut Vec<u8>) {
    let zigzag = ((value as u64) << 1) ^ ((value >> 63) as u64);
    encode_uvarint(zigzag, out);
}

fn decode_svarint(bytes: &[u8], pos: &mut usize) -> Result<i64> {
    let zigzag = decode_uvarint(bytes, pos)?;
    Ok(((zigzag >> 1) as i64) ^ (-((zigzag & 1) as i64)))
}

#[cfg(test)]
#[path = "encoder/tests.rs"]
mod tests;
