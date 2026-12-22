use super::*;

pub(super) fn choose_best_value_codec<P: EncodablePoint>(
    points: &[P],
    lane: ValueLane,
) -> Result<(ValueCodecId, Vec<u8>)> {
    let family = infer_value_family(points, lane)?;
    // The single-value form is smallest for constant data, except for
    // a single numeric point or up to eight packed booleans.
    let first = points[0].value();
    if (points.len() > 1 || lane == ValueLane::Blob)
        && (family != SeriesValueFamily::Bool || points.len() > 8)
        && points[1..]
            .iter()
            .all(|p| p.value().storage_cmp(first).is_eq())
    {
        let mut out = Vec::new();
        encode_single_value(first, &mut out);
        return Ok((ValueCodecId::ConstantRle, out));
    }

    Ok(match family {
        SeriesValueFamily::F64 => (ValueCodecId::GorillaXorF64, encode_values_f64_xor(points)?),
        SeriesValueFamily::I64 => match encode_values_i64_delta(points) {
            Ok(payload) => (ValueCodecId::DeltaVarintI64, payload),
            Err(TsinkError::Codec(_)) => {
                let mut out = Vec::with_capacity(points.len() * 8);
                for point in points {
                    let Value::I64(value) = point.value() else {
                        return Err(TsinkError::Codec("expected i64 after validation".into()));
                    };
                    out.extend_from_slice(&value.to_le_bytes());
                }
                (ValueCodecId::RawI64, out)
            }
            Err(e) => return Err(e),
        },
        SeriesValueFamily::U64 => (
            ValueCodecId::DeltaVarintU64,
            encode_values_u64_delta(points)?,
        ),
        SeriesValueFamily::Bool => (
            ValueCodecId::BoolBitpack,
            encode_values_bool_bitpack(points)?,
        ),
        SeriesValueFamily::Blob | SeriesValueFamily::Histogram => {
            let mut out = Vec::new();
            for point in points {
                encode_single_value(point.value(), &mut out);
            }
            (ValueCodecId::LengthPrefixed, out)
        }
    })
}

pub(super) fn infer_value_family<P: EncodablePoint>(
    points: &[P],
    lane: ValueLane,
) -> Result<SeriesValueFamily> {
    let first = points
        .first()
        .ok_or_else(|| TsinkError::Codec("cannot infer value family from empty chunk".into()))?;
    let family = SeriesValueFamily::from_value(first.value(), lane)?;
    for point in &points[1..] {
        if SeriesValueFamily::from_value(point.value(), lane)? != family {
            return Err(TsinkError::ValueTypeMismatch {
                expected: family.name().into(),
                actual: point.value().kind().into(),
            });
        }
    }
    Ok(family)
}

pub(super) fn encode_values_f64_xor<P: EncodablePoint>(points: &[P]) -> Result<Vec<u8>> {
    let mut prev = match points.first() {
        Some(point) => match point.value() {
            Value::F64(v) => v.to_bits(),
            value => {
                return Err(TsinkError::ValueTypeMismatch {
                    expected: "f64".to_string(),
                    actual: value.kind().to_string(),
                });
            }
        },
        None => return Ok(Vec::new()),
    };

    let mut writer = BitWriter::with_capacity(points.len().saturating_mul(8));
    writer.bytes.extend_from_slice(&prev.to_le_bytes());
    let mut prev_leading = 0u8;
    let mut prev_trailing = 0u8;
    let mut has_prev_window = false;

    for point in points.iter().skip(1) {
        let Value::F64(v) = point.value() else {
            return Err(TsinkError::ValueTypeMismatch {
                expected: "f64".to_string(),
                actual: point.value().kind().to_string(),
            });
        };

        let bits = v.to_bits();
        let xor = bits ^ prev;

        if xor == 0 {
            writer.write_bit(false);
            prev = bits;
            continue;
        }

        writer.write_bit(true);
        let leading = (xor.leading_zeros() as u8).min(31);
        let trailing = xor.trailing_zeros() as u8;
        let can_reuse = has_prev_window && leading >= prev_leading && trailing >= prev_trailing;

        if can_reuse {
            writer.write_bit(false);
            let meaningful = 64u8.saturating_sub(prev_leading + prev_trailing);
            writer.write_bits(xor >> prev_trailing, meaningful);
        } else {
            writer.write_bit(true);
            let meaningful = 64u8.saturating_sub(leading + trailing);
            writer.write_bits(u64::from(leading), 5);
            let encoded_len = if meaningful == 64 { 0 } else { meaningful };
            writer.write_bits(u64::from(encoded_len), 6);
            writer.write_bits(xor >> trailing, meaningful);
            prev_leading = leading;
            prev_trailing = trailing;
            has_prev_window = true;
        }

        prev = bits;
    }

    Ok(writer.finish())
}

pub(super) fn encode_values_i64_delta<P: EncodablePoint>(points: &[P]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let first = match points.first() {
        Some(point) => match point.value() {
            Value::I64(v) => *v,
            value => {
                return Err(TsinkError::ValueTypeMismatch {
                    expected: "i64".to_string(),
                    actual: value.kind().to_string(),
                });
            }
        },
        None => return Ok(out),
    };

    out.extend_from_slice(&first.to_le_bytes());
    let mut prev = first;

    for point in points.iter().skip(1) {
        let Value::I64(v) = point.value() else {
            return Err(TsinkError::ValueTypeMismatch {
                expected: "i64".to_string(),
                actual: point.value().kind().to_string(),
            });
        };

        let delta = v.checked_sub(prev).ok_or_else(|| {
            TsinkError::Codec("i64 delta overflow while encoding values".to_string())
        })?;
        encode_svarint(delta, &mut out);
        prev = *v;
    }

    Ok(out)
}

fn encode_values_u64_delta<P: EncodablePoint>(points: &[P]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let first = match points.first() {
        Some(point) => match point.value() {
            Value::U64(v) => *v,
            value => {
                return Err(TsinkError::ValueTypeMismatch {
                    expected: "u64".to_string(),
                    actual: value.kind().to_string(),
                });
            }
        },
        None => return Ok(out),
    };

    out.extend_from_slice(&first.to_le_bytes());
    let mut prev = first;

    for point in points.iter().skip(1) {
        let Value::U64(v) = point.value() else {
            return Err(TsinkError::ValueTypeMismatch {
                expected: "u64".to_string(),
                actual: point.value().kind().to_string(),
            });
        };

        // Encode deltas in wrapping u64 space so every valid transition is representable.
        let delta = v.wrapping_sub(prev) as i64;
        encode_svarint(delta, &mut out);
        prev = *v;
    }

    Ok(out)
}

fn encode_values_bool_bitpack<P: EncodablePoint>(points: &[P]) -> Result<Vec<u8>> {
    let mut out = vec![0u8; points.len().div_ceil(8)];

    for (idx, point) in points.iter().enumerate() {
        let Value::Bool(v) = point.value() else {
            return Err(TsinkError::ValueTypeMismatch {
                expected: "bool".to_string(),
                actual: point.value().kind().to_string(),
            });
        };

        if *v {
            let byte_idx = idx / 8;
            let bit_idx = idx % 8;
            out[byte_idx] |= 1 << bit_idx;
        }
    }

    Ok(out)
}

pub(super) fn decode_values_in_index_range(
    codec: ValueCodecId,
    lane: ValueLane,
    payload: &[u8],
    point_count: usize,
    start_idx: usize,
    end_idx: usize,
) -> Result<Vec<Value>> {
    if point_count > usize::from(u16::MAX)
        || point_count == 0
        || start_idx > end_idx
        || end_idx > point_count
        || payload.len() > MAX_CHUNK_BYTES
    {
        return Err(TsinkError::DataCorruption(
            "invalid chunk count, value range or payload length".into(),
        ));
    }
    let family = SeriesValueFamily::from_value_payload(lane, codec, payload)?;
    match codec {
        ValueCodecId::ConstantRle => {
            if payload.len().saturating_mul(point_count) > MAX_CHUNK_BYTES {
                return Err(TsinkError::DataCorruption(
                    "constant-rle expansion exceeds chunk limit".into(),
                ));
            }
            let (value, used) = decode_single_value(payload)?;
            if used != payload.len() {
                return Err(TsinkError::DataCorruption(
                    "constant-rle payload has trailing bytes".into(),
                ));
            }
            Ok(std::iter::repeat_n(value, end_idx - start_idx).collect())
        }
        ValueCodecId::RawI64 => {
            if payload.len() != point_count * 8 {
                return Err(TsinkError::DataCorruption("raw i64 length mismatch".into()));
            }
            let (items, _) = payload.as_chunks::<8>();
            Ok(items[start_idx..end_idx]
                .iter()
                .map(|raw| Value::I64(i64::from_le_bytes(*raw)))
                .collect())
        }
        ValueCodecId::GorillaXorF64 => {
            decode_values_f64_xor_range(payload, point_count, start_idx, end_idx)
        }
        ValueCodecId::DeltaVarintI64 => {
            decode_values_i64_delta_range(payload, point_count, start_idx, end_idx)
        }
        ValueCodecId::DeltaVarintU64 => {
            decode_values_u64_delta_range(payload, point_count, start_idx, end_idx)
        }
        ValueCodecId::BoolBitpack => {
            decode_values_bool_bitpack_range(payload, point_count, start_idx, end_idx)
        }
        ValueCodecId::LengthPrefixed => {
            decode_values_blob_delta_block_range(payload, point_count, family, start_idx, end_idx)
        }
    }
}

#[cfg(test)]
pub(super) fn decode_values_f64_xor(payload: &[u8], point_count: usize) -> Result<Vec<Value>> {
    decode_values_f64_xor_range(payload, point_count, 0, point_count)
}

pub(super) fn decode_values_f64_xor_range(
    payload: &[u8],
    point_count: usize,
    start_idx: usize,
    end_idx: usize,
) -> Result<Vec<Value>> {
    if point_count == 0 || start_idx >= end_idx {
        return Ok(Vec::new());
    }
    if payload.len() < 8 {
        return Err(TsinkError::DataCorruption(
            "f64 xor payload missing first value".to_string(),
        ));
    }

    let mut out = Vec::with_capacity(end_idx.saturating_sub(start_idx));
    let mut pos = 0usize;
    let mut prev = read_u64(payload, &mut pos)?;
    if start_idx == 0 {
        out.push(Value::F64(f64::from_bits(prev)));
    }

    if point_count == 1 {
        if payload.len() != pos {
            return Err(TsinkError::DataCorruption(
                "f64 xor payload has trailing bytes".to_string(),
            ));
        }
        return Ok(out);
    }

    let mut reader = BitReader::new(&payload[pos..]);
    let mut prev_leading = 0u8;
    let mut prev_trailing = 0u8;
    let mut has_prev_window = false;

    for idx in 1..end_idx {
        let bits = if !reader.read_bit()? {
            prev
        } else {
            let xor = if !reader.read_bit()? {
                if !has_prev_window {
                    return Err(TsinkError::DataCorruption(
                        "f64 xor payload reused window before initialization".to_string(),
                    ));
                }
                let meaningful = 64u8.saturating_sub(prev_leading + prev_trailing);
                let significant = reader.read_bits(meaningful)?;
                significant << prev_trailing
            } else {
                let leading = reader.read_bits(5)? as u8;
                let encoded_len = reader.read_bits(6)? as u8;
                let meaningful = if encoded_len == 0 { 64 } else { encoded_len };
                if leading + meaningful > 64 {
                    return Err(TsinkError::DataCorruption(
                        "f64 xor payload has invalid significant-bit window".to_string(),
                    ));
                }
                let trailing = 64u8.saturating_sub(leading + meaningful);
                let significant = reader.read_bits(meaningful)?;
                prev_leading = leading;
                prev_trailing = trailing;
                has_prev_window = true;
                significant << trailing
            };
            prev ^ xor
        };

        if idx >= start_idx {
            out.push(Value::F64(f64::from_bits(bits)));
        }
        prev = bits;
    }

    if end_idx == point_count {
        reader.ensure_terminated()?;
    }

    Ok(out)
}

fn decode_values_i64_delta_range(
    payload: &[u8],
    point_count: usize,
    start_idx: usize,
    end_idx: usize,
) -> Result<Vec<Value>> {
    if point_count == 0 || start_idx >= end_idx {
        return Ok(Vec::new());
    }
    if payload.len() < 8 {
        return Err(TsinkError::DataCorruption(
            "i64 delta payload missing first value".to_string(),
        ));
    }

    let mut pos = 0usize;
    let mut prev = read_i64(payload, &mut pos)?;

    let mut out = Vec::with_capacity(end_idx.saturating_sub(start_idx));
    if start_idx == 0 {
        out.push(Value::I64(prev));
    }

    for idx in 1..end_idx {
        let delta = decode_svarint(payload, &mut pos)?;
        let next = prev.checked_add(delta).ok_or_else(|| {
            TsinkError::DataCorruption("i64 delta overflow while decoding values".to_string())
        })?;
        if idx >= start_idx {
            out.push(Value::I64(next));
        }
        prev = next;
    }

    if end_idx == point_count && pos != payload.len() {
        return Err(TsinkError::DataCorruption(
            "i64 delta payload has trailing bytes".to_string(),
        ));
    }

    Ok(out)
}

fn decode_values_u64_delta_range(
    payload: &[u8],
    point_count: usize,
    start_idx: usize,
    end_idx: usize,
) -> Result<Vec<Value>> {
    if point_count == 0 || start_idx >= end_idx {
        return Ok(Vec::new());
    }
    if payload.len() < 8 {
        return Err(TsinkError::DataCorruption(
            "u64 delta payload missing first value".to_string(),
        ));
    }

    let mut pos = 0usize;
    let mut prev = read_u64(payload, &mut pos)?;

    let mut out = Vec::with_capacity(end_idx.saturating_sub(start_idx));
    if start_idx == 0 {
        out.push(Value::U64(prev));
    }

    for idx in 1..end_idx {
        let delta = decode_svarint(payload, &mut pos)?;
        let next = prev.wrapping_add(delta as u64);
        if idx >= start_idx {
            out.push(Value::U64(next));
        }
        prev = next;
    }

    if end_idx == point_count && pos != payload.len() {
        return Err(TsinkError::DataCorruption(
            "u64 delta payload has trailing bytes".to_string(),
        ));
    }

    Ok(out)
}

fn decode_values_bool_bitpack_range(
    payload: &[u8],
    point_count: usize,
    start_idx: usize,
    end_idx: usize,
) -> Result<Vec<Value>> {
    let expected_len = point_count.div_ceil(8);
    if payload.len() != expected_len {
        return Err(TsinkError::DataCorruption(format!(
            "bool bitpack payload length mismatch: expected {expected_len}, got {}",
            payload.len()
        )));
    }

    if !point_count.is_multiple_of(8) && payload[expected_len - 1] >> (point_count % 8) != 0 {
        return Err(TsinkError::DataCorruption("non-zero bool padding".into()));
    }
    let mut out = Vec::with_capacity(end_idx.saturating_sub(start_idx));
    for idx in start_idx..end_idx {
        let byte_idx = idx / 8;
        let bit_idx = idx % 8;
        let value = (payload[byte_idx] >> bit_idx) & 1 == 1;
        out.push(Value::Bool(value));
    }

    Ok(out)
}

fn decode_values_blob_delta_block_range(
    payload: &[u8],
    point_count: usize,
    family: SeriesValueFamily,
    start_idx: usize,
    end_idx: usize,
) -> Result<Vec<Value>> {
    let mut out = Vec::with_capacity(end_idx - start_idx);
    let mut pos = 0;
    for idx in 0..end_idx {
        let tag = crate::engine::binio::read_u8(payload, &mut pos)?;
        if !matches!(
            (tag, family),
            (5 | 6, SeriesValueFamily::Blob) | (7, SeriesValueFamily::Histogram)
        ) {
            return Err(TsinkError::DataCorruption(
                "incorrect or mixed value tags in blob block".into(),
            ));
        }
        let bytes = read_blob(payload, &mut pos)?;
        if idx >= start_idx {
            out.push(decode_blob(tag, bytes)?);
        }
    }
    if end_idx == point_count && pos != payload.len() {
        return Err(TsinkError::DataCorruption(
            "blob payload has trailing bytes".to_string(),
        ));
    }

    Ok(out)
}

fn encode_single_value(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::F64(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Value::I64(v) => {
            out.push(2);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Value::U64(v) => {
            out.push(3);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Value::Bool(v) => {
            out.push(4);
            out.push(u8::from(*v));
        }
        Value::Bytes(bytes) => {
            out.push(5);
            encode_uvarint(bytes.len() as u64, out);
            out.extend_from_slice(bytes);
        }
        Value::String(text) => {
            out.push(6);
            let bytes = text.as_bytes();
            encode_uvarint(bytes.len() as u64, out);
            out.extend_from_slice(bytes);
        }
        Value::Histogram(histogram) => {
            out.push(7);
            encode_uvarint(histogram::encoded_len(histogram) as u64, out);
            histogram::encode(histogram, out);
        }
    }
}

fn read_blob<'a>(payload: &'a [u8], pos: &mut usize) -> Result<&'a [u8]> {
    let len = usize::try_from(decode_uvarint(payload, pos)?)
        .map_err(|_| TsinkError::DataCorruption("blob length exceeds address space".into()))?;
    read_bytes(payload, pos, len)
}

fn decode_blob(tag: u8, bytes: &[u8]) -> Result<Value> {
    match tag {
        5 => Ok(Value::Bytes(bytes.to_vec())),
        6 => Ok(Value::String(String::from_utf8(bytes.to_vec())?)),
        7 => Ok(Value::from(histogram::decode(bytes)?)),
        _ => Err(TsinkError::DataCorruption(format!(
            "unknown blob tag {tag}"
        ))),
    }
}

fn decode_single_value(bytes: &[u8]) -> Result<(Value, usize)> {
    if bytes.is_empty() {
        return Err(TsinkError::DataCorruption(
            "constant-rle payload is empty".to_string(),
        ));
    }

    let tag = bytes[0];
    let mut pos = 1usize;

    let value = match tag {
        1 => {
            let value = f64::from_le_bytes(read_array::<8>(bytes, &mut pos)?);
            Value::F64(value)
        }
        2 => {
            let value = i64::from_le_bytes(read_array::<8>(bytes, &mut pos)?);
            Value::I64(value)
        }
        3 => {
            let value = u64::from_le_bytes(read_array::<8>(bytes, &mut pos)?);
            Value::U64(value)
        }
        4 => {
            let raw = *bytes.get(pos).ok_or_else(|| {
                TsinkError::DataCorruption("constant bool payload is truncated".to_string())
            })?;
            pos += 1;
            if raw > 1 {
                return Err(TsinkError::DataCorruption(
                    "invalid constant boolean".into(),
                ));
            }
            Value::Bool(raw == 1)
        }
        5..=7 => decode_blob(tag, read_blob(bytes, &mut pos)?)?,
        _ => {
            return Err(TsinkError::DataCorruption(format!(
                "unknown constant value tag {tag}"
            )));
        }
    };

    Ok((value, pos))
}

struct BitWriter {
    bytes: Vec<u8>,
    bit_in_byte: u8,
}

impl BitWriter {
    fn with_capacity(bytes: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(bytes),
            bit_in_byte: 0,
        }
    }

    fn write_bit(&mut self, bit: bool) {
        if self.bit_in_byte == 0 {
            self.bytes.push(0);
        }
        if bit {
            let byte_idx = self.bytes.len().saturating_sub(1);
            self.bytes[byte_idx] |= 1 << (7 - self.bit_in_byte);
        }
        self.bit_in_byte = (self.bit_in_byte + 1) % 8;
    }

    fn write_bits(&mut self, bits: u64, bit_count: u8) {
        // Each field occupies at most nine bytes, including a partial byte
        // shared with the preceding field. Discard unused high bits first.
        debug_assert!((1..=64).contains(&bit_count));
        let offset = self.bit_in_byte;
        let end = offset + bit_count;
        let field = ((u128::from(bits) << (128 - bit_count)) >> offset).to_be_bytes();
        if offset != 0 {
            let last = self.bytes.len() - 1;
            self.bytes[last] |= field[0];
        }
        self.bytes
            .extend_from_slice(&field[usize::from(offset != 0)..usize::from(end.div_ceil(8))]);
        self.bit_in_byte = end % 8;
    }

    fn finish(self) -> Vec<u8> {
        self.bytes
    }
}

struct BitReader<'a> {
    bytes: &'a [u8],
    bit_pos: usize,
}

impl<'a> BitReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, bit_pos: 0 }
    }

    fn read_bit(&mut self) -> Result<bool> {
        if self.bit_pos >= self.bytes.len().saturating_mul(8) {
            return Err(TsinkError::DataCorruption(
                "f64 xor payload is truncated while reading bits".to_string(),
            ));
        }

        let byte_idx = self.bit_pos / 8;
        let bit_in_byte = self.bit_pos % 8;
        self.bit_pos += 1;

        Ok(((self.bytes[byte_idx] >> (7 - bit_in_byte)) & 1) != 0)
    }

    fn read_bits(&mut self, bit_count: u8) -> Result<u64> {
        debug_assert!((1..=64).contains(&bit_count));
        let end = self.bit_pos + usize::from(bit_count);
        let bytes = self
            .bytes
            .get(self.bit_pos / 8..end.div_ceil(8))
            .ok_or_else(|| {
                TsinkError::DataCorruption("f64 xor payload is truncated while reading bits".into())
            })?;
        let mut field = [0; 16];
        field[..bytes.len()].copy_from_slice(bytes);
        let aligned = u128::from_be_bytes(field) << (self.bit_pos % 8);
        self.bit_pos = end;
        Ok((aligned >> (128 - bit_count)) as u64)
    }

    fn ensure_terminated(&self) -> Result<()> {
        let consumed_bytes = self.bit_pos.div_ceil(8);
        if consumed_bytes != self.bytes.len() {
            return Err(TsinkError::DataCorruption(
                "f64 xor payload has trailing bytes".to_string(),
            ));
        }

        for bit in self.bit_pos..self.bytes.len().saturating_mul(8) {
            let byte_idx = bit / 8;
            let bit_in_byte = bit % 8;
            if ((self.bytes[byte_idx] >> (7 - bit_in_byte)) & 1) != 0 {
                return Err(TsinkError::DataCorruption(
                    "f64 xor payload has non-zero trailing padding bits".to_string(),
                ));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{BitReader, BitWriter};

    #[test]
    fn xor_fields_match_most_significant_bit_first_layout_at_every_alignment() {
        for offset in 0..8 {
            for width in 1..=64 {
                let value = 0x9b02_7176_3df0_c3a5u64;
                let mut writer = BitWriter::with_capacity(0);
                for i in 0..offset {
                    writer.write_bit(i % 2 == 0);
                }
                writer.write_bits(value, width);
                let bytes = writer.finish();

                // An independent bit-by-bit reference pins the existing wire format.
                let bits = (0..offset)
                    .map(|i| i % 2 == 0)
                    .chain((0..width).rev().map(|i| (value >> i) & 1 == 1));
                let mut expected = vec![0; (offset + usize::from(width)).div_ceil(8)];
                for (i, bit) in bits.enumerate() {
                    expected[i / 8] |= u8::from(bit) << (7 - i % 8);
                }
                assert_eq!(bytes, expected, "offset={offset}, width={width}");
                let mut reader = BitReader::new(&bytes);
                for i in 0..offset {
                    assert_eq!(reader.read_bit().unwrap(), i % 2 == 0);
                }
                assert_eq!(
                    reader.read_bits(width).unwrap(),
                    value & (u64::MAX >> (64 - width))
                );
                reader.ensure_terminated().unwrap();

                let mut short = BitReader::new(&bytes[..bytes.len() - 1]);
                short.bit_pos = offset;
                assert!(short.read_bits(width).is_err());
            }
        }
    }
}
