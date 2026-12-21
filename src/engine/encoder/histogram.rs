//! Stable little-endian layout used by the original fixed-width bincode writer.
//! The length of each array is checked against the enclosing record **before**
//! allocating. Neither serde options nor the ordering of Rust enum variants
//! should be able to change this format.
use crate::engine::binio::{
    append_u32, append_u64, read_array, read_bytes, read_u32, read_u64, read_u8,
};
use crate::{
    HistogramBucketSpan, HistogramCount, HistogramResetHint, NativeHistogram, Result, TsinkError,
};

pub(super) fn encoded_len(h: &NativeHistogram) -> usize {
    // Two option tags, sum, schema, threshold, seven lengths, reset hint.
    let fixed = 2 + 8 + 4 + 8 + 7 * 8 + 4;
    let counts = usize::from(h.count.is_some()) + usize::from(h.zero_count.is_some());
    let entries = h.negative_spans.len()
        + h.negative_deltas.len()
        + h.negative_counts.len()
        + h.positive_spans.len()
        + h.positive_deltas.len()
        + h.positive_counts.len()
        + h.custom_values.len();
    fixed + 12 * counts + 8 * entries
}

pub(super) fn encode(h: &NativeHistogram, out: &mut Vec<u8>) {
    fn count(out: &mut Vec<u8>, c: &Option<HistogramCount>) {
        out.push(u8::from(c.is_some()));
        match c {
            None => {}
            Some(HistogramCount::Int(n)) => {
                append_u32(out, 0);
                append_u64(out, *n);
            }
            Some(HistogramCount::Float(f)) => {
                append_u32(out, 1);
                append_u64(out, f.to_bits());
            }
        }
    }
    fn array<T>(out: &mut Vec<u8>, items: &[T], bits: impl Fn(&T) -> u64) {
        append_u64(out, items.len() as u64);
        for item in items {
            append_u64(out, bits(item));
        }
    }
    let span = |s: &HistogramBucketSpan| u64::from(s.offset as u32) | (u64::from(s.length) << 32);
    let start = out.len();
    count(out, &h.count);
    append_u64(out, h.sum.to_bits());
    append_u32(out, h.schema as u32);
    append_u64(out, h.zero_threshold.to_bits());
    count(out, &h.zero_count);
    array(out, &h.negative_spans, span);
    array(out, &h.negative_deltas, |v| *v as u64);
    array(out, &h.negative_counts, |v| v.to_bits());
    array(out, &h.positive_spans, span);
    array(out, &h.positive_deltas, |v| *v as u64);
    array(out, &h.positive_counts, |v| v.to_bits());
    append_u32(
        out,
        match h.reset_hint {
            HistogramResetHint::Unknown => 0,
            HistogramResetHint::Yes => 1,
            HistogramResetHint::No => 2,
            HistogramResetHint::Gauge => 3,
        },
    );
    array(out, &h.custom_values, |v| v.to_bits());
    debug_assert_eq!(out.len() - start, encoded_len(h));
}

pub(super) fn decode(bytes: &[u8]) -> Result<NativeHistogram> {
    fn count(bytes: &[u8], p: &mut usize) -> Result<Option<HistogramCount>> {
        match read_u8(bytes, p)? {
            0 => return Ok(None),
            1 => {}
            _ => {
                return Err(TsinkError::DataCorruption(
                    "invalid histogram count presence tag".into(),
                ))
            }
        }
        let tag = read_u32(bytes, p)?;
        let bits = read_u64(bytes, p)?;
        Ok(Some(match tag {
            0 => HistogramCount::Int(bits),
            1 => HistogramCount::Float(f64::from_bits(bits)),
            _ => {
                return Err(TsinkError::DataCorruption(
                    "invalid histogram count type".into(),
                ))
            }
        }))
    }
    fn array<T>(bytes: &[u8], p: &mut usize, from_bits: impl Fn(u64) -> T) -> Result<Vec<T>> {
        let size = usize::try_from(read_u64(bytes, p)?)
            .ok()
            .and_then(|n| n.checked_mul(8))
            .ok_or_else(|| {
                TsinkError::DataCorruption("histogram array byte length overflow".into())
            })?;
        let (entries, _) = read_bytes(bytes, p, size)?.as_chunks::<8>();
        Ok(entries
            .iter()
            .map(|entry| from_bits(u64::from_le_bytes(*entry)))
            .collect())
    }
    let span = |bits: u64| HistogramBucketSpan {
        offset: bits as i32,
        length: (bits >> 32) as u32,
    };
    let mut p = 0;
    let h = NativeHistogram {
        count: count(bytes, &mut p)?,
        sum: f64::from_bits(read_u64(bytes, &mut p)?),
        schema: i32::from_le_bytes(read_array(bytes, &mut p)?),
        zero_threshold: f64::from_bits(read_u64(bytes, &mut p)?),
        zero_count: count(bytes, &mut p)?,
        negative_spans: array(bytes, &mut p, span)?,
        negative_deltas: array(bytes, &mut p, |bits| bits as i64)?,
        negative_counts: array(bytes, &mut p, f64::from_bits)?,
        positive_spans: array(bytes, &mut p, span)?,
        positive_deltas: array(bytes, &mut p, |bits| bits as i64)?,
        positive_counts: array(bytes, &mut p, f64::from_bits)?,
        reset_hint: match read_u32(bytes, &mut p)? {
            0 => HistogramResetHint::Unknown,
            1 => HistogramResetHint::Yes,
            2 => HistogramResetHint::No,
            3 => HistogramResetHint::Gauge,
            _ => {
                return Err(TsinkError::DataCorruption(
                    "invalid histogram reset hint".into(),
                ))
            }
        },
        custom_values: array(bytes, &mut p, f64::from_bits)?,
    };
    if p != bytes.len() {
        return Err(TsinkError::DataCorruption(
            "trailing histogram bytes".into(),
        ));
    }
    Ok(h)
}
