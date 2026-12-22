use super::{decode_values_f64_xor, decode_values_f64_xor_range, encode_values_f64_xor, Encoder};
use crate::engine::chunk::{ChunkPoint, TimestampCodecId, ValueCodecId, ValueLane};
use crate::{
    DataPoint, HistogramBucketSpan, HistogramCount, HistogramResetHint, NativeHistogram,
    TsinkError, Value,
};

fn chunk_points(ts: &[i64], values: Vec<Value>) -> Vec<ChunkPoint> {
    ts.iter()
        .copied()
        .zip(values)
        .map(|(ts, value)| ChunkPoint { ts, value })
        .collect()
}

fn sample_histogram() -> NativeHistogram {
    NativeHistogram {
        count: Some(HistogramCount::Int(42)),
        sum: 17.5,
        schema: 1,
        zero_threshold: 0.001,
        zero_count: Some(HistogramCount::Int(7)),
        negative_spans: vec![HistogramBucketSpan {
            offset: -1,
            length: 1,
        }],
        negative_deltas: vec![2],
        negative_counts: vec![],
        positive_spans: vec![HistogramBucketSpan {
            offset: 0,
            length: 2,
        }],
        positive_deltas: vec![3, 1],
        positive_counts: vec![],
        reset_hint: HistogramResetHint::No,
        custom_values: vec![0.25, 0.5],
    }
}

#[test]
fn chooses_fixed_step_for_regular_timestamps() {
    let timestamps = (0..64).map(|idx| 1_000 + idx * 10).collect::<Vec<_>>();
    let values = (0..64)
        .map(|idx| Value::I64(idx as i64))
        .collect::<Vec<_>>();
    let points = chunk_points(&timestamps, values);

    let encoded = Encoder::encode_chunk_points(&points, ValueLane::Numeric).unwrap();
    assert_eq!(encoded.ts_codec, TimestampCodecId::FixedStepRle);
}

#[test]
fn chooses_constant_codec_for_constant_values() {
    let points = chunk_points(
        &[1, 2, 3, 4],
        vec![Value::I64(7), Value::I64(7), Value::I64(7), Value::I64(7)],
    );

    let encoded = Encoder::encode_chunk_points(&points, ValueLane::Numeric).unwrap();
    assert_eq!(encoded.value_codec, ValueCodecId::ConstantRle);
}

#[test]
fn roundtrip_f64_values() {
    let points = vec![
        DataPoint::new(1, 1.25),
        DataPoint::new(3, 1.75),
        DataPoint::new(5, 2.5),
        DataPoint::new(8, -0.25),
    ];

    let encoded = Encoder::encode(&points).unwrap();
    let decoded = Encoder::decode(&encoded).unwrap();
    assert_eq!(decoded, points);
}

#[test]
fn gorilla_f64_bitpacking_reduces_payload_for_smooth_series() {
    let mut bits = 1_000.0f64.to_bits();
    let values = (0..256)
        .map(|idx| {
            if idx > 0 {
                bits = bits.wrapping_add(1);
            }
            Value::F64(f64::from_bits(bits))
        })
        .collect::<Vec<_>>();
    let timestamps = (0..256).map(|idx| idx as i64).collect::<Vec<_>>();
    let points = chunk_points(&timestamps, values);

    let payload = encode_values_f64_xor(&points).unwrap();
    assert!(
        payload.len() < points.len().saturating_mul(8),
        "expected Gorilla bitpacking to beat raw 8-byte/value XOR, got {} bytes for {} values",
        payload.len(),
        points.len()
    );

    let decoded = decode_values_f64_xor(&payload, points.len()).unwrap();
    let expected = points
        .iter()
        .map(|point| point.value.clone())
        .collect::<Vec<_>>();
    assert_eq!(decoded, expected);
}

#[test]
fn gorilla_f64_range_decode_matches_full_decode_slice() {
    let values = (0..128)
        .map(|idx| Value::F64(1_000.0 + (idx as f64) * 0.25))
        .collect::<Vec<_>>();
    let timestamps = (0..128).map(|idx| idx as i64).collect::<Vec<_>>();
    let points = chunk_points(&timestamps, values);

    let payload = encode_values_f64_xor(&points).unwrap();
    let full = decode_values_f64_xor(&payload, points.len()).unwrap();
    let start = 11usize;
    let end = 97usize;
    let ranged = decode_values_f64_xor_range(&payload, points.len(), start, end).unwrap();

    assert_eq!(ranged, full[start..end].to_vec());
}

#[test]
fn roundtrip_i64_values() {
    let points = vec![
        DataPoint::new(10, Value::I64(-5)),
        DataPoint::new(11, Value::I64(-4)),
        DataPoint::new(17, Value::I64(2)),
        DataPoint::new(18, Value::I64(2)),
    ];

    let encoded = Encoder::encode(&points).unwrap();
    let decoded = Encoder::decode(&encoded).unwrap();
    assert_eq!(decoded, points);
}

#[test]
fn roundtrip_u64_values() {
    let points = vec![
        DataPoint::new(100, Value::U64(1000)),
        DataPoint::new(102, Value::U64(900)),
        DataPoint::new(103, Value::U64(1900)),
        DataPoint::new(108, Value::U64(1900)),
    ];

    let encoded = Encoder::encode(&points).unwrap();
    let decoded = Encoder::decode(&encoded).unwrap();
    assert_eq!(decoded, points);
}

#[test]
fn roundtrip_u64_values_with_large_deltas() {
    let points = vec![
        DataPoint::new(1, Value::U64(0)),
        DataPoint::new(2, Value::U64(u64::MAX)),
        DataPoint::new(3, Value::U64(0)),
        DataPoint::new(4, Value::U64(1u64 << 63)),
        DataPoint::new(5, Value::U64(0)),
    ];

    let encoded = Encoder::encode(&points).unwrap();
    assert_eq!(encoded.value_codec, ValueCodecId::DeltaVarintU64);

    let decoded = Encoder::decode(&encoded).unwrap();
    assert_eq!(decoded, points);
}

#[test]
fn roundtrip_bool_values() {
    let points = vec![
        DataPoint::new(1, Value::Bool(true)),
        DataPoint::new(2, Value::Bool(false)),
        DataPoint::new(3, Value::Bool(true)),
        DataPoint::new(4, Value::Bool(false)),
        DataPoint::new(5, Value::Bool(true)),
    ];

    let encoded = Encoder::encode(&points).unwrap();
    let decoded = Encoder::decode(&encoded).unwrap();
    assert_eq!(decoded, points);
}

#[test]
fn roundtrip_blob_values() {
    let points = vec![
        DataPoint::new(1, Value::Bytes(b"abc".to_vec())),
        DataPoint::new(2, Value::String("xyz".to_string())),
        DataPoint::new(3, Value::Bytes(vec![0, 1, 2, 3])),
        DataPoint::new(4, Value::String("longer-payload".to_string())),
    ];

    let encoded = Encoder::encode(&points).unwrap();
    assert_eq!(encoded.value_codec, ValueCodecId::LengthPrefixed);

    let decoded = Encoder::decode(&encoded).unwrap();
    assert_eq!(decoded, points);
}

#[test]
fn roundtrip_histogram_values() {
    let histogram = sample_histogram();
    let points = vec![
        DataPoint::new(1, Value::from(histogram.clone())),
        DataPoint::new(2, Value::from(histogram.clone())),
    ];

    let encoded = Encoder::encode(&points).unwrap();
    assert_eq!(encoded.lane, ValueLane::Blob);

    let decoded = Encoder::decode(&encoded).unwrap();
    assert_eq!(decoded, points);
}

#[test]
fn rejects_timestamp_delta_overflow() {
    let points = vec![
        DataPoint::new(i64::MIN, Value::I64(1)),
        DataPoint::new(i64::MAX, Value::I64(2)),
    ];

    let err = super::timestamps::encode_timestamps_delta_varint(&points).unwrap_err();
    assert!(matches!(err, TsinkError::Codec(_)));
    let encoded = Encoder::encode(&points).unwrap();
    assert_eq!(encoded.ts_codec, TimestampCodecId::RawI64);
    assert_eq!(Encoder::decode(&encoded).unwrap(), points);
}

#[test]
fn falls_back_to_delta_varint_when_delta_of_delta_overflows() {
    let points = vec![
        DataPoint::new(0, Value::I64(1)),
        DataPoint::new(i64::MAX, Value::I64(2)),
        DataPoint::new(-1, Value::I64(3)),
    ];

    let encoded = Encoder::encode(&points).unwrap();
    assert_eq!(encoded.ts_codec, TimestampCodecId::DeltaVarint);

    let decoded = Encoder::decode(&encoded).unwrap();
    assert_eq!(decoded, points);
}

#[test]
fn rejects_i64_delta_overflow() {
    let points = vec![
        DataPoint::new(1, Value::I64(i64::MIN)),
        DataPoint::new(2, Value::I64(i64::MAX)),
    ];

    let err = super::values::encode_values_i64_delta(&points).unwrap_err();
    assert!(matches!(err, TsinkError::Codec(_)));
    let encoded = Encoder::encode(&points).unwrap();
    assert_eq!(encoded.value_codec, ValueCodecId::RawI64);
    assert_eq!(Encoder::decode(&encoded).unwrap(), points);
}

#[test]
fn histogram_encoding_is_stable_and_rejects_damaged_lengths_and_tags() {
    use super::histogram::{decode, encode};
    // Pin the field order and tag widths independently of the decoder.
    let expected: &[u8] = &[
        1, 0, 0, 0, 0, 42, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 128, 49, 64, 1, 0, 0, 0, 252, 169,
        241, 210, 77, 98, 80, 63, 1, 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0,
        255, 255, 255, 255, 1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 3, 0,
        0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 2, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 208, 63, 0, 0, 0, 0, 0, 0, 224, 63,
    ];
    let h = sample_histogram();
    let mut out = Vec::new();
    encode(&h, &mut out);
    assert_eq!(out, expected);
    assert_eq!(decode(expected).unwrap(), h);
    for end in 0..expected.len() {
        assert!(decode(&expected[..end]).is_err(), "truncated at {end}");
    }
    out.push(0);
    assert!(decode(&out).is_err());
    for (at, n) in [
        (0, 1),
        (1, 4),
        (33, 1),
        (34, 4),
        (46, 8),
        (134, 4),
        (138, 8),
    ] {
        let mut bad = expected.to_vec();
        bad[at..at + n].fill(0xff);
        assert!(decode(&bad).is_err(), "invalid field at {at}");
    }
}

#[test]
fn histogram_round_trips_bit_patterns() {
    use super::histogram::{decode, encode};
    let mut h = sample_histogram();
    h.count = None;
    h.zero_count = Some(HistogramCount::Float(-0.0));
    h.schema = i32::MIN;
    h.negative_counts = vec![f64::from_bits(0xfff8_0000_0000_0011), f64::NEG_INFINITY];
    h.positive_counts = vec![f64::from_bits(1)];
    h.positive_deltas = vec![i64::MIN, i64::MAX];
    h.reset_hint = HistogramResetHint::Gauge;
    let mut out = Vec::new();
    encode(&h, &mut out);
    assert!(Value::from(h)
        .storage_cmp(&Value::from(decode(&out).unwrap()))
        .is_eq());
}

#[test]
fn indexed_timestamp_blocks_match_full_reads_across_the_signed_range() {
    use super::timestamps::{build_timestamp_search_index, decode_timestamps};
    let cases: Vec<_> = vec![
        (
            TimestampCodecId::FixedStepRle,
            (0..200)
                .map(|i| -9_000_000_000_000_000_000i128 + i * 90_000_000_000_000_000)
                .map(|t| t as i64)
                .collect::<Vec<_>>(),
        ),
        (
            TimestampCodecId::RawI64,
            (0..200)
                .map(|i| {
                    if i < 130 {
                        i64::MIN + 1 + i
                    } else {
                        i64::MAX - 200 + i
                    }
                })
                .collect(),
        ),
        (
            TimestampCodecId::DeltaVarint,
            (0..200).map(|i| i / 7).collect(),
        ),
        (
            TimestampCodecId::DeltaOfDeltaVarint,
            (0..200).map(|i| i * 20_000_000 + i / 7).collect(),
        ),
    ];
    for (codec, times) in cases {
        let points = chunk_points(&times, vec![Value::Bool(true); times.len()]);
        let encoded = Encoder::encode_chunk_points(&points, ValueLane::Numeric).unwrap();
        assert_eq!(encoded.ts_codec, codec);
        let payload = Encoder::timestamp_payload_from_chunk_payload(&encoded.payload).unwrap();
        assert_eq!(
            decode_timestamps(codec, payload, times.len()).unwrap(),
            times
        );
        let idx = build_timestamp_search_index(codec, times.len(), payload).unwrap();
        for ceiling in times.iter().copied().chain([i64::MIN, -1, 0, 1, i64::MAX]) {
            let expected = times.iter().rposition(|ts| *ts <= ceiling);
            let found = idx.candidate_block_for_ceiling(times.len(), ceiling);
            assert_eq!(found, expected.map(|n| n / 64), "{codec:?} at {ceiling}");
            if let Some(block) = found {
                let start = block * 64;
                assert_eq!(
                    idx.decode_block(times.len(), payload, block).unwrap(),
                    times[start..times.len().min(start + 64)]
                );
            }
        }
        assert!(idx.decode_block(times.len(), payload, usize::MAX).is_err());
        for len in 0..payload.len() {
            assert!(decode_timestamps(codec, &payload[..len], times.len()).is_err());
            assert!(build_timestamp_search_index(codec, times.len(), &payload[..len]).is_err());
        }
    }
}

#[test]
fn value_and_timestamp_codecs_reject_invalid_bitstreams() {
    use super::{decode_uvarint, decode_values_in_index_range, timestamps::decode_timestamps};
    use ValueCodecId::*;
    for varint in [
        &[128, 0][..],
        &[255; 10],
        &[255, 255, 255, 255, 255, 255, 255, 255, 255, 2],
    ] {
        assert!(decode_uvarint(varint, &mut 0).is_err());
    }
    for (lane, codec, payload, n) in [
        (ValueLane::Numeric, ConstantRle, &[4, 2][..], 2),
        (ValueLane::Numeric, BoolBitpack, &[128], 2),
        (ValueLane::Blob, BoolBitpack, &[1], 2),
        (ValueLane::Blob, ConstantRle, &[4, 1], 1),
        (ValueLane::Numeric, LengthPrefixed, &[5, 0], 1),
        (ValueLane::Blob, LengthPrefixed, &[5, 0, 7, 0], 2),
        (ValueLane::Blob, LengthPrefixed, &[6, 1, 255], 1),
        (ValueLane::Numeric, RawI64, &[0; 9], 1),
        (ValueLane::Numeric, ConstantRle, &[4, 1], usize::MAX),
    ] {
        assert!(
            decode_values_in_index_range(codec, lane, payload, n, 0, n).is_err(),
            "{codec:?}"
        );
    }
    let mut overflow = i64::MAX.to_le_bytes().to_vec();
    overflow.push(2); // +1 as a ZigZag varint
    assert!(
        decode_values_in_index_range(DeltaVarintI64, ValueLane::Numeric, &overflow, 2, 0, 2)
            .is_err()
    );
    assert!(decode_timestamps(TimestampCodecId::DeltaVarint, &overflow, 2).is_err());
    assert!(decode_timestamps(TimestampCodecId::DeltaOfDeltaVarint, &overflow, 1).is_err());
    assert!(decode_timestamps(TimestampCodecId::FixedStepRle, &[0; 16], usize::MAX).is_err());
    // A constant blob of 2 KiB would otherwise expand to almost 128 MiB.
    let mut bomb = vec![5, 0x80, 0x10];
    bomb.resize(2051, 0);
    assert!(decode_values_in_index_range(
        ConstantRle,
        ValueLane::Blob,
        &bomb,
        u16::MAX as usize,
        0,
        1
    )
    .is_err());
}
