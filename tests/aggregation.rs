use tsink::{Aggregation::*, DataPoint, Database, Result, TsinkError, Value};

#[test]
fn mixed_bytes_and_strings_use_storage_order_for_extrema() -> Result<()> {
    let db = Database::in_memory()?;
    // Bytes precede strings, even if the bytes are invalid UTF-8.
    let bytes = vec![0xff_u8];
    db.insert("events", 1, "a")?;
    db.insert("events", 2, bytes.clone())?;
    db.insert("events", 11, bytes.clone())?;
    db.insert("events", 11, "a")?;
    let query = db.query("events").range(0..20);
    assert_eq!(
        query.clone().aggregate(Min)?,
        Some(DataPoint::new(2, bytes.clone()))
    );
    assert_eq!(query.clone().aggregate(Max)?, Some(DataPoint::new(1, "a")));
    assert_eq!(
        query.clone().downsample(10, Min)?,
        [DataPoint::new(0, bytes.clone()), DataPoint::new(10, bytes)]
    );
    assert_eq!(
        query.downsample(10, Max)?,
        [DataPoint::new(0, "a"), DataPoint::new(10, "a")]
    );
    db.close()
}

#[test]
fn float_sums_round_once_per_range_or_window() -> Result<()> {
    let db = Database::in_memory()?;
    let tiny = f64::from_bits(1);
    let cases = [
        ([1e16, 1.0, -1e16], 1.0),
        ([f64::MAX, f64::MAX, -f64::MAX], f64::MAX),
        ([f64::MAX, tiny, -f64::MAX], tiny),
        ([1.0, f64::EPSILON / 2.0, tiny], 1.0_f64.next_up()),
        ([1.0, f64::EPSILON / 2.0, 0.0], 1.0),
        ([f64::MAX; 3], f64::INFINITY),
        ([-f64::MAX; 3], f64::NEG_INFINITY),
        ([f64::MAX, f64::MAX, f64::NEG_INFINITY], f64::NEG_INFINITY),
        ([f64::NAN, 1.0, 2.0], 3.0),
        ([-0.0; 3], -0.0),
    ];
    let mut expected = Vec::new();
    for (i, (values, sum)) in cases.into_iter().enumerate() {
        let start = i as i64 * 3;
        for (j, value) in values.into_iter().enumerate() {
            db.insert("floats", start + j as i64, value)?;
        }
        let point = db
            .query("floats")
            .range(start..start + 3)
            .aggregate(Sum)?
            .unwrap();
        assert_eq!(point.timestamp, start + 2);
        assert_eq!(
            point.value_as_f64().unwrap().to_bits(),
            sum.to_bits(),
            "{values:?}"
        );
        expected.push(DataPoint::new(start, sum));
    }
    assert_eq!(
        db.query("floats")
            .range(0..cases.len() as i64 * 3)
            .downsample(3, Sum)?,
        expected
    );
    db.close()
}

#[test]
fn integer_reductions_are_exact_or_fail_explicitly() -> Result<()> {
    let db = Database::in_memory()?;
    db.insert("signed", 1, i64::MAX)?;
    db.insert("signed", 2, 1_i64)?;
    db.insert("signed", 3, -1_i64)?;
    db.insert("unsigned", 1, u64::MAX)?;
    db.insert("unsigned", 2, 1_u64)?;
    let signed = db.query("signed");
    assert!(matches!(
        signed.clone().range(0..3).aggregate(Sum),
        Err(TsinkError::AggregationOverflow { aggregation: Sum })
    ));
    assert!(matches!(
        signed.clone().aggregate(Range),
        Err(TsinkError::AggregationOverflow { aggregation: Range })
    ));
    assert!(matches!(
        db.query("unsigned").aggregate(Sum),
        Err(TsinkError::AggregationOverflow { aggregation: Sum })
    ));
    assert!(matches!(
        db.query("unsigned").range(0..3).downsample(4, Sum),
        Err(TsinkError::AggregationOverflow { aggregation: Sum })
    ));
    // Intermediate overflow in the original type does not invalidate the final sum.
    assert_eq!(
        signed.clone().aggregate(Sum)?,
        Some(DataPoint::new(3, i64::MAX))
    );
    assert!(matches!(
        signed.clone().aggregate(Mean),
        Err(TsinkError::UnsupportedAggregation { .. })
    ));
    assert_eq!(signed.aggregate(Max)?, Some(DataPoint::new(1, i64::MAX)));
    db.close()
}

#[test]
fn unbounded_windows_use_the_epoch_and_keep_negative_ticks() -> Result<()> {
    let db = tsink::Config::new()
        .with_timestamp_precision(tsink::TimestampPrecision::Seconds)
        .in_memory()?;
    for (name, ticks, width, expected) in [
        ("two", vec![1, 2], 10, vec![(0, 2)]),
        ("minute", vec![51, 52], 60, vec![(0, 2)]),
        (
            "negative",
            vec![-11, -10, -1, 0, 9, 10],
            10,
            vec![(-20, 1), (-10, 2), (0, 2), (10, 1)],
        ),
        ("edge", vec![i64::MIN + 1], 10, vec![(i64::MIN + 1, 1)]),
        (
            "wide",
            vec![i64::MIN + 1, i64::MAX - 1],
            i64::MAX,
            vec![(-9223372036854775807, 1), (0, 1)],
        ),
    ] {
        for t in ticks {
            db.insert(name, t, t)?;
        }
        let expected = expected
            .into_iter()
            .map(|(t, n): (i64, u64)| DataPoint::new(t, n))
            .collect::<Vec<_>>();
        let q = db.query(name);
        assert_eq!(q.clone().downsample(width, Count)?, expected, "{name}");
        assert_eq!(
            q.range(i64::MIN..i64::MAX).downsample(width, Count)?,
            expected
        );
    }
    for t in [4, 5, 14, 15, 24, 25, 29, 30] {
        db.insert("bounded", t, t)?;
    }
    assert_eq!(
        db.query("bounded").range(5..30).downsample(10, Count)?,
        [5, 15, 25].map(|t| DataPoint::new(t, 2_u64))
    );
    assert!(db.query("missing").downsample(10, Count)?.is_empty());
    for invalid in [0, -1] {
        assert!(matches!(
            db.query("missing").downsample(invalid, Count),
            Err(TsinkError::InvalidConfiguration(_))
        ));
    }
    db.close()
}

#[test]
fn sparse_windows_keep_the_query_origin_and_skip_empty_intervals() -> Result<()> {
    let db = Database::in_memory()?;
    for ts in [-6_i64, -5, -3, 0, 1, 6, 7] {
        db.insert("reading", ts, ts)?;
    }
    let q = db.query("reading").range(-5..7);
    // [-5, -2), [-2, 1), [1, 4), [4, 7)
    assert_eq!(
        q.clone().downsample(3, Sum)?,
        [
            DataPoint::new(-5, -8_i64),
            DataPoint::new(-2, 0_i64),
            DataPoint::new(1, 1_i64),
            DataPoint::new(4, 6_i64)
        ]
    );
    assert_eq!(
        q.clone().offset(1).limit(2).downsample(3, Count)?,
        [DataPoint::new(-2, 1_u64), DataPoint::new(1, 1_u64)]
    );
    assert_eq!(
        q.range(-5..6).downsample(3, Last)?,
        [
            DataPoint::new(-5, -3_i64),
            DataPoint::new(-2, 0_i64),
            DataPoint::new(1, 1_i64)
        ]
    );
    db.insert("extreme", i64::MIN + 1, 5_u64)?;
    db.insert("extreme", i64::MAX - 1, 8_u64)?;
    assert_eq!(
        db.query("extreme").downsample(i64::MAX, Sum)?,
        [
            DataPoint::new(i64::MIN + 1, 5_u64),
            DataPoint::new(0, 8_u64)
        ]
    );
    db.close()
}

#[test]
fn empty_nan_infinite_and_finite_extremes_are_distinct() -> Result<()> {
    let db = Database::in_memory()?;
    assert!(db.query("absent").aggregate(Count)?.is_none());
    db.insert("nan", 0, f64::NAN)?;
    db.insert("nan", 5, 42.0)?;
    let q = db.query("nan").range(0..2);
    assert_eq!(q.clone().aggregate(Count)?, Some(DataPoint::new(0, 0_u64)));
    assert_eq!(q.clone().aggregate(Sum)?, None);
    assert!(q
        .aggregate(First)?
        .unwrap()
        .value
        .as_f64()
        .unwrap()
        .is_nan());
    assert_eq!(
        db.query("nan").range(0..10).limit(1).downsample(2, Sum)?,
        [DataPoint::new(4, 42.0)]
    );
    for value in [f64::NEG_INFINITY, f64::INFINITY] {
        db.insert("infinite", 1, value)?;
    }
    for op in [Sum, Mean, Variance, StdDev] {
        assert!(db
            .query("infinite")
            .aggregate(op)?
            .unwrap()
            .value_as_f64()
            .unwrap()
            .is_nan());
    }
    for (i, x) in [f64::MAX, f64::MAX, -f64::MAX].into_iter().enumerate() {
        db.insert("finite", i as i64, x)?;
    }
    assert_eq!(
        db.query("finite")
            .range(0..2)
            .aggregate(Mean)?
            .unwrap()
            .value,
        Value::F64(f64::MAX)
    );
    assert_eq!(
        db.query("finite")
            .range(1..3)
            .aggregate(Mean)?
            .unwrap()
            .value,
        Value::F64(0.0)
    );
    assert_eq!(
        db.query("finite")
            .range(0..2)
            .aggregate(Median)?
            .unwrap()
            .value,
        Value::F64(f64::MAX)
    );
    db.close()
}

#[test]
fn variance_retains_small_differences_between_large_counters() -> Result<()> {
    let db = Database::in_memory()?;
    let n = 1_i64 << 52;
    for (ts, value) in [(1, n), (2, n + 1), (11, n + 1), (12, n)] {
        db.insert("meter", ts, value)?;
    }
    for (op, expected) in [(Variance, 0.25), (StdDev, 0.5)] {
        let query = db.query("meter");
        for start in [0, 10] {
            assert_eq!(
                query.clone().range(start..start + 10).aggregate(op)?,
                Some(DataPoint::new(start + 2, expected))
            );
        }
        assert_eq!(
            query.range(0..20).downsample(10, op)?,
            [DataPoint::new(0, expected), DataPoint::new(10, expected)]
        );
    }

    // Each step after the first is smaller than the mean's unit of
    // precision. The correction must survive beyond a single update.
    for i in 0..256 {
        db.insert("long", i, n + i % 2)?;
    }
    let variance = db
        .query("long")
        .aggregate(Variance)?
        .unwrap()
        .value_as_f64()
        .unwrap();
    assert!((variance - 0.25).abs() < 1e-14, "{variance}");
    db.close()
}

#[test]
fn means_retain_the_small_remainder_after_cancellation() -> Result<()> {
    let db = Database::in_memory()?;
    let n = 1_i64 << 53;
    for (ts, x) in [(1, n), (2, 1 - n), (11, 1 - n), (12, n)] {
        db.insert("signed", ts, x)?;
        db.insert("float", ts, x as f64)?;
    }
    for name in ["signed", "float"] {
        let query = db.query(name);
        for start in [0, 10] {
            assert_eq!(
                query.clone().range(start..start + 10).aggregate(Mean)?,
                Some(DataPoint::new(start + 2, 0.5))
            );
        }
        assert_eq!(
            query.range(0..20).downsample(10, Mean)?,
            [DataPoint::new(0, 0.5), DataPoint::new(10, 0.5)]
        );
    }
    for (ts, value) in [n, 1, -n].into_iter().enumerate() {
        db.insert("third", ts as i64, value)?;
    }
    assert_eq!(
        db.query("third").aggregate(Mean)?.unwrap().value,
        Value::F64(1.0 / 3.0)
    );
    // A single floating-point compensation term loses the -3 when both
    // the running sum and the compensation undergo cancellation.
    for (i, x) in [f64::MAX, 1e32, -3.0, -f64::MAX, -1e32]
        .into_iter()
        .enumerate()
    {
        db.insert("scales", i as i64, x)?;
    }
    assert_eq!(
        db.query("scales").aggregate(Mean)?.unwrap().value,
        Value::F64(-0.6)
    );
    db.close()
}

#[test]
fn mean_stays_finite_when_the_sum_does_not_fit() -> Result<()> {
    let db = Database::in_memory()?;
    for i in 0..128 {
        db.insert("large", i, f64::MAX)?;
        db.insert("small", i, f64::from_bits(1))?;
        db.insert("unsigned", i, 1_u64 << 63)?;
        db.insert("signed", i, (1_i64 << 53) - 1)?;
    }
    for (name, expected) in [
        ("large", f64::MAX),
        ("small", f64::from_bits(1)),
        ("unsigned", (1_u64 << 63) as f64),
        ("signed", ((1_i64 << 53) - 1) as f64),
    ] {
        // An odd count exposes rounding the total before dividing it.
        for len in [5, 128] {
            assert_eq!(
                db.query(name).range(0..len).aggregate(Mean)?.unwrap().value,
                Value::F64(expected)
            );
        }
    }
    db.insert("tiny", 1, f64::MAX)?;
    db.insert("tiny", 2, -f64::MAX)?;
    db.insert("tiny", 3, f64::from_bits(2))?;
    assert_eq!(
        db.query("tiny").aggregate(Mean)?.unwrap().value,
        Value::F64(f64::from_bits(1))
    );
    db.close()
}

#[test]
fn moments_preserve_representable_results_at_extreme_scales() -> Result<()> {
    let db = Database::in_memory()?;
    let tiny = f64::from_bits(1);
    for (i, magnitude) in [1e154, 1e-200, f64::MAX, tiny.sqrt(), tiny, 0.0]
        .into_iter()
        .enumerate()
    {
        let start = 2 * i as i64;
        db.insert("swing", start, magnitude)?;
        db.insert("swing", start + 1, -magnitude)?;
        let range = db.query("swing").range(start..start + 2);
        for (op, value) in [(StdDev, magnitude), (Variance, magnitude * magnitude)] {
            assert_eq!(
                range.clone().aggregate(op)?,
                Some(DataPoint::new(start + 1, value)),
                "{op:?} with magnitude {magnitude:e}"
            );
            assert_eq!(
                range.clone().downsample(2, op)?,
                [DataPoint::new(start, value)]
            );
        }
    }
    // Force a change of scale after a nonzero running mean and variance.
    for (i, x) in [-1.0, 3.0, 5.0, 9.0].into_iter().enumerate() {
        db.insert("growing", i as i64, x)?;
    }
    assert_eq!(
        db.query("growing").aggregate(Variance)?,
        Some(DataPoint::new(3, 13.0))
    );
    db.close()
}

#[test]
fn repeated_samples_preserve_the_variance_overflow_boundary() -> Result<()> {
    let db = Database::in_memory()?;
    // Equal-sized groups have a standard deviation of half their separation,
    // including when shifted away from zero.
    let limit = f64::MAX.sqrt();
    for (metric, a, b, op) in [
        ("deviation", f64::MAX, -f64::MAX, StdDev),
        ("variance", limit, -limit, Variance),
        ("shifted", 0.0, 2.0 * limit, Variance),
    ] {
        for t in 0..20 {
            db.insert(metric, t, if t < 10 { a } else { b })?;
        }
        let actual = db
            .query(metric)
            .aggregate(op)?
            .unwrap()
            .value_as_f64()
            .unwrap();
        assert!(
            (actual / f64::MAX - 1.0).abs() < 1e-14,
            "{metric}: {actual}"
        );
    }
    let above = limit.next_up();
    for t in 0..12 {
        db.insert("overflow", t, if t < 6 { above } else { -above })?;
    }
    assert_eq!(
        db.query("overflow").aggregate(Variance)?,
        Some(DataPoint::new(11, f64::INFINITY))
    );
    db.close()
}
