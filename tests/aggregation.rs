use tsink::{Aggregation::*, DataPoint, Database, Result, TsinkError, Value};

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
            DataPoint::new(i64::MIN, 5_u64),
            DataPoint::new(i64::MAX - 1, 8_u64)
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
    assert!(db
        .query("infinite")
        .aggregate(Mean)?
        .unwrap()
        .value
        .as_f64()
        .unwrap()
        .is_nan());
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
