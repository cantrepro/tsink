//! Range endpoints, partition boundaries and pagination in database ticks.

use std::time::Duration;
use tempfile::tempdir;
use tsink::{Config, DataPoint, Database, Result, Row, TimestampPrecision, TsinkError};

#[test]
fn ranges_can_be_empty_without_being_invalid() -> Result<()> {
    let db = Database::in_memory()?;
    assert!(db.query("level").range(1..100).collect()?.is_empty());
    db.insert("level", 100, 1.0)?;
    assert!(db.query("level").range(1..100).collect()?.is_empty());
    assert!(db.query("level").range(101..200).latest()?.is_none());
    for (start, end) in [(100, 100), (101, 100)] {
        assert!(matches!(
            db.query("level").range(start..end).collect(),
            Err(TsinkError::InvalidTimeRange { .. })
        ));
    }
    db.close()
}

#[test]
fn adjacent_ranges_partition_the_results() -> Result<()> {
    let db = Database::in_memory()?;
    let points = [100_i64, 200, 300].map(|t| DataPoint::new(t, t));
    db.insert_batch(&points.clone().map(|point| Row::new("level", point)))?;
    for (range, expected) in [
        (100..200, &points[..1]),
        (200..301, &points[1..]),
        (200..201, &points[1..2]),
        (201..299, &points[0..0]),
    ] {
        let query = db.query("level").range(range);
        assert_eq!(query.clone().collect()?, expected);
        assert_eq!(query.iter()?.collect::<Result<Vec<_>>>()?, expected);
    }
    db.close()
}

#[test]
fn open_ended_queries_reach_both_timestamp_extremes() -> Result<()> {
    let dir = tempdir()?;
    let db = Database::open(dir.path())?;
    let points = [i64::MIN + 1, 1, i64::MAX - 1].map(|t| DataPoint::new(t, t));
    for point in &points {
        db.insert("level", point.timestamp, point.value.clone())?;
    }
    db.close()?;
    let db = Database::open(dir.path())?;
    let query = db.query("level");
    assert_eq!(query.clone().collect()?, points);
    assert_eq!(
        query.clone().range(i64::MIN..i64::MIN + 2).collect()?,
        points[..1]
    );
    assert_eq!(query.range(i64::MAX - 2..i64::MAX).collect()?, points[2..]);
    db.close()
}

#[test]
fn a_millisecond_reading_spans_one_tick() -> Result<()> {
    let dir = tempdir()?;
    let config = Config::new().with_timestamp_precision(TimestampPrecision::Milliseconds);
    let db = config.clone().open(dir.path())?;
    let t = 1_700_000_000_000;
    let point = DataPoint::new(t, 42.0);
    db.insert_batch(&[Row::new("cpu", point.clone())])?;
    assert_eq!(
        db.query("cpu").range(t..t + 1).latest()?,
        Some(point.clone())
    );
    db.close()?;
    let db = config.open(dir.path())?;
    assert_eq!(db.query("cpu").range(t..t + 1).collect()?, [point]);
    db.close()
}

#[test]
fn reads_cross_active_and_persisted_partitions() -> Result<()> {
    let dir = tempdir()?;
    let db = Config::new()
        .with_partition_duration(Duration::from_millis(100))
        .with_max_active_partition_heads_per_series(2)
        .with_timestamp_precision(TimestampPrecision::Milliseconds)
        .open(dir.path())?;
    let mut expected = Vec::new();
    for i in 0..50_i64 {
        let t = i * 100;
        db.insert("voltage", t, i)?;
        expected.push(DataPoint::new(t, i));
        if i == 24 {
            db.flush()?;
        }
    }
    assert_eq!(db.query("voltage").collect()?, expected);
    assert_eq!(
        db.query("voltage").range(2400..2600).collect()?,
        expected[24..26]
    );
    db.close()
}

#[test]
fn large_offsets_end_the_query_without_wrapping() -> Result<()> {
    let dir = tempdir()?;
    let db = Database::open(dir.path())?;
    let rows: Vec<_> = (0..200_i64)
        .map(|i| Row::new(format!("metric_{}", i % 10), DataPoint::new(i * 1000, i)))
        .collect();
    db.insert_batch(&rows)?;
    db.flush()?;
    let query = db.query("metric_0").range(i64::MIN..i64::MAX);
    assert_eq!(query.clone().collect()?.len(), 20);
    assert_eq!(
        query.clone().offset(19).collect()?,
        [DataPoint::new(190_000, 190_i64)]
    );
    assert!(query.clone().offset(usize::MAX).collect()?.is_empty());
    assert!(query.offset(usize::MAX).iter()?.next().is_none());
    db.close()
}
