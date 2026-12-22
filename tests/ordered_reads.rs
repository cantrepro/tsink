//! Ordering is a property of the samples, independent of their physical source.
use tempfile::tempdir;
use tsink::{Aggregation, Config, DataPoint, Database, MetricSeries, Result, Row, SeriesSelection};

#[test]
fn an_iterator_keeps_one_view_across_insert_delete_flush_and_close() -> Result<()> {
    let temp = tempdir()?;
    let db = Config::new().with_chunk_points(2).open(temp.path())?;
    for ts in [2, 1, 4, 3] {
        db.insert("level", ts, ts)?;
    }
    db.flush()?;
    db.insert("level", 5, 5_i64)?;
    let mut points = db.query("level").iter()?;
    assert_eq!(
        points.next().transpose()?.unwrap(),
        DataPoint::new(1, 1_i64)
    );
    let writer = db.clone();
    std::thread::spawn(move || -> Result<()> {
        writer.insert("level", 6, 6_i64)?;
        writer.delete(&SeriesSelection::new().with_metric("level").with_range(2..6))?;
        writer.flush()?;
        writer.close()
    })
    .join()
    .unwrap()?;

    let reopened = Database::open(temp.path())?;
    assert_eq!(
        reopened.query("level").collect()?,
        [DataPoint::new(1, 1_i64), DataPoint::new(6, 6_i64)]
    );
    assert_eq!(
        points.collect::<Result<Vec<_>>>()?,
        (2_i64..=5)
            .map(|n| DataPoint::new(n, n))
            .collect::<Vec<_>>()
    );
    reopened.close()
}

#[test]
fn same_timestamp_order_and_retries_survive_compaction_and_reopen() -> Result<()> {
    fn check(db: &Database) -> Result<()> {
        let expected = [-5_i64, 0, 3, 4, 6].map(|n| DataPoint::new(12, n));
        let q = db.query("concurrent");
        assert_eq!(q.clone().collect()?, expected);
        assert_eq!(q.clone().iter()?.collect::<Result<Vec<_>>>()?, expected);
        for offset in 0..=expected.len() {
            let q = q.clone().offset(offset).limit(2);
            let page = &expected[offset..(offset + 2).min(expected.len())];
            assert_eq!(q.clone().collect()?, page);
            assert_eq!(q.iter()?.collect::<Result<Vec<_>>>()?, page);
        }
        assert_eq!(q.clone().latest()?, expected.last().cloned());
        assert_eq!(
            q.clone().aggregate(Aggregation::First)?,
            expected.first().cloned()
        );
        assert_eq!(
            q.aggregate(Aggregation::Count)?.unwrap().value.as_u64(),
            Some(5)
        );
        Ok(())
    }
    let temp = tempdir()?;
    let db = Config::new().with_chunk_points(2).open(temp.path())?;
    let rows = [3_i64, 4, 6, -5, 4, 0, 3, 4].map(|n| Row::new("concurrent", DataPoint::new(12, n)));
    for _ in 0..6 {
        db.insert_batch(&rows)?;
        check(&db)?;
        db.flush()?;
        check(&db)?;
    }
    db.close()?;
    let db = Database::open(temp.path())?;
    check(&db)?;
    db.close()
}

#[test]
fn latest_considers_ties_when_the_last_timestamp_is_hidden() -> Result<()> {
    let dir = tempdir()?;
    let db = Database::open(dir.path())?;
    for points in [
        [(1, 2_i64), (4, 7), (4, 3), (8, 11)],
        [(2, 1_i64), (4, 5), (8, 10), (8, 13)],
    ] {
        db.insert_batch(&points.map(|(t, v)| Row::new("v", DataPoint::new(t, v))))?;
        db.flush()?;
    }
    let check = |db: &Database| -> Result<()> {
        for range in [0..4, 0..5, 2..8, 0..9, 5..9, 8..9] {
            let query = db.query("v").range(range.clone());
            let mut expected = query.clone().collect()?;
            assert_eq!(query.latest()?, expected.pop(), "{range:?}");
        }
        Ok(())
    };
    assert_eq!(db.query("v").latest()?, Some(DataPoint::new(8, 13_i64)));
    check(&db)?;
    db.delete(&SeriesSelection::new().with_metric("v").with_range(8..9))?;
    assert_eq!(db.query("v").latest()?, Some(DataPoint::new(4, 7_i64)));
    check(&db)?;
    db.close()?;
    let reopened = Database::open(dir.path())?;
    check(&reopened)?;
    reopened.close()
}

#[test]
fn compression_preserves_signed_zeros_and_nan_payloads_bit_for_bit() -> Result<()> {
    let temp = tempdir()?;
    let db = Config::new().with_chunk_points(2).open(temp.path())?;
    let a = f64::from_bits(0x7ff8_0000_0000_0001);
    let b = f64::from_bits(0x7ff8_0000_0000_0002);
    let values = [0.0, -0.0, b, a, f64::NEG_INFINITY, f64::INFINITY];
    for (ts, value) in values.iter().enumerate() {
        db.insert("bits", ts as i64, *value)?;
    }
    for value in [b, -0.0, a, 0.0, -0.0, a] {
        db.insert("ties", 1, value)?;
    }
    fn bits(db: &Database, metric: &str) -> Result<Vec<u64>> {
        db.query(metric)
            .iter()?
            .map(|p| Ok(p?.value.as_f64().unwrap().to_bits()))
            .collect()
    }
    let check = |db: &Database| -> Result<()> {
        assert_eq!(bits(db, "bits")?, values.map(f64::to_bits));
        assert_eq!(bits(db, "ties")?, [-0.0, 0.0, a, b].map(f64::to_bits));
        Ok(())
    };
    check(&db)?;
    db.flush()?;
    check(&db)?;
    db.close()?;
    let reopened = Database::open(temp.path())?;
    check(&reopened)?;
    reopened.close()
}

#[test]
fn scan_progresses_over_absent_series() -> Result<()> {
    let db = Database::in_memory()?;
    db.insert("here", 1, true)?;
    db.insert("here", 2, false)?;
    let requested = ["missing", "here", "another"].map(|name| MetricSeries {
        name: name.into(),
        labels: Vec::new(),
    });
    assert!(matches!(
        db.scan(&requested, 0..3, 0, 0),
        Err(tsink::TsinkError::InvalidConfiguration(_))
    ));
    let page = db.scan(&requested, 0..3, 0, 1)?;
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.next_row_offset, Some(1));
    let rest = db.scan(&requested, 0..3, page.next_row_offset.unwrap(), 10)?;
    assert_eq!(rest.rows.len(), 1);
    assert_eq!(rest.rows[0].data_point(), &DataPoint::new(2, false));
    assert!(!rest.truncated);
    assert_eq!(rest.next_row_offset, None);
    let full = db.scan(&requested, 0..3, 0, 2)?;
    assert_eq!(full.next_row_offset, Some(2));
    let empty = db.scan(&requested, 0..3, 2, 2)?;
    assert!(empty.rows.is_empty());
    assert_eq!(empty.next_row_offset, None);
    let past_end = db.scan(&requested, 0..3, u64::MAX, usize::MAX)?;
    assert_eq!(past_end.rows_scanned, 0);
    assert!(!past_end.truncated);
    db.close()
}
