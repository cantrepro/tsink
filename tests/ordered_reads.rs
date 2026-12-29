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
fn latest_breaks_ties_by_value_and_upsert_replaces_them() -> Result<()> {
    for [first, second] in [[100_i64, 90], [90, 100]] {
        let dir = tempdir()?;
        let db = Database::open(dir.path())?;
        db.insert("price", 5, first)?;
        db.insert("price", 5, second)?;
        db.insert("price", 5, first)?;
        let check = |db: &Database| -> Result<()> {
            let query = db.query("price");
            let points = query.clone().collect()?;
            assert_eq!(points, [DataPoint::new(5, 90), DataPoint::new(5, 100)]);
            let last = points.last().cloned();
            assert_eq!(query.clone().latest()?, last);
            assert_eq!(query.clone().iter()?.last().transpose()?, last);
            assert_eq!(query.aggregate(Aggregation::Last)?, last);
            Ok(())
        };
        check(&db)?;
        db.flush()?;
        check(&db)?;
        db.close()?;
        let db = Database::open(dir.path())?;
        check(&db)?;
        db.upsert("price", 5, 90_i64)?;
        assert_eq!(db.query("price").collect()?, [DataPoint::new(5, 90)]);
        db.close()?;
    }
    Ok(())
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
fn disjoint_chunks_keep_stream_order_and_exact_ties_when_collected() -> Result<()> {
    let temp = tempdir()?;
    let db = Config::new().with_chunk_points(8).open(temp.path())?;
    let a = f64::from_bits(0x7ff8_0000_0000_0001);
    let b = f64::from_bits(0x7ff8_0000_0000_0002);
    for start in [10, 0] {
        let rows =
            [b, -0.0, a, 0.0, b, a, -0.0, 0.0].map(|v| Row::new("ties", DataPoint::new(start, v)));
        db.insert_batch(&rows)?;
    }
    let bits = |points: Vec<DataPoint>| {
        points
            .into_iter()
            .map(|p| (p.timestamp, p.value.as_f64().unwrap().to_bits()))
            .collect::<Vec<_>>()
    };
    let check = |db: &Database, times: &[i64]| -> Result<()> {
        let expected = times
            .iter()
            .flat_map(|&ts| [-0.0, 0.0, a, b].map(|v| (ts, v.to_bits())))
            .collect::<Vec<_>>();
        let query = db.query("ties");
        assert_eq!(
            bits(query.clone().iter()?.collect::<Result<_>>()?),
            expected
        );
        // Offset three starts at the last distinct value of a chunk.
        assert_eq!(
            bits(query.clone().offset(3).limit(2).collect()?),
            expected[3..expected.len().min(5)]
        );
        assert_eq!(
            query
                .clone()
                .aggregate(Aggregation::Count)?
                .unwrap()
                .value
                .as_u64(),
            Some(2 * times.len() as u64)
        );
        assert_eq!(bits(query.collect()?), expected);
        assert_eq!(
            bits(db.read_metric("ties", 0..11)?.pop().unwrap().points),
            expected
        );
        assert_eq!(
            bits(db.query("ties").range(1..11).collect()?),
            expected[expected.len() - 4..]
        );
        Ok(())
    };
    check(&db, &[0, 10])?;
    db.flush()?;
    check(&db, &[0, 10])?;
    db.mask(&SeriesSelection::new().with_metric("ties").with_range(0..1))?;
    check(&db, &[10])?;
    db.close()?;
    let db = Database::open(temp.path())?;
    check(&db, &[10])?;
    db.close()
}

#[test]
fn streaming_skips_absent_series() -> Result<()> {
    let db = Database::in_memory()?;
    db.insert("here", 1, true)?;
    db.insert("here", 2, false)?;
    let requested = ["missing", "here", "another"].map(|name| MetricSeries::new(name, Vec::new()));
    let mut points = Vec::new();
    for series in requested {
        let read = db.query(&series.name).labels(series.labels()).range(0..3);
        points.extend(read.iter()?.collect::<Result<Vec<_>>>()?);
    }
    assert_eq!(points, [DataPoint::new(1, true), DataPoint::new(2, false)]);
    db.close()
}
