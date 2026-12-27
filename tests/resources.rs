use std::time::Duration;
use tempfile::tempdir;
use tsink::{
    Aggregation, Config, DataPoint, Database, Label, MetricSeries, Result, Row, SeriesSelection,
    TsinkError,
};

fn read_limit<T>(result: Result<T>) {
    assert!(matches!(
        result,
        Err(TsinkError::QueryMemoryBudgetExceeded { budget, required }) if required > budget
    ));
}

#[test]
fn storage_budget_distinguishes_owned_buffers_from_address_space() -> Result<()> {
    let dir = tempdir()?;
    // Keep the on-disk representation large even with compression.
    let mut state = 773u32;
    let bytes: Vec<_> = (0..524288)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        })
        .collect();
    let db = Database::open(dir.path())?;
    db.insert("raw", 0, bytes)?;
    db.close()?;

    let limit = 128 * 1024;
    let db = Config::new()
        .with_memory_budget(limit)
        .with_write_timeout(Duration::ZERO)
        .open(dir.path())?;
    let stats = db.stats();
    assert_eq!(
        stats.memory_bytes,
        stats.buffer_bytes + stats.index_bytes + stats.owned_segment_bytes
    );
    if cfg!(windows) {
        assert_eq!(stats.mapped_bytes, 0);
        assert!(stats.owned_segment_bytes > limit);
        assert!(matches!(
            db.insert("x", 1, 1),
            Err(TsinkError::MemoryBudgetExceeded { .. })
        ));
    } else {
        assert!(stats.mapped_bytes > limit);
        assert_eq!(stats.owned_segment_bytes, 0);
        assert!(stats.memory_bytes < limit);
        db.insert("x", 1, 1)?;
    }
    assert_eq!(
        db.query("raw")
            .latest()?
            .unwrap()
            .value_as_bytes()
            .unwrap()
            .len(),
        524288
    );
    db.close()
}

#[test]
fn read_budget_is_shared_and_released_on_drop_error_and_exhaustion() -> Result<()> {
    let db = Config::new().with_query_memory_budget(4096).in_memory()?;
    db.insert("event", 1, "v".repeat(3000))?;
    let pinned = db.query("event").iter()?;
    assert!(db.stats().query_memory_bytes >= 3000);
    read_limit(db.query("event").iter());
    let mut out = vec![DataPoint::new(-1, 1)];
    read_limit(db.query("event").collect_into(&mut out));
    assert!(out.is_empty());
    drop(pinned);
    assert_eq!(db.stats().query_memory_bytes, 0);
    read_limit(db.query("event").collect());
    assert_eq!(db.stats().query_memory_bytes, 0);
    let mut page = db.query("event").limit(1).iter()?;
    assert_eq!(page.next().unwrap()?.timestamp, 1);
    assert_eq!(db.stats().query_memory_bytes, 0);
    let mut detached = db.query("event").iter()?;
    db.close()?;
    assert_eq!(detached.next().unwrap()?.timestamp, 1);
    assert!(detached.next().is_none());
    assert_eq!(db.stats().query_memory_bytes, 0);
    Ok(())
}

#[test]
fn masked_inputs_do_not_consume_the_read_budget() -> Result<()> {
    let db = Config::new().with_query_memory_budget(4096).in_memory()?;
    db.insert("event", 10, "x".repeat(10_000))?;
    db.mask(
        &SeriesSelection::new()
            .with_metric("event")
            .with_range(10..11),
    )?;
    db.insert("event", 11, "visible")?;
    check_masked_event(&db)?;
    assert_eq!(db.stats().query_memory_bytes, 0);
    db.close()
}

fn check_masked_event(db: &Database) -> Result<()> {
    let hidden = db.query("event").range(10..11);
    assert!(hidden.clone().collect()?.is_empty());
    assert_eq!(hidden.latest()?, None);
    let visible = [DataPoint::new(11, "visible")];
    assert_eq!(db.query("event").collect()?, visible);
    assert_eq!(db.query("event").latest()?.as_ref(), visible.first());
    assert_eq!(db.read_metric("event", 0..20)?[0].points, visible);
    let series = MetricSeries {
        name: "event".into(),
        labels: vec![],
    };
    assert_eq!(db.read_many(&[series], 0..20)?[0].points, visible);
    Ok(())
}

#[test]
fn read_metric_does_not_charge_for_keys_of_hidden_series() -> Result<()> {
    let db = Config::new().with_query_memory_budget(4096).in_memory()?;
    let labels = [Label::new("device", "x".repeat(8192))];
    db.insert_labeled("event", &labels, 10, 1)?;
    db.mask(
        &SeriesSelection::new()
            .with_metric("event")
            .with_range(10..11),
    )?;
    db.insert("event", 11, 2)?;
    assert!(db.read_metric("event", 10..11)?.is_empty());
    let visible = db.read_metric("event", 0..20)?;
    assert_eq!(visible.len(), 1);
    assert!(visible[0].series.labels.is_empty());
    assert_eq!(visible[0].points, [DataPoint::new(11, 2)]);
    // read_many returns the requested key even when its point list is empty.
    read_limit(db.read_many(
        &[MetricSeries {
            name: "event".into(),
            labels: labels.to_vec(),
        }],
        0..20,
    ));
    assert_eq!(db.stats().query_memory_bytes, 0);
    db.close()
}

#[test]
fn partially_visible_chunks_still_require_a_decode_budget() -> Result<()> {
    for disk in [false, true] {
        let root = tempdir()?;
        let config = Config::new().with_query_memory_budget(4096);
        let db = if disk {
            config.open(root.path())?
        } else {
            config.in_memory()?
        };
        db.insert_batch(&[
            Row::new("event", DataPoint::new(10, "x".repeat(10_000))),
            Row::new("event", DataPoint::new(11, "visible")),
        ])?;
        db.flush()?;
        db.mask(
            &SeriesSelection::new()
                .with_metric("event")
                .with_range(10..11),
        )?;
        assert!(db.query("event").range(10..11).collect()?.is_empty());
        read_limit(db.query("event").collect());
        assert_eq!(db.stats().query_memory_bytes, 0);
        db.close()?;
    }
    Ok(())
}

#[test]
fn filtering_masks_keeps_only_visible_active_blocks_and_tail_points() -> Result<()> {
    let db = Config::new().with_query_memory_budget(4096).in_memory()?;
    // One full frozen block followed by an out-of-order tail.
    for ts in (0..64).chain([66, 65, 64]) {
        let value = if ts == 10 || ts == 65 {
            "x".repeat(10_000)
        } else {
            ts.to_string()
        };
        db.insert("a", ts, value)?;
    }
    for ts in [10, 65] {
        db.mask(
            &SeriesSelection::new()
                .with_metric("a")
                .with_range(ts..ts + 1),
        )?;
    }
    let before = db.query("a").iter()?;
    db.mask(&SeriesSelection::new().with_metric("a").with_range(63..65))?;
    let captured: Vec<_> = before
        .map(|p| p.map(|p| p.timestamp))
        .collect::<Result<_>>()?;
    let expected: Vec<_> = (0..67).filter(|ts| *ts != 10 && *ts != 65).collect();
    assert_eq!(captured, expected);
    assert_eq!(
        db.query("a").range(0..66).latest()?,
        Some(DataPoint::new(62, "62"))
    );
    assert_eq!(db.stats().query_memory_bytes, 0);
    db.close()
}

#[test]
fn narrow_query_ignores_unrelated_masks() -> Result<()> {
    let db = Config::new().with_query_memory_budget(1024).in_memory()?;
    for t in 0..201 {
        db.insert("meter", t, t)?;
    }
    for t in (0..201).step_by(2) {
        db.mask(
            &SeriesSelection::new()
                .with_metric("meter")
                .with_range(t..t + 1),
        )?;
    }
    assert_eq!(
        db.query("meter").range(98..103).collect()?,
        [DataPoint::new(99, 99), DataPoint::new(101, 101)]
    );
    assert!(db.query("meter").range(100..101).collect()?.is_empty());
    assert_eq!(db.stats().query_memory_bytes, 0);
    db.close()
}

#[test]
fn fully_masked_chunks_are_skipped_after_flush_and_reopen() -> Result<()> {
    let dir = tempdir()?;
    let config = Config::new().with_query_memory_budget(4096);
    let db = config.clone().open(dir.path())?;
    db.insert("event", 10, "x".repeat(10_000))?;
    db.flush()?;
    db.insert("event", 11, "visible")?;
    db.flush()?;
    let before = db.query("event").iter()?;
    db.mask(
        &SeriesSelection::new()
            .with_metric("event")
            .with_range(10..11),
    )?;
    check_masked_event(&db)?;
    // The older view still attempts to decode the large value.
    read_limit(before.collect::<Result<Vec<_>>>());
    assert_eq!(db.stats().query_memory_bytes, 0);
    db.close()?;
    let reopened = config.open(dir.path())?;
    check_masked_event(&reopened)?;
    reopened.close()
}

#[test]
fn streaming_reads_fit_when_collection_and_exact_median_do_not() -> Result<()> {
    let root = tempdir()?;
    let db = Config::new()
        .with_query_memory_budget(10 * 1024)
        .with_chunk_points(32)
        .open(root.path())?;
    let rows = (0..1024i64)
        .map(|t| Row::new("n", DataPoint::new(t, t)))
        .collect::<Vec<_>>();
    db.insert_batch(&rows)?;
    db.flush()?;
    let q = db.query("n").range(0..1024);
    read_limit(q.clone().collect());
    read_limit(q.clone().offset(1).collect());
    let mut out = vec![DataPoint::new(-1, 0)];
    read_limit(q.clone().collect_into(&mut out));
    assert!(out.is_empty());
    q.clone().offset(8).limit(2).collect_into(&mut out)?;
    assert_eq!(out, [DataPoint::new(8, 8), DataPoint::new(9, 9)]);
    read_limit(q.clone().offset(1).collect_into(&mut out));
    assert!(out.is_empty());
    read_limit(q.clone().downsample(1, Aggregation::First));
    read_limit(q.clone().aggregate(Aggregation::Median));
    read_limit(db.read_metric("n", 0..1024));
    read_limit(db.read_many(
        &[MetricSeries {
            name: "n".into(),
            labels: vec![],
        }],
        0..1024,
    ));
    assert_eq!(db.stats().query_memory_bytes, 0);
    assert_eq!(q.clone().limit(4).collect()?.len(), 4);
    assert_eq!(q.clone().downsample(256, Aggregation::Mean)?.len(), 4);
    assert_eq!(
        q.clone()
            .aggregate(Aggregation::Count)?
            .unwrap()
            .value_as_f64(),
        Some(1024.0)
    );
    assert_eq!(q.iter()?.try_fold(0, |n, p| p.map(|_| n + 1))?, 1024);
    assert_eq!(db.stats().query_memory_bytes, 0);
    db.close()
}

#[test]
fn compressed_repeated_payloads_reserve_decoded_bytes_before_expanding() -> Result<()> {
    let root = tempdir()?;
    let db = Config::new()
        .with_query_memory_budget(16 * 1024)
        .open(root.path())?;
    db.insert_batch(
        &(0..20)
            .map(|t| Row::new("log", DataPoint::new(t, "a".repeat(4096))))
            .collect::<Vec<_>>(),
    )?;
    db.flush()?;
    let mut reader = db.query("log").iter()?;
    read_limit(reader.next().unwrap());
    assert!(reader.next().is_none());
    assert_eq!(db.stats().query_memory_bytes, 0);
    db.close()
}

#[test]
fn edit_admission_covers_new_indexes_and_full_deletion_releases_them() -> Result<()> {
    // Fill a typical hash table exactly so overwriting a key cannot
    // accidentally double the size of the visibility caches.
    let rows = (0..224)
        .map(|sensor| {
            Row::with_labels(
                "temperature",
                vec![Label::new("sensor", sensor.to_string())],
                DataPoint::new(1, sensor),
            )
        })
        .collect::<Vec<_>>();
    for disk in [false, true] {
        let dir = tempdir()?;
        let open = |budget| {
            let config = Config::new()
                .with_memory_budget(budget)
                .with_write_timeout(Duration::ZERO);
            if disk {
                config.open(dir.path())
            } else {
                config.in_memory()
            }
        };
        let db = open(1)?;
        let Err(TsinkError::MemoryBudgetExceeded { required, .. }) = db.upsert_batch(&rows) else {
            panic!("expected rejection for an undersized budget")
        };
        assert_eq!(db.stats().series, 0);
        assert_eq!(db.stats().segments, 0);
        db.close()?;

        let db = open(required)?;
        let empty = db.stats().memory_bytes;
        db.upsert_batch(&rows)?;
        assert_eq!(db.stats().series, rows.len());
        assert!(db.stats().memory_bytes <= required);
        // Retrying the same correction can reuse the indexes being replaced.
        for _ in 0..3 {
            db.upsert_batch(&rows)?;
            assert!(db.stats().memory_bytes <= required);
        }
        let all = SeriesSelection::new();
        let too_large = Row::new("text", DataPoint::new(1, "x".repeat(required * 2)));
        assert!(matches!(
            db.replace_range(&all, &[too_large]),
            Err(TsinkError::MemoryBudgetExceeded { .. })
        ));
        assert_eq!(db.read_metric("temperature", 1..2)?.len(), rows.len());
        assert_eq!(db.delete(&all)?.matched_series, rows.len() as u64);
        assert_eq!(db.stats().series, 0);
        assert_eq!(db.stats().memory_bytes, empty);
        db.upsert_batch(&rows)?;
        assert_eq!(db.stats().series, rows.len());
        db.close()?;
    }
    Ok(())
}
