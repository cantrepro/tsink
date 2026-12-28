use super::*;

fn rolling(now: i64, window: u64, chunk_points: usize) -> Config {
    builder_at_time(now)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_retention(Duration::from_secs(window))
        .with_chunk_points(chunk_points)
}

#[test]
fn read_budget_uses_the_captured_cutoff_before_physical_expiration() -> crate::Result<()> {
    for (disk, flush) in [(false, false), (false, true), (true, true)] {
        let dir = TempDir::new()?;
        let mut config = rolling(1_000, 100, 128)
            .with_retention_future_skew(Duration::from_secs(100))
            .with_query_memory_budget(4096);
        if disk {
            config = config.with_data_path(dir.path());
        }
        let storage = super::super::bootstrap::open(config, false)?;
        let db = crate::Database::from_storage(storage);
        db.insert("event", 900, "x".repeat(10_000))?;
        if flush {
            db.flush()?;
        }
        db.insert("event", 950, "boundary")?;
        db.insert("other", 901, 1)?;
        let pinned = db.query("other").iter()?;
        // A future reading hides old points without physically expiring them.
        db.insert("anchor", 1_050, 1)?;
        assert_eq!(db.stats().retention_cutoff, Some(950));
        assert_eq!(db.query("other").latest()?, None);
        assert_eq!(
            pinned.collect::<crate::Result<Vec<_>>>()?,
            [DataPoint::new(901, 1)]
        );
        assert!(db.query("event").range(900..950).collect()?.is_empty());
        let boundary = DataPoint::new(950, "boundary");
        assert_eq!(
            db.query("event").collect()?,
            std::slice::from_ref(&boundary)
        );
        assert_eq!(db.query("event").latest()?, Some(boundary));
        db.mask(&SeriesSelection::new().with_metric("anchor"))?;
        assert_eq!(db.stats().retention_cutoff, Some(900));
        assert!(matches!(
            db.query("event").collect(),
            Err(TsinkError::QueryMemoryBudgetExceeded { .. })
        ));
        assert_eq!(db.stats().query_memory_bytes, 0);
        db.close()?;
    }
    Ok(())
}

#[test]
fn in_memory_flush_leaves_no_empty_builders_after_expiration() -> crate::Result<()> {
    let storage = rolling(100, 80, 64).with_memory_budget(64 * 1024).build()?;
    let db = crate::Database::from_storage(Arc::clone(&storage));
    db.insert("event", 20, "value")?;
    db.sync()?;
    let pinned = db.query("event").iter()?;
    assert_engine_memory_usage_reconciled(&storage);
    storage.set_current_time_override(101);
    db.flush()?;
    assert_eq!(db.stats().buffer_bytes, 0);
    assert_engine_memory_usage_reconciled(&storage);
    assert!(db.query("event").collect()?.is_empty());
    assert_eq!(
        pinned.collect::<crate::Result<Vec<_>>>()?,
        [DataPoint::new(20, "value")]
    );
    db.insert("event", 101, "new")?;
    assert_eq!(
        db.query("event").latest()?,
        Some(DataPoint::new(101, "new"))
    );
    db.close()
}

#[test]
fn expiration_trims_sealed_and_active_points_without_changing_an_iterator() -> crate::Result<()> {
    let storage = rolling(1_000, 500, 128).build()?;
    let db = crate::Database::from_storage(Arc::clone(&storage));
    // Each chunk straddles the new cutoff. The last chunk is an active
    // head with a shared frozen block and an out-of-order tail.
    let rows: Vec<_> = (0..3)
        .flat_map(|i| {
            (0..120 + 4 * (2 - i))
                .rev()
                .map(move |n| Row::new("a", DataPoint::new(600 + n * 3 + i, format!("{i}/{n}"))))
        })
        .collect();
    db.insert_batch(&rows)?;
    db.insert("old", 600, 1)?;
    let before = db.query("a").collect()?;
    assert_eq!(before.len(), rows.len());
    let mut pinned = db.query("a").iter()?;
    assert_eq!(pinned.next().transpose()?.as_ref(), before.first());
    let initial_bytes = db.stats().memory_bytes;
    storage.set_current_time_override(1_300);
    db.flush()?;
    assert!(db.stats().memory_bytes < initial_bytes);
    assert_engine_memory_usage_reconciled(&storage);
    let expected: Vec<_> = before
        .iter()
        .filter(|p| p.timestamp >= 800)
        .cloned()
        .collect();
    assert_eq!(expected[0].timestamp, 800);
    assert_eq!(db.query("a").collect()?, expected);
    // Rolling the test clock back distinguishes real reclamation from
    // merely filtering expired points in the read path.
    storage.set_current_time_override(1_000);
    assert_eq!(db.query("a").collect()?, expected);
    assert_eq!(db.series(&SeriesSelection::new())?.len(), 1);
    assert!(db.query("old").collect()?.is_empty());
    assert_eq!(pinned.collect::<crate::Result<Vec<_>>>()?, before[1..]);
    db.insert("old", 999, 3)?;
    assert_eq!(db.query("old").latest()?, Some(DataPoint::new(999, 3)));
    assert_engine_memory_usage_reconciled(&storage);
    db.close()
}

#[test]
fn rolling_writes_reclaim_expired_chunks_under_budget_without_flush() -> crate::Result<()> {
    let storage = rolling(100, 10, 128)
        .with_memory_budget(1 << 20)
        .with_write_timeout(Duration::ZERO)
        .build()?;
    let db = crate::Database::from_storage(Arc::clone(&storage));
    for i in 0..32 {
        let now = 100 + i * 11;
        storage.set_current_time_override(now);
        let rows: Vec<_> = (0..128)
            .map(|n| {
                Row::new(
                    "s",
                    DataPoint::new(now, format!("{i:04}/{n:03}").repeat(64)),
                )
            })
            .collect();
        db.insert_batch(&rows)?;
        assert_eq!(db.query("s").collect()?.len(), 128);
        assert!(db.stats().memory_bytes < 200_000);
        assert_engine_memory_usage_reconciled(&storage);
    }
    storage.set_current_time_override(500);
    db.flush()?;
    assert_eq!(
        storage
            .memory_observability_snapshot()
            .active_and_sealed_bytes,
        0
    );
    assert_engine_memory_usage_reconciled(&storage);
    db.close()
}

#[test]
fn admission_reclaims_heads_before_the_periodic_sweep_is_due() -> crate::Result<()> {
    let storage = rolling(100, 80, 64)
        .with_memory_budget(96 * 1024)
        .with_write_timeout(Duration::ZERO)
        .build()?;
    let db = crate::Database::from_storage(Arc::clone(&storage));
    db.insert("s", 20, vec![1u8; 56 * 1024])?;
    storage.set_current_time_override(101);
    db.insert("s", 101, vec![2u8; 56 * 1024])?;
    assert_eq!(db.query("s").collect()?.len(), 1);
    assert_engine_memory_usage_reconciled(&storage);
    db.close()
}

#[test]
fn correction_only_writes_reclaim_expired_chunks_and_preserve_snapshots() -> crate::Result<()> {
    let storage = rolling(100, 8, 64)
        .with_retention_future_skew(Duration::ZERO)
        .build()?;
    let db = crate::Database::from_storage(Arc::clone(&storage));
    db.upsert("s", 100, 1)?;
    let before = db.query("s").iter()?;
    for now in [109, 118, 127] {
        storage.set_current_time_override(now);
        db.upsert("s", now, now)?;
    }
    storage.set_current_time_override(100);
    // Rolling back the test clock distinguishes reclamation from read filtering.
    assert_eq!(db.query("s").collect()?, [DataPoint::new(127, 127)]);
    assert_eq!(
        before.collect::<crate::Result<Vec<_>>>()?,
        [DataPoint::new(100, 1)]
    );
    assert_engine_memory_usage_reconciled(&storage);
    db.close()
}

#[test]
fn correction_admission_reclaims_before_the_next_scheduled_sweep() -> crate::Result<()> {
    let storage = rolling(100, 80, 64)
        .with_retention_future_skew(Duration::ZERO)
        .with_memory_budget(96 * 1024)
        .build()?;
    let db = crate::Database::from_storage(Arc::clone(&storage));
    db.insert("anchor", 100, 0)?;
    db.upsert("s", 20, vec![1u8; 56 * 1024])?;
    // The initial plan keeps the large chunk and replaces this active
    // sample. A retry must use the state after the pressure sweep.
    db.insert("s", 101, vec![3u8])?;
    storage.set_current_time_override(101);
    let point = DataPoint::new(101, vec![2u8; 56 * 1024]);
    let replaced = db.replace_range(
        &SeriesSelection::new().with_metric("s").with_range(101..102),
        &[Row::new("s", point.clone())],
    )?;
    assert_eq!(replaced.matched_series, 1);
    storage.set_current_time_override(100);
    assert_eq!(db.query("s").collect()?, [point]);
    assert!(db.stats().memory_bytes < 96 * 1024);
    assert_engine_memory_usage_reconciled(&storage);
    db.close()
}

#[test]
fn cleanup_preserves_temporarily_hidden_points_and_permanent_masks() -> crate::Result<()> {
    let storage = rolling(100, 10, 2).build()?;
    let db = crate::Database::from_storage(Arc::clone(&storage));
    db.insert("a", 90, 1)?;
    db.insert("a", 100, 2)?;
    db.mask(&SeriesSelection::new().with_metric("a").with_range(90..91))?;
    db.insert("ahead", 120, 3)?;
    storage.set_current_time_override(101);
    db.flush()?;
    assert!(db.query("a").collect()?.is_empty());
    db.delete(&SeriesSelection::new().with_metric("ahead"))?;
    assert_eq!(db.query("a").collect()?, [DataPoint::new(100, 2)]);
    storage.set_current_time_override(111);
    db.sync()?;
    storage.set_current_time_override(100);
    assert!(matches!(
        db.insert("a", 90, 4),
        Err(TsinkError::RangeMasked { timestamp: 90 })
    ));
    assert!(db.query("a").collect()?.is_empty());
    assert!(db.series(&SeriesSelection::new())?.is_empty());
    assert_engine_memory_usage_reconciled(&storage);
    db.close()
}

#[test]
fn concurrent_rolling_writes_keep_the_boundary_and_their_series_types() -> crate::Result<()> {
    let storage = rolling(100, 6, 7)
        .with_partition_duration(Duration::from_secs(4))
        .with_max_writers(4)
        .build()?;
    let db = crate::Database::from_storage(Arc::clone(&storage));
    for now in 100..125 {
        storage.set_current_time_override(now);
        std::thread::scope(|scope| {
            for writer in 0..4_i64 {
                let db = &db;
                scope.spawn(move || {
                    db.insert_batch(&[
                        Row::new("shared", DataPoint::new(now, writer)),
                        Row::new(format!("writer_{writer}"), DataPoint::new(now, now)),
                    ])
                    .unwrap();
                });
            }
        });
        let start = 100.max(now - 6);
        let expected: Vec<_> = (start..=now)
            .flat_map(|t| (0..4_i64).map(move |v| DataPoint::new(t, v)))
            .collect();
        assert_eq!(db.query("shared").collect()?, expected);
        assert_eq!(
            db.series(&SeriesSelection::new().with_range(start..start + 1))?
                .len(),
            5
        );
        assert_engine_memory_usage_reconciled(&storage);
    }
    storage.set_current_time_override(131);
    db.flush()?;
    assert!(db.series(&SeriesSelection::new())?.is_empty());
    assert!(matches!(
        db.insert("shared", 131, true),
        Err(TsinkError::ValueTypeMismatch { .. })
    ));
    assert_engine_memory_usage_reconciled(&storage);
    db.close()
}
