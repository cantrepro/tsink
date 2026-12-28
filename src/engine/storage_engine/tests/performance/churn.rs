//! Time foreground cleanup separately from ingest and the initial flush.
//! The unlimited control uses the 1.1 policy. Inputs are identical in each pair.
use super::*;

fn disk_bytes(root: &Path) -> std::io::Result<u64> {
    let mut bytes = 0;
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        bytes += if entry.file_type()?.is_dir() {
            disk_bytes(&entry.path())?
        } else {
            entry.metadata()?.len()
        };
    }
    Ok(bytes)
}

fn resources(engine: &ChunkStorage, root: &Path) -> Result<String> {
    let stats = engine.stats();
    let rss = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|s| s.starts_with("VmRSS:"))?
                .split_whitespace()
                .nth(1)?
                .parse::<u64>()
                .ok()
        });
    Ok(format!(
        "series={} registry={} engine={} disk={} rss_kib={rss:?}",
        stats.series,
        engine.catalog.registry.read().memory_usage_bytes(),
        stats.memory_bytes,
        disk_bytes(root)?
    ))
}

fn percentiles(mut times: Vec<u128>) -> [u128; 2] {
    times.sort_unstable();
    [times[times.len() / 2], times[times.len() * 95 / 100]]
}

fn exercise(disk: bool, capped: bool, stable: usize, hot: i64) -> Result<()> {
    const ROTATE: usize = 8;
    const ROUNDS: i64 = 64;
    let root = TempDir::new()?;
    let mut config = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_current_time_override_for_tests(100)
        .with_retention(Duration::from_secs(80))
        .with_memory_budget(128 << 20);
    if capped {
        config = config.with_cardinality_limit(stable + ROTATE);
    }
    if disk {
        config = config.with_data_path(root.path());
    }
    let engine = super::super::super::bootstrap::open(config, false)?;
    let db = Database::from_storage(engine.clone());
    let fixed = (1..stable)
        .map(|i| {
            Row::with_labels(
                "fixed",
                vec![Label::new("host", i.to_string())],
                DataPoint::new(100, i as i64),
            )
        })
        .collect::<Vec<_>>();
    db.insert_batch(&fixed)?;
    db.flush()?;
    let mut ingest = vec![];
    let mut cleanup = vec![];
    let mut read = vec![];
    let mut first = String::new();
    let mut slow_reader = None;
    let started = Instant::now();
    for round in 0..ROUNDS {
        let now = 100 + round;
        let labels = |i| vec![Label::new("host", format!("r{round:02}-{i}"))];
        let batch = (0..ROTATE)
            .map(|i| Row::with_labels("rotating", labels(i), DataPoint::new(now - 80, now)))
            .chain((0..hot).map(|i| Row::new("hot", DataPoint::new(now, i))))
            .collect::<Vec<_>>();
        let start = Instant::now();
        db.insert_batch(&batch)?;
        ingest.push(start.elapsed().as_nanos());
        db.flush()?;
        if round == 0 {
            // Keep reading the initial hot batch across every later write.
            slow_reader = Some(db.query("hot").iter()?);
        }
        let pinned = db.query("rotating").labels(&labels(0)).iter()?;
        if capped {
            assert!(matches!(
                db.insert("overflow", now, true),
                Err(TsinkError::CardinalityLimitExceeded { .. })
            ));
        }
        engine.set_current_time_override(now + 1);
        let start = Instant::now();
        db.flush()?;
        cleanup.push(start.elapsed().as_nanos());
        let start = Instant::now();
        let points = db.query("hot").collect()?;
        read.push(start.elapsed().as_nanos());
        assert_eq!(points.len() as i64, (round + 1) * hot);
        assert_eq!(
            pinned.collect::<Result<Vec<_>>>()?,
            [DataPoint::new(now - 80, now)]
        );
        assert_eq!(
            db.stats().series,
            stable
                + if capped {
                    0
                } else {
                    ROTATE * (round as usize + 1)
                }
        );
        if round == 0 {
            first = resources(&engine, root.path())?;
        }
    }
    let rows_per_second =
        (ROTATE as i64 + hot) as f64 * ROUNDS as f64 / started.elapsed().as_secs_f64();
    let last = resources(&engine, root.path())?;
    assert_eq!(
        slow_reader.unwrap().collect::<Result<Vec<_>>>()?,
        (0..hot).map(|i| DataPoint::new(100, i)).collect::<Vec<_>>()
    );
    // Both metrics arrive together. The first expiry can leave a dictionary
    // hole and require a rebuild that p95 would hide.
    let first_cleanup = cleanup[0];
    let worst_cleanup = cleanup.iter().max().copied().unwrap();
    eprintln!("disk={disk} capped={capped} stable={stable} hot={hot} ingest_ns={:?} cleanup_ns={:?} read_ns={:?} rows_per_second={rows_per_second:.0} first=({first}) last=({last}) first_cleanup_ns={first_cleanup} worst_cleanup_ns={worst_cleanup}",
        percentiles(ingest), percentiles(cleanup), percentiles(read));
    assert_engine_memory_usage_reconciled(&engine);
    db.close()?;
    if disk {
        let db = Config::new()
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .open(root.path())?;
        assert_eq!(db.series(&SeriesSelection::new())?.len(), stable);
        assert_eq!(db.query("hot").collect()?.len() as i64, ROUNDS * hot);
        assert!(db
            .series(&SeriesSelection::new().with_metric("rotating"))?
            .is_empty());
        db.close()?;
    }
    Ok(())
}

#[test]
#[ignore = "retention under label churn with a slow reader"]
fn measure_retention_churn() -> Result<()> {
    for disk in [false, true] {
        for (stable, hot) in [(1, 1), (2048, 1), (16, 64)] {
            for capped in [false, true] {
                exercise(disk, capped, stable, hot)?;
            }
        }
    }
    Ok(())
}
