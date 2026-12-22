//! Opt in with `cargo test --release --test soak -- --ignored --nocapture`.
//! Each cycle adds eight batches to the same database, then closes it.

use std::fs;
use std::path::Path;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;
use tsink::{DataPoint, Database, Label, Result, Row};

const BATCHES: i64 = 8;

fn labels(sensor: usize) -> [Label; 1] {
    [Label::new("sensor", sensor.to_string())]
}

fn sample(sensor: usize, time: i64) -> DataPoint {
    DataPoint::new(time, ((sensor as u64) << 32) | time as u64)
}

fn history(db: &Database, sensor: usize) -> Result<i64> {
    let mut count = 0;
    for point in db.query("ticks").labels(&labels(sensor)).iter()? {
        assert_eq!(point?, sample(sensor, count), "sensor {sensor}");
        count += 1;
    }
    Ok(count)
}

fn check_files(path: &Path) -> Result<()> {
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        assert!(
            !entry.file_name().to_string_lossy().contains(".tmp-"),
            "leftover temporary file or directory {:?}",
            entry.path()
        );
        if entry.file_type()?.is_dir() {
            check_files(&entry.path())?;
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn check_resources(path: &Path) -> Result<()> {
    let root = path.canonicalize()?;
    let mut descriptors = 0;
    for fd in fs::read_dir("/proc/self/fd")? {
        descriptors += 1;
        if let Ok(target) = fs::read_link(fd?.path()) {
            assert!(!target.starts_with(&root), "leaked descriptor {target:?}");
        }
    }
    // The allocator may keep freed pages. Report RSS separately from the
    // engine's estimate while open, without a machine-dependent threshold.
    let status = fs::read_to_string("/proc/self/status")?;
    let rss = status.lines().find(|s| s.starts_with("VmRSS:"));
    eprintln!("after drop: fds={descriptors} {}", rss.unwrap_or_default());
    Ok(())
}

#[test]
#[ignore = "sustained concurrent ingestion, compaction and reopen cycles"]
fn sustained_ingestion() -> Result<()> {
    let cycles = std::env::var("TSINK_SOAK_CYCLES").map_or(32, |s| s.parse::<i64>().unwrap());
    let sensors = std::env::var("TSINK_SOAK_SERIES").map_or(4096, |s| s.parse::<usize>().unwrap());
    assert!((1..=i64::from(u32::MAX) / BATCHES).contains(&cycles));
    // Each batch uses one WAL sample group per sensor.
    assert!((1..=usize::from(u16::MAX)).contains(&sensors));
    let root = tempfile::tempdir()?;
    for cycle in 0..cycles {
        let start = cycle * BATCHES;
        let end = start + BATCHES;
        let db = Database::open(root.path())?;
        let sensor = cycle as usize % sensors;
        assert_eq!(history(&db, sensor)?, start);
        let pinned = db.query("ticks").labels(&labels(sensor)).iter()?;
        thread::scope(|scope| -> Result<()> {
            let (ready, started) = mpsc::sync_channel(0);
            let (stop, running) = mpsc::channel::<()>();
            let db = &db;
            let reader = scope.spawn(move || -> Result<()> {
                let mut seen = history(db, sensor)?;
                assert_eq!(seen, start);
                ready.send(()).unwrap();
                loop {
                    match running.try_recv() {
                        Ok(()) => break,
                        Err(mpsc::TryRecvError::Disconnected) => return Ok(()),
                        Err(mpsc::TryRecvError::Empty) => {}
                    }
                    let n = history(db, sensor)?;
                    assert!((seen..=end).contains(&n), "cycle {cycle}: {seen} -> {n}");
                    seen = n;
                    thread::yield_now();
                }
                assert_eq!(history(db, sensor)?, end);
                Ok(())
            });
            started.recv_timeout(Duration::from_secs(30)).unwrap();
            for time in start..end {
                let rows = (0..sensors)
                    .map(|id| Row::with_labels("ticks", labels(id).into(), sample(id, time)))
                    .collect::<Vec<_>>();
                db.insert_batch(&rows)?;
                db.flush()?;
            }
            let _ = stop.send(());
            reader.join().unwrap()
        })?;
        db.close()?;
        let stats = db.stats();
        assert_eq!(stats.series, sensors);
        assert!(stats.compactions > 0, "{stats:?}");
        assert!(stats.background_error.is_none(), "{stats:?}");
        assert!(stats.maintenance_error.is_none(), "{stats:?}");
        eprintln!("cycle {}: {stats:?}", cycle + 1);
        drop(db);
        // Retired mappings must stay readable until the iterator is dropped.
        let old = pinned.collect::<Result<Vec<_>>>()?;
        assert_eq!(
            old,
            (0..start).map(|t| sample(sensor, t)).collect::<Vec<_>>()
        );
        check_files(root.path())?;
        #[cfg(target_os = "linux")]
        check_resources(root.path())?;
    }
    let db = Database::open(root.path())?;
    for sensor in 0..sensors {
        assert_eq!(history(&db, sensor)?, cycles * BATCHES);
    }
    db.close()
}
