//! Real process termination, not power loss. The external acknowledgement
//! file belongs to the parent fixture and is never read by the database.
use super::*;
use crate::engine::interruption::{arm, hit};
use crate::{Database, Durability, Result};
use std::fs;
use std::io::Write;
use std::process::Command;
use std::time::Instant;

mod exact;

const CHILD: &str = "TSINK_TEST_CRASH_DIR";
const CUT: &str = "TSINK_TEST_CRASH_POINT";

fn config(root: &Path, point: &str, recovering: bool) -> Config {
    let mut cfg = builder_at_time(if recovering { 13 } else { 4 })
        .with_data_path(root.join("db"))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(3)
        // Direct writes make an interrupted header observable on disk.
        .with_wal_buffer_size(1);
    if point.starts_with("retention.") {
        cfg = cfg.with_retention(Duration::from_secs(10));
    }
    if point.starts_with("periodic.") {
        let interval = if point == "periodic.idle" {
            Duration::from_millis(50)
        } else {
            Duration::from_secs(3600)
        };
        cfg = cfg.with_durability(Durability::Periodic(interval));
    }
    if point.starts_with("unlogged.") {
        cfg = cfg.with_durability(Durability::NoWal);
    }
    cfg
}

fn open(root: &Path, point: &str, recovering: bool) -> Result<(Arc<ChunkStorage>, Database)> {
    let mut engine = super::super::bootstrap::open(config(root, point, recovering), false)?;
    if !recovering
        && (point.starts_with("wal.rotate")
            || point.starts_with("reset.")
            || point.starts_with("prefix."))
    {
        Arc::get_mut(&mut engine)
            .unwrap()
            .persisted
            .wal
            .as_mut()
            .unwrap()
            .rotate_each_batch();
    }
    let db = Database::from_storage(engine.clone());
    Ok((engine, db))
}

fn batch(n: u8) -> [Row; 3] {
    let ts = i64::from(n);
    [
        Row::new("n", DataPoint::new(ts, ts)),
        Row::new("n", DataPoint::new(ts, ts + 100)),
        Row::new("s", DataPoint::new(ts, format!("batch {n}"))),
    ]
}

fn child(root: &Path, point: &str) -> Result<()> {
    if let Some((scenario, target)) = point.split_once('/') {
        return exact::child(root, scenario, target);
    }
    let (engine, db) = open(root, point, false)?;
    let mut acks = fs::File::create_new(root.join("ack"))?;
    let mut write = |n| -> Result<()> {
        db.insert_batch(&batch(n))?;
        acks.write_all(&[n])?;
        acks.sync_all()?;
        Ok(())
    };
    let arm_here = || {
        arm(
            point.strip_prefix("prefix.").unwrap_or(point).into(),
            root.join("ready"),
        )
    };
    let (operation, _) = point.split_once('.').unwrap();
    match operation {
        "wal" => {
            write(1)?;
            arm_here();
            write(2)?;
            hit("wal.acknowledged");
        }
        "periodic" | "unlogged" => {
            if point == "periodic.idle" {
                // Start the timer in isolation. A segment flush must not be
                // responsible for recovering this idle batch.
                engine.start_periodic_wal_sync()?;
            }
            write(1)?;
            db.sync()?;
            write(2)?;
            arm_here();
            hit(&format!("{operation}.pending"));
            if point == "periodic.idle" {
                let start = Instant::now();
                while db.stats().wal_sync_pending {
                    assert!(start.elapsed() < Duration::from_secs(3));
                    std::thread::sleep(Duration::from_millis(5));
                }
                assert_eq!(db.stats().segments, 0);
                hit(point);
            }
            db.sync()?;
            hit(&format!("{operation}.synced"));
        }
        "flush" | "reset" => {
            write(1)?;
            write(2)?;
            arm_here();
            db.flush()?;
        }
        "prefix" => {
            write(1)?;
            write(2)?;
            let sealed_through = engine.flush_background_bounded_active()?;
            // Refill both lanes before the snapshot. Only the first two
            // batches are covered by the checkpoint in the flushed segments.
            write(3)?;
            arm_here();
            engine.persist_segment_through(sealed_through)?;
        }
        "compact" | "retire" => {
            for n in 1..=4 {
                write(n)?;
                db.flush()?;
            }
            arm_here();
            engine.compact_until_settled()?;
        }
        "retention" => {
            for n in 1..=4 {
                write(n)?;
            }
            db.flush()?;
            engine.set_current_time_override(13);
            arm_here();
            engine.sweep_expired_persisted_segments()?;
        }
        "edit" | "delete" | "snapshot" => {
            for n in 1..=3 {
                write(n)?;
            }
            db.flush()?;
            write(4)?;
            arm_here();
            if operation == "edit" {
                // Replace three old batches, including one still in the WAL.
                db.replace_range(&SeriesSelection::new().with_range(2..7), &batch(6))?;
                hit("edit.acknowledged");
            } else if operation == "delete" {
                db.mask(&SeriesSelection::new().with_range(2..4))?;
                hit("delete.acknowledged");
            } else {
                db.snapshot(root.join("snapshot"))?;
            }
        }
        _ => panic!("unknown case {point}"),
    }
    panic!("did not reach {point}");
}

fn terminate(root: &Path, point: &str) -> Result<()> {
    let test = concat!(module_path!(), "::process_crashes_recover_complete_batches")
        .split_once("::")
        .unwrap()
        .1;
    let mut proc = Command::new(std::env::current_exe()?)
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, root)
        .env(CUT, point)
        .stdout(std::process::Stdio::null())
        .spawn()?;
    let started = Instant::now();
    let ready = root.join("ready");
    loop {
        if ready.try_exists()? {
            proc.kill()?;
            assert!(!proc.wait()?.success(), "child not killed at {point}");
            return Ok(());
        }
        if let Some(status) = proc.try_wait()? {
            panic!("child exited before {point} with {status}");
        }
        if started.elapsed() > Duration::from_secs(30) {
            let _ = proc.kill();
            let _ = proc.wait();
            panic!("timed out waiting for {point}");
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn verify(db: &Database, want: &[u8]) -> Result<()> {
    let mut numbers = Vec::new();
    let mut text = Vec::new();
    for &n in want {
        let ts = i64::from(n);
        numbers.push(DataPoint::new(ts, ts));
        numbers.push(DataPoint::new(ts, ts + 100));
        text.push(DataPoint::new(ts, format!("batch {n}")));
    }
    assert_eq!(db.query("n").collect()?, numbers);
    assert_eq!(db.query("s").collect()?, text);
    assert_eq!(db.series(&SeriesSelection::new())?.len(), 2);
    Ok(())
}

fn recover(point: &str) -> Result<()> {
    let temp = TempDir::new()?;
    let root = temp.path();
    terminate(root, point)?;
    let mut want = fs::read(root.join("ack"))?;
    let acknowledged = match point.split_once('.').unwrap().0 {
        "wal" if point != "wal.acknowledged" => 1,
        "prefix" => 3,
        "compact" | "retire" | "retention" | "edit" | "delete" | "snapshot" => 4,
        _ => 2,
    };
    assert_eq!(want, (1..=acknowledged).collect::<Vec<_>>(), "{point}");
    match point {
        // A marker rename can survive process death even before the
        // directory sync returns. This batch had no acknowledgement.
        "wal.marker_renamed" | "wal.before_install" | "wal.installed" => {
            want.push(2);
        }
        "periodic.pending" | "unlogged.pending" => {
            want.pop();
        }
        _ if point.starts_with("edit.") && point != "edit.staged" => want = vec![1, 6],
        "delete.renamed" | "delete.acknowledged" => want.retain(|n| !(2..4).contains(n)),
        _ if point.starts_with("retention.") => want.retain(|n| *n >= 3),
        _ => {}
    }
    let snapshot = root.join("snapshot");
    assert_eq!(snapshot.try_exists()?, point == "snapshot.renamed");
    if snapshot.try_exists()? {
        let copy = root.join("restored");
        Database::restore(snapshot, &copy)?;
        let db = Config::new()
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .open(copy)?;
        verify(&db, &want)?;
        db.close()?;
    }
    let (engine, db) = open(root, point, true)?;
    verify(&db, &want)?;
    engine.stop_workers_and_release()?;
    let (_, db) = open(root, point, true)?;
    verify(&db, &want)?;
    db.insert_batch(&batch(9))?;
    db.close()?;
    want.push(9);
    let (_, db) = open(root, point, true)?;
    verify(&db, &want)?;
    db.close()
}

#[test]
fn process_crashes_recover_complete_batches() {
    if let Some(root) = std::env::var_os(CHILD) {
        return child(Path::new(&root), &std::env::var(CUT).unwrap()).unwrap();
    }
    for point in [
        "wal.header",
        "wal.samples_header",
        "wal.appended",
        "wal.synced",
        "wal.marker_synced",
        "wal.marker_renamed",
        "wal.before_install",
        "wal.installed",
        "wal.acknowledged",
        "wal.rotate_start",
        "wal.rotated",
        "periodic.pending",
        "periodic.synced",
        "periodic.idle",
        "unlogged.pending",
        "unlogged.synced",
        "flush.sealed",
        "flush.created",
        "flush.file_synced",
        "flush.manifest",
        "flush.directory_synced",
        "flush.renamed",
        "flush.published",
        "flush.registry",
        "flush.metadata_synced",
        "flush.lane",
        "flush.inventory",
        "flush.installed",
        "reset.created",
        "reset.marker",
        "reset.unlinked",
        "prefix.wal.marker_synced",
        "prefix.wal.marker_renamed",
        "prefix.reset.unlinked",
        "compact.outputs",
        "compact.committed",
        "retire.renamed",
        "compact.retired",
        "retention.staged",
        "retention.committed",
        "retention.removed",
        "edit.staged",
        "edit.renamed",
        "edit.committed",
        "edit.promoted",
        "edit.blob",
        "edit.installed",
        "edit.retired",
        "edit.acknowledged",
        "delete.synced",
        "delete.renamed",
        "delete.acknowledged",
        "snapshot.lanes",
        "snapshot.copied",
        "snapshot.verified",
        "snapshot.renamed",
    ] {
        eprintln!("terminating writer at {point}");
        recover(point).unwrap_or_else(|err| panic!("failed at {point}: {err:?}"));
    }
}

#[test]
fn restored_no_wal_snapshot_recovers_both_lanes_after_interrupted_flush() -> Result<()> {
    let temp = TempDir::new()?;
    let root = temp.path();
    let live = root.join("live");
    let snapshot = root.join("snapshot");
    let point = "flush.published";

    // Two separate flushes leave a blob checkpoint in a later WAL segment.
    // Taking the snapshot with logging off omits the log but retains that checkpoint.
    let cfg = config(root, point, false);
    let db = cfg.clone().open(&live)?;
    db.insert("s", -2, "old 1")?;
    db.flush()?;
    db.insert("s", -1, "old 2")?;
    db.close()?;
    let db = cfg.with_durability(Durability::NoWal).open(&live)?;
    db.snapshot(&snapshot)?;
    db.close()?;
    Database::restore(&snapshot, root.join("db"))?;

    // The child acknowledges two Sync batches, then publishes only the numeric lane.
    terminate(root, point)?;
    assert_eq!(fs::read(root.join("ack"))?, [1, 2]);
    for _ in 0..2 {
        let (_, db) = open(root, point, true)?;
        assert_eq!(
            db.query("n").collect()?,
            [
                DataPoint::new(1, 1_i64),
                DataPoint::new(1, 101_i64),
                DataPoint::new(2, 2_i64),
                DataPoint::new(2, 102_i64)
            ]
        );
        assert_eq!(
            db.query("s").collect()?,
            [
                DataPoint::new(-2, "old 1"),
                DataPoint::new(-1, "old 2"),
                DataPoint::new(1, "batch 1"),
                DataPoint::new(2, "batch 2")
            ]
        );
        db.close()?;
    }
    Ok(())
}
