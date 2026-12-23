use std::fs;
use std::sync::mpsc;
use std::time::Duration;
use tempfile::tempdir;
use tsink::{
    Config, DataPoint, Database, Durability, Result, Row, SeriesSelection, TimestampPrecision,
    TsinkError,
};

#[test]
fn relative_open_stays_with_the_locked_directory() -> Result<()> {
    // Changing cwd affects every thread. Keep it out of the parent test process.
    const CHILD: &str = "TSINK_TEST_RELATIVE_OPEN_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let root = tempdir()?;
        let status = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "relative_open_stays_with_the_locked_directory",
                "--nocapture",
            ])
            .current_dir(root.path())
            .env(CHILD, "1")
            .status()?;
        assert!(status.success());
        return Ok(());
    }

    let original = std::env::current_dir()?;
    let other = original.join("other");
    fs::create_dir_all(other.join("db/wal"))?;
    let db = Database::open("db")?;
    std::env::set_current_dir(&other)?;
    db.insert("events", 1, 42_i64)?;
    assert_eq!(fs::read_dir("db/wal")?.count(), 0);
    db.flush()?;
    db.snapshot("backup")?;
    db.close()?;

    assert_eq!(fs::read_dir("db")?.count(), 1);
    for path in [original.join("db"), other.join("backup")] {
        let db = Database::open(path)?;
        assert_eq!(db.query("events").collect()?, [DataPoint::new(1, 42_i64)]);
        db.close()?;
    }
    Ok(())
}

#[test]
fn opening_a_child_cannot_change_an_existing_database() -> Result<()> {
    let root = tempdir()?;
    let path = root.path().join("live");
    let db = Database::open(&path)?;
    db.insert("events", 1, 42_i64)?;
    let child = path.join("wal/child");
    assert!(matches!(
        Database::open(&child),
        Err(TsinkError::InvalidConfiguration(_))
    ));
    assert!(!child.exists());
    #[cfg(unix)]
    {
        let alias = root.path().join("logs");
        std::os::unix::fs::symlink(path.join("wal"), &alias)?;
        assert!(Database::open(alias.join("child/other")).is_err());
        assert!(!child.exists());
    }
    db.close()?;
    let db = Database::open(&path)?;
    assert_eq!(db.query("events").collect()?, [DataPoint::new(1, 42_i64)]);
    db.close()
}

#[cfg(unix)]
#[test]
fn changing_a_parent_link_does_not_redirect_an_open_database() -> Result<()> {
    use std::os::unix::fs::symlink;
    let root = tempdir()?;
    let current = root.path().join("current");
    let original = root.path().join("first");
    let next = root.path().join("second");
    fs::create_dir(&original)?;
    fs::create_dir_all(next.join("db/wal"))?;
    symlink(&original, &current)?;
    let db = Database::open(current.join("db"))?;
    fs::remove_file(&current)?;
    symlink(&next, &current)?;
    db.insert("events", 1, 42_i64)?;
    assert_eq!(fs::read_dir(next.join("db/wal"))?.count(), 0);
    db.close()?;
    let db = Database::open(original.join("db"))?;
    assert_eq!(db.query("events").collect()?, [DataPoint::new(1, 42_i64)]);
    db.close()
}

#[test]
fn snapshot_captures_unflushed_rows_and_deletes_in_both_lanes() -> Result<()> {
    for mode in [
        Durability::Sync,
        Durability::Periodic(Duration::from_secs(86400)),
        Durability::NoWal,
    ] {
        let root = tempdir()?;
        let db_path = root.path().join("source");
        let copy = root.path().join("new/backup");
        let restore = root.path().join("new/restored");
        let config = Config::new()
            .with_timestamp_precision(TimestampPrecision::Microseconds)
            .with_durability(mode);
        let db = config.clone().open(db_path)?;
        for t in [-1i64, 0, 10] {
            db.insert_batch(&[
                Row::new("n", DataPoint::new(t, t)),
                Row::new("b", DataPoint::new(t, format!("row {t}"))),
            ])?;
        }
        db.delete(&SeriesSelection::new().with_range(0..1))?;
        db.insert("last", 11, true)?;
        db.snapshot(&copy)?;
        db.insert("last", 12, false)?;
        db.delete(&SeriesSelection::new())?;
        db.close()?;
        Database::restore(&copy, &restore)?;
        for path in [&restore, &copy] {
            let reader = config.clone().open(path)?;
            assert_eq!(reader.query("last").collect()?, [DataPoint::new(11, true)]);
            assert_eq!(
                reader.query("n").collect()?,
                [DataPoint::new(-1, -1i64), DataPoint::new(10, 10i64)]
            );
            assert_eq!(
                reader.query("b").collect()?,
                [DataPoint::new(-1, "row -1"), DataPoint::new(10, "row 10")]
            );
            reader.close()?;
        }
    }
    Ok(())
}

#[test]
fn failed_restore_preserves_damaged_backup_and_all_existing_targets() -> Result<()> {
    let root = tempdir()?;
    let db = Database::open(root.path().join("db"))?;
    let snapshot = root.path().join("backup");
    let fresh = root.path().join("fresh");
    db.insert("sample", 1, 3.0)?;
    db.snapshot(&snapshot)?;
    let marker = snapshot.join("wal/wal.published");
    let mut damaged = fs::read(&marker)?;
    damaged[12] ^= 0x40;
    fs::write(&marker, &damaged)?;
    assert!(Database::restore(&snapshot, &fresh).is_err());
    assert!(!fresh.exists());
    assert_eq!(fs::read(&marker)?, damaged);
    assert_eq!(fs::read_dir(root.path())?.count(), 2);
    fs::create_dir(&fresh)?;
    assert!(Database::restore(&snapshot, &fresh).is_err());
    fs::write(fresh.join("mine"), b"original")?;
    assert!(db.snapshot(&fresh).is_err());
    assert!(Database::restore(&snapshot, &fresh).is_err());
    assert_eq!(fs::read(fresh.join("mine"))?, b"original");
    db.close()
}

#[test]
fn nested_paths_and_aliases_cannot_copy_a_database_into_itself() -> Result<()> {
    let root = tempdir()?;
    let source = root.path().join("db");
    let copy = root.path().join("backup");
    let db = Database::open(&source)?;
    assert!(db.snapshot(&source).is_err());
    assert!(db.snapshot(source.join("a/b/c")).is_err());
    assert!(!source.join("a").exists());
    db.snapshot(&copy)?;
    assert!(Database::restore(&copy, &copy).is_err());
    assert!(Database::restore(&copy, copy.join("a/b")).is_err());
    assert!(!copy.join("a").exists());
    #[cfg(unix)]
    {
        let alias = root.path().join("alias");
        std::os::unix::fs::symlink(&source, &alias)?;
        assert!(db.snapshot(alias.join("a/b/c")).is_err());
        assert!(Database::restore(&copy, alias.join("a/b/c")).is_err());
        assert!(!source.join("a").exists());
        let outside = root.path().join("outside");
        fs::write(&outside, b"safe")?;
        std::os::unix::fs::symlink(&outside, copy.join("external"))?;
        assert!(Database::restore(&copy, root.path().join("bad")).is_err());
        assert_eq!(fs::read(outside)?, b"safe");
    }
    db.close()
}

#[test]
fn restore_refuses_an_open_database_as_its_source() -> Result<()> {
    let root = tempdir()?;
    let path = root.path().join("db");
    let fresh = root.path().join("fresh");
    let db = Database::open(&path)?;
    assert!(matches!(
        Database::restore(&path, &fresh),
        Err(TsinkError::DatabaseLocked(_))
    ));
    assert!(!fresh.exists());
    db.close()
}

#[test]
fn snapshots_racing_writes_and_flushes_contain_whole_batches() -> Result<()> {
    let root = tempdir()?;
    let db = Config::new()
        .with_chunk_points(2)
        .open(root.path().join("source"))?;
    let (start, ready) = mpsc::sync_channel(1);
    let writer = {
        let db = db.clone();
        std::thread::spawn(move || -> Result<()> {
            for i in 1..=40i64 {
                db.insert_batch(&[
                    Row::new("sample", DataPoint::new(i, i)),
                    Row::new("event", DataPoint::new(i, i.to_string())),
                ])?;
                if i == 1 {
                    start.send(()).unwrap();
                }
                if i % 2 == 0 {
                    db.flush()?;
                }
            }
            Ok(())
        })
    };
    ready
        .recv_timeout(Duration::from_secs(15))
        .expect("initial batch");
    let mut prior = 0;
    for step in 0..6 {
        let copy = root.path().join(format!("copy-{step}"));
        db.snapshot(&copy)?;
        let reader = Database::open(&copy)?;
        let left = reader.query("sample").collect()?;
        let right = reader.query("event").collect()?;
        assert_eq!(left.len(), right.len());
        assert!(left.len() >= prior && !left.is_empty());
        for (offset, (n, b)) in left.iter().zip(&right).enumerate() {
            let t = offset as i64 + 1;
            assert_eq!(n, &DataPoint::new(t, t));
            assert_eq!(b, &DataPoint::new(t, t.to_string()));
        }
        prior = left.len();
        reader.close()?;
    }
    writer.join().unwrap()?;
    db.close()
}

#[test]
fn disabling_logging_cannot_hide_a_missing_committed_log() -> Result<()> {
    let root = tempdir()?;
    let source = Database::open(root.path().join("source"))?;
    let backup = root.path().join("snapshot");
    source.insert("n", 1, 7_u64)?;
    source.snapshot(&backup)?;
    source.close()?;
    let mut bytes = 0;
    for entry in fs::read_dir(backup.join("wal"))? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "log") {
            bytes += fs::metadata(&path)?.len();
            fs::remove_file(&path)?;
        }
    }
    assert!(bytes > 0);
    assert!(Config::new()
        .with_durability(Durability::NoWal)
        .open(&backup)
        .is_err());
    assert!(Database::open(&backup).is_err());
    Ok(())
}
