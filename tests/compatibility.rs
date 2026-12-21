use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use tempfile::TempDir;
use tsink::{
    Config, DataPoint, Database, Durability, Label, Result, TimestampPrecision, TsinkError,
};

type Files = BTreeMap<PathBuf, Vec<u8>>;

fn files(path: &Path) -> Files {
    let mut result = Files::new();
    let mut dirs = vec![path.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                dirs.push(entry.path());
            } else {
                result.insert(
                    entry.path().strip_prefix(path).unwrap().into(),
                    fs::read(entry.path()).unwrap(),
                );
            }
        }
    }
    result
}

fn fixture(name: &str) -> TempDir {
    let temp = tempfile::tempdir().unwrap();
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/v0.10.2")
        .join(name);
    for (file, data) in files(&source) {
        let path = temp.path().join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, data).unwrap();
    }
    temp
}

fn check_original(db: &Database) -> Result<()> {
    assert_eq!(
        db.query("counter").collect()?,
        [DataPoint::new(-5, u64::MAX), DataPoint::new(0, 1u64)]
    );
    assert_eq!(
        db.query("wind")
            .labels(&[Label::new("station", "north")])
            .collect()?,
        [DataPoint::new(99, 42.5)]
    );
    assert_eq!(
        db.query("packet").collect()?,
        [DataPoint::new(7, vec![0, 1, 2, 3u8])]
    );
    assert_eq!(db.query("ok").collect()?, [DataPoint::new(-3, true)]);
    assert_eq!(db.query("delta").collect()?, [DataPoint::new(-2, i64::MIN)]);
    Ok(())
}

#[test]
fn previous_release_with_or_without_replay() -> Result<()> {
    for name in ["clean", "interrupted"] {
        let copy = fixture(name);
        let db = Database::open(copy.path())?;
        check_original(&db)?;
        db.insert("new", 12, 99_u64)?;
        db.flush()?;
        db.close()?;
        let db = Database::open(copy.path())?;
        check_original(&db)?;
        assert_eq!(db.query("new").collect()?, [DataPoint::new(12, 99_u64)]);
        db.close()?;
    }
    Ok(())
}

#[test]
fn log_required_until_successful_recovery() -> Result<()> {
    let copy = fixture("interrupted");
    let before = files(copy.path());
    let open_without_log = || {
        Config::new()
            .with_durability(Durability::NoWal)
            .open(copy.path())
    };
    assert!(matches!(
        open_without_log(),
        Err(TsinkError::InvalidConfiguration(_))
    ));
    let mut after = files(copy.path());
    after.remove(Path::new(".tsink.lock"));
    assert_eq!(before, after);
    let db = Database::open(copy.path())?;
    check_original(&db)?;
    db.close()?;
    let db = open_without_log()?;
    check_original(&db)?;
    db.close()
}

#[test]
fn precision_is_part_of_the_directory_identity() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("nested/path/db");
    let config = Config::new().with_timestamp_precision(TimestampPrecision::Microseconds);
    let db = config.clone().open(&path)?;
    db.insert("sample", 1, 2.0)?;
    db.close()?;
    let before = files(&path);
    assert!(matches!(
        Database::open(&path),
        Err(TsinkError::InvalidConfiguration(_))
    ));
    assert_eq!(files(&path), before);
    let db = config.open(&path)?;
    assert_eq!(db.query("sample").collect()?, [DataPoint::new(1, 2.0)]);
    db.close()
}

fn future_version(path: &Path) {
    let mut bytes = fs::read(path).unwrap();
    let crc = bytes.len() - 4;
    bytes[4..6].copy_from_slice(&0xffff_u16.to_le_bytes());
    let checksum = crc32fast::hash(&bytes[..crc]);
    bytes[crc..].copy_from_slice(&checksum.to_le_bytes());
    fs::write(path, bytes).unwrap();
}

#[test]
fn unsupported_formats_do_not_change_existing_files() -> Result<()> {
    for relative in [
        "tsink.meta",
        "lane_numeric/segments/L0/seg-0000000000000001/manifest.bin",
    ] {
        let copy = fixture("clean");
        if relative == "tsink.meta" {
            Database::open(copy.path())?.close()?;
        }
        future_version(&copy.path().join(relative));
        let before = files(copy.path());
        assert!(matches!(
            Database::open(copy.path()),
            Err(TsinkError::UnsupportedFormat(_))
        ));
        assert_eq!(before, files(copy.path()));
    }
    Ok(())
}

#[test]
fn incompatible_log_names_levels_and_unrelated_contents_are_refused() -> Result<()> {
    for file in [
        "unrelated",
        "wal/wal.log",
        "wal/wal-123.log",
        "lane_numeric/segments/L3/manifest.bin",
    ] {
        let copy = fixture("clean");
        let bad = copy.path().join(file);
        fs::create_dir_all(bad.parent().unwrap())?;
        fs::write(&bad, b"unrecognized")?;
        let before = files(copy.path());
        assert!(
            matches!(
                Database::open(copy.path()),
                Err(TsinkError::UnsupportedFormat(_))
            ),
            "{file}"
        );
        assert_eq!(before, files(copy.path()));
    }
    Ok(())
}

#[test]
fn bad_identity_and_missing_commit_marker_fail_closed() -> Result<()> {
    for relative in ["tsink.meta", "wal/wal.published"] {
        let copy = fixture("clean");
        Database::open(copy.path())?.close()?;
        let path = copy.path().join(relative);
        if relative == "tsink.meta" {
            let mut bytes = fs::read(&path)?;
            bytes[6] ^= 1;
            fs::write(path, bytes)?;
        } else {
            fs::remove_file(path)?;
        }
        let before = files(copy.path());
        assert!(matches!(
            Database::open(copy.path()),
            Err(TsinkError::DataCorruption(_))
        ));
        assert_eq!(before, files(copy.path()));
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn opening_refuses_to_follow_links() -> Result<()> {
    let outside = tempfile::tempdir()?;
    let victim = outside.path().join("other-db");
    fs::write(&victim, b"precious")?;
    for link in [
        ".tsink.lock",
        "wal/wal.published.tmp",
        "lane_blob/segments/link",
    ] {
        let copy = fixture("interrupted");
        let path = copy.path().join(link);
        fs::create_dir_all(path.parent().unwrap())?;
        std::os::unix::fs::symlink(&victim, &path)?;
        assert!(matches!(
            Database::open(copy.path()),
            Err(TsinkError::UnsupportedFormat(_))
        ));
        assert_eq!(fs::read(&victim)?, b"precious");
    }
    Ok(())
}

#[test]
fn recovery_removes_abandoned_staging_but_refuses_unknown_files() -> tsink::Result<()> {
    let temp = tempfile::tempdir()?;
    let db = tsink::Database::open(temp.path())?;
    db.insert("events", 1, 5_i64)?;
    db.close()?;
    let abandoned = temp
        .path()
        .join("lane_numeric/segments/L0/.tmp-seg-0000000000000002");
    fs::create_dir_all(&abandoned)?;
    fs::write(abandoned.join("chunks.bin"), b"partial")?;
    fs::write(abandoned.join("personal"), b"preserve")?;
    assert!(tsink::Database::open(temp.path()).is_err());
    assert_eq!(fs::read(abandoned.join("personal"))?, b"preserve");
    fs::remove_file(abandoned.join("personal"))?;
    let reopened = tsink::Database::open(temp.path())?;
    assert!(!abandoned.exists());
    assert_eq!(reopened.query("events").collect()?.len(), 1);
    reopened.close()
}

#[test]
fn missing_committed_roots_and_damaged_inventories_cannot_reopen_as_empty() -> Result<()> {
    for case in 0..4 {
        let temp = TempDir::new()?;
        let path = temp.path();
        let db = Database::open(path)?;
        db.insert("cpu", 1, 1_i64)?;
        db.insert("load", 1, "one".to_owned())?;
        db.close()?;
        let lane = path.join("lane_numeric");
        let catalog = lane.join("segments.current");
        match case {
            0 => fs::remove_dir_all(lane.join("segments"))?,
            1 => fs::remove_file(catalog)?,
            2 => fs::remove_dir_all(lane)?,
            _ => {
                let mut bytes = fs::read(&catalog)?;
                bytes[8] ^= 0x40;
                fs::write(catalog, bytes)?;
            }
        }
        let damaged = files(path);
        for _ in 0..2 {
            assert!(
                matches!(Database::open(path), Err(TsinkError::DataCorruption(_))),
                "case {case}"
            );
            assert_eq!(files(path), damaged);
        }
    }
    Ok(())
}
