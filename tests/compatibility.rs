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
    historical("0.10.2", name)
}

fn historical(version: &str, name: &str) -> TempDir {
    let temp = tempfile::tempdir().unwrap();
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(format!("v{version}"))
        .join(name);
    for (file, data) in files(&source) {
        let path = temp.path().join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, data).unwrap();
    }
    temp
}

fn upgrade(source: &Path, destination: &Path) -> Result<()> {
    let before = files(source);
    assert!(matches!(
        Database::open(source),
        Err(TsinkError::MigrationRequired(_))
    ));
    Database::migrate(source, destination, TimestampPrecision::Nanoseconds)?;
    assert_eq!(before, files(source));
    Ok(())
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
    for version in ["0.8.1", "0.9.0", "0.10.2"] {
        for name in ["clean", "interrupted"] {
            let source = historical(version, name);
            let parent = tempfile::tempdir()?;
            let target = parent.path().join("upgraded");
            let copy = target.as_path();
            upgrade(source.path(), copy)?;
            let db = Database::open(copy)?;
            check_original(&db)?;
            db.insert("new", 12, 99_u64)?;
            db.flush()?;
            db.close()?;
            let db = Database::open(copy)?;
            check_original(&db)?;
            assert_eq!(db.query("new").collect()?, [DataPoint::new(12, 99_u64)]);
            db.close()?;
        }
    }
    Ok(())
}

#[test]
fn log_required_until_successful_recovery() -> Result<()> {
    let source = fixture("interrupted");
    let parent = tempfile::tempdir()?;
    let target = parent.path().join("upgraded");
    let copy = target.as_path();
    upgrade(source.path(), copy)?;
    let before = files(copy);
    let open_without_log = || Config::new().with_durability(Durability::NoWal).open(copy);
    assert!(matches!(
        open_without_log(),
        Err(TsinkError::InvalidConfiguration(_))
    ));
    let after = files(copy);
    assert_eq!(before, after);
    let db = Database::open(copy)?;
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
        let source = fixture("clean");
        let parent = tempfile::tempdir()?;
        let target = parent.path().join("upgraded");
        let copy = target.as_path();
        upgrade(source.path(), copy)?;
        future_version(&copy.join(relative));
        let before = files(copy);
        assert!(matches!(
            Database::open(copy),
            Err(TsinkError::UnsupportedFormat(_))
        ));
        assert_eq!(before, files(copy));
    }
    Ok(())
}

#[test]
fn failed_open_preserves_pending_retirements_in_the_other_lane() -> Result<()> {
    let dir = TempDir::new()?;
    let root = dir.path();
    let db = Database::open(root)?;
    db.insert("events", 1, 9_i64)?;
    db.close()?;
    // A committed retention pass can mark the last segment retired and
    // then be interrupted before removing the directory.
    let numeric = root.join("lane_numeric/segments.current");
    let mut inventory = fs::read(&numeric)?;
    assert_eq!(inventory.len(), 32);
    inventory[9] = 1;
    let end = inventory.len() - 4;
    let checksum = crc32fast::hash(&inventory[..end]);
    inventory[end..].copy_from_slice(&checksum.to_le_bytes());
    fs::write(numeric, inventory)?;

    let blob = root.join("lane_blob/segments.current");
    let original = fs::read(&blob)?;
    future_version(&blob);
    let before = files(root);
    for _ in 0..2 {
        assert!(matches!(
            Database::open(root),
            Err(TsinkError::UnsupportedFormat(_))
        ));
        assert_eq!(files(root), before);
    }
    fs::write(blob, original)?;
    for _ in 0..2 {
        let db = Database::open(root)?;
        assert!(db.query("events").collect()?.is_empty());
        db.close()?;
        assert!(!root
            .join("lane_numeric/segments/L0/seg-0000000000000001")
            .exists());
    }
    Ok(())
}

#[test]
fn invalid_deletions_leave_unpublished_log_bytes_and_missing_indexes_untouched() -> Result<()> {
    let dir = TempDir::new()?;
    let root = dir.path();
    let db = Database::open(root)?;
    db.insert("events", 1, 9_i64)?;
    db.close()?;
    let index = root.join("lane_numeric/segments/L0/seg-0000000000000001/series.bin");
    let series = fs::read(&index)?;
    fs::remove_file(&index)?;
    let log = fs::read_dir(root.join("wal"))?
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "log"))
        .unwrap();
    assert_eq!(fs::metadata(&log)?.len(), 0);
    fs::write(&log, b"unpublished")?;
    let manifest = root.join("lane_numeric/tombstones.bin");
    let original = fs::read(&manifest)?;
    fs::write(&manifest, b"invalid")?;
    let before = files(root);
    for _ in 0..2 {
        assert!(matches!(
            Database::open(root),
            Err(TsinkError::DataCorruption(_))
        ));
        assert!(!index.exists());
        assert_eq!(fs::read(&log)?, b"unpublished");
        assert_eq!(files(root), before);
    }
    fs::write(&manifest, original)?;
    let db = Database::open(root)?;
    assert_eq!(db.query("events").collect()?, [DataPoint::new(1, 9_i64)]);
    assert_eq!(fs::read(index)?, series);
    assert_eq!(fs::metadata(log)?.len(), 0);
    db.close()
}

#[test]
fn valid_checksums_do_not_override_format_invariants() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let db = Database::open(root)?;
    db.insert("events", 1, 9_i64)?;
    db.close()?;
    let inventory = "lane_numeric/segments.current";
    for (name, offset, invalid) in [
        ("tsink.meta", 6, 4),    // unknown precision
        ("tsink.meta", 7, 0x80), // unknown required features
        (inventory, 8, 3),       // unsupported level
        (inventory, 9, 2),       // unknown retirement state
        (inventory, 10, 1),      // reserved field
    ] {
        let path = root.join(name);
        let original = fs::read(&path)?;
        let mut bytes = original.clone();
        bytes[offset] = invalid;
        let end = bytes.len() - 4;
        let crc = crc32fast::hash(&bytes[..end]);
        bytes[end..].copy_from_slice(&crc.to_le_bytes());
        fs::write(&path, bytes)?;
        let before = files(root);
        let result = Database::open(root);
        if name == inventory {
            assert!(matches!(result, Err(TsinkError::DataCorruption(_))));
        } else {
            assert!(matches!(result, Err(TsinkError::UnsupportedFormat(_))));
        }
        assert_eq!(files(root), before);
        fs::write(path, original)?;
    }
    let db = Database::open(root)?;
    assert_eq!(db.query("events").collect()?, [DataPoint::new(1, 9_i64)]);
    db.close()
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
fn recovery_leaves_similarly_named_files_outside_the_wal_protocol() -> Result<()> {
    for name in ["wal-+00000000000000f.log", "wal-000000000000000F.log"] {
        let root = tempfile::tempdir()?;
        Database::open(root.path())?.close()?;
        fs::write(root.path().join("wal").join(name), b"unrelated")?;
        let before = files(root.path());
        assert!(
            matches!(
                Database::open(root.path()),
                Err(TsinkError::UnsupportedFormat(_))
            ),
            "{name}"
        );
        assert_eq!(files(root.path()), before);
    }
    Ok(())
}

#[test]
fn a_legacy_boundary_cannot_truncate_a_current_snapshot() -> Result<()> {
    let root = tempfile::tempdir()?;
    let snapshot = root.path().join("snapshot");
    let db = Database::open(root.path().join("live"))?;
    db.insert("v", 1, 42_i64)?;
    db.snapshot(&snapshot)?;
    db.close()?;

    let path = snapshot.join("wal/wal.published");
    let current = fs::read(&path)?;
    assert_eq!(&current[..4], b"TSW2");
    let mut legacy = b"TSHW".to_vec();
    legacy.extend_from_slice(&current[4..12]); // same segment, before the first frame
    legacy.extend_from_slice(&0_u64.to_le_bytes());
    legacy.extend_from_slice(&crc32fast::hash(&legacy).to_le_bytes());
    fs::write(&path, legacy)?;
    let before = files(&snapshot);
    assert!(matches!(
        Database::open(&snapshot),
        Err(TsinkError::DataCorruption(_))
    ));
    assert_eq!(files(&snapshot), before);
    fs::write(path, current)?;
    let db = Database::open(&snapshot)?;
    assert_eq!(db.query("v").collect()?, [DataPoint::new(1, 42_i64)]);
    db.close()
}

#[test]
fn bad_identity_and_missing_commit_marker_fail_closed() -> Result<()> {
    for relative in ["tsink.meta", "wal/wal.published"] {
        let source = fixture("clean");
        let parent = tempfile::tempdir()?;
        let target = parent.path().join("upgraded");
        let copy = target.as_path();
        upgrade(source.path(), copy)?;
        Database::open(copy)?.close()?;
        let path = copy.join(relative);
        if relative == "tsink.meta" {
            let mut bytes = fs::read(&path)?;
            bytes[6] ^= 1;
            fs::write(path, bytes)?;
        } else {
            fs::remove_file(path)?;
        }
        let before = files(copy);
        assert!(matches!(
            Database::open(copy),
            Err(TsinkError::DataCorruption(_))
        ));
        assert_eq!(before, files(copy));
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

#[cfg(unix)]
#[test]
fn trailing_separators_do_not_bypass_source_link_checks() -> Result<()> {
    let root = TempDir::new()?;
    let live = root.path().join("live");
    let link = root.path().join("alias");
    let dest = root.path().join("copy");
    fs::create_dir(&live)?;
    std::os::unix::fs::symlink(&live, &link)?;
    for path in [link.clone(), link.join(""), link.join(".")] {
        assert!(matches!(
            Database::open(&path),
            Err(TsinkError::UnsupportedFormat(_))
        ));
        assert_eq!(fs::read_dir(&live)?.count(), 0);
    }
    Database::open(&live)?.close()?;
    assert!(Database::restore(link.join(""), &dest).is_err());
    assert!(!dest.exists());
    let legacy = fixture("interrupted");
    let alias = root.path().join("legacy");
    std::os::unix::fs::symlink(legacy.path(), &alias)?;
    assert!(Database::migrate(alias.join(""), &dest, TimestampPrecision::Nanoseconds).is_err());
    assert!(!dest.exists());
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

#[test]
fn previous_release_preserves_sharded_deletions() -> Result<()> {
    let source = fixture("deleted");
    let out = tempfile::tempdir()?;
    let path = out.path().join("converted");
    upgrade(source.path(), &path)?;
    let db = Database::open(&path)?;
    db.insert("counter", -4, 12u64)?;
    assert_eq!(db.query("counter").collect()?, [DataPoint::new(0, 1u64)]);
    db.close()
}

#[test]
fn migration_rejects_orphaned_legacy_deletion_shards() -> Result<()> {
    let source = fixture("deleted");
    for lane in ["lane_numeric", "lane_blob"] {
        fs::remove_file(source.path().join(lane).join("tombstones.json"))?;
    }
    let before = files(source.path());
    let out = tempfile::tempdir()?;
    let dest = out.path().join("converted");
    let err = Database::migrate(source.path(), &dest, TimestampPrecision::Nanoseconds)
        .expect_err("an incomplete backup must not be published");
    assert!(
        matches!(err, TsinkError::DataCorruption(ref message) if message.contains("tombstones.json")),
        "{err:?}"
    );
    assert_eq!(files(source.path()), before);
    assert_eq!(fs::read_dir(out.path())?.count(), 0);
    Ok(())
}

#[test]
fn migration_rejects_missing_segments_listed_in_a_legacy_catalog() -> Result<()> {
    let source = fixture("clean");
    fs::remove_dir_all(source.path().join("lane_numeric/segments"))?;
    let before = files(source.path());
    let out = tempfile::tempdir()?;
    let dest = out.path().join("converted");
    let err = Database::migrate(source.path(), &dest, TimestampPrecision::Nanoseconds)
        .expect_err("an incomplete backup must not be published");
    assert!(
        matches!(err, TsinkError::DataCorruption(ref message) if message.contains("seg-0000000000000001")),
        "{err:?}"
    );
    assert_eq!(files(source.path()), before);
    assert_eq!(fs::read_dir(out.path())?.count(), 0);
    Ok(())
}

#[test]
fn interrupted_or_invalid_conversion_preserves_the_source() -> Result<()> {
    for version in ["0.8.1", "0.9.0", "0.10.2"] {
        let source = historical(version, "clean");
        let root = tempfile::tempdir()?;
        let path = root.path().join("upgraded");
        let bad = source
            .path()
            .join("lane_numeric/segments/L0/seg-0000000000000001/chunks.bin");
        let mut bytes = fs::read(&bad)?;
        bytes[17] ^= 1;
        fs::write(&bad, bytes)?;
        let before = files(source.path());
        assert!(Database::migrate(source.path(), &path, TimestampPrecision::Nanoseconds).is_err());
        assert!(!path.exists());
        assert_eq!(before, files(source.path()));
        assert_eq!(fs::read_dir(root.path())?.count(), 0);
    }
    Ok(())
}

#[test]
fn missing_database_identity_never_enables_a_downgrade() -> Result<()> {
    let root = tempfile::tempdir()?;
    let db = Database::open(root.path())?;
    db.insert("v", 1, 0i64)?;
    db.close()?;
    fs::remove_file(root.path().join("tsink.meta"))?;
    let before = files(root.path());
    assert!(matches!(
        Database::open(root.path()),
        Err(TsinkError::DataCorruption(_))
    ));
    let out = tempfile::tempdir()?;
    assert!(Database::migrate(
        root.path(),
        out.path().join("upgraded"),
        TimestampPrecision::Seconds
    )
    .is_err());
    assert_eq!(before, files(root.path()));
    Ok(())
}

#[test]
fn an_index_header_is_insufficient_evidence_for_a_migration() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::write(dir.path().join("series_index.bin"), b"RIDX\x02\0")?;
    let out = tempfile::tempdir()?;
    let before = files(dir.path());
    let dest = out.path().join("converted");
    assert!(Database::migrate(dir.path(), &dest, TimestampPrecision::Seconds).is_err());
    assert!(!dest.exists());
    assert_eq!(files(dir.path()), before);
    Ok(())
}

#[test]
fn recovery_removes_only_reserved_temporary_files_after_success() -> Result<()> {
    let dir = TempDir::new()?;
    let root = dir.path();
    let db = Database::open(root)?;
    db.insert("m", 1, 42_i64)?;
    db.close()?;
    let lane = root.join("lane_numeric");
    let segment = fs::read_dir(lane.join("segments/L0"))?
        .next()
        .unwrap()?
        .path();
    let delta = root.join("series_index.delta.d");
    fs::create_dir_all(&delta)?;
    let scratch = [
        root.join(".tsink.meta.tmp-13-000000000000000a"),
        root.join(".series_index.catalog.tmp-13-000000000000000b"),
        lane.join(".tombstones.bin.tmp-13-000000000000000c"),
        lane.join(".segments.current.tmp-13-000000000000000d"),
        segment.join(".postings.bin.tmp-13-000000000000000e"),
        delta.join(".delta-0000000000000012.bin.tmp-13-000000000000000f"),
    ];
    let unrelated = [
        root.join(".tsink.meta.tmp-me"),
        root.join(".series_index.bin.tmp-+13-000000000000000a"),
        root.join(".series_index.bin.tmp-013-000000000000000a"),
        lane.join(".other.tmp-13-000000000000000f"),
        lane.join(".segments.current.tmp-13-000000000000000F"),
    ];
    for path in scratch.iter().chain(&unrelated) {
        fs::write(path, b"test")?;
    }
    let extra = segment.join(".postings.bin.tmp-personal");
    fs::write(&extra, b"preserve")?;
    assert!(matches!(
        Database::open(root),
        Err(TsinkError::UnsupportedFormat(_))
    ));
    assert_eq!(fs::read(&extra)?, b"preserve");
    for path in &scratch {
        assert!(path.try_exists()?);
    }
    fs::remove_file(extra)?;
    let db = Database::open(root)?;
    assert_eq!(db.query("m").collect()?, vec![DataPoint::new(1, 42_i64)]);
    for path in scratch {
        assert!(!path.try_exists()?, "{}", path.display());
    }
    for path in unrelated {
        assert_eq!(fs::read(path)?, b"test");
    }
    db.close()
}
