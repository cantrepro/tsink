use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use tempfile::TempDir;
use tsink::{
    Config, DataPoint, Database, Durability, Label, Result, Row, SeriesSelection,
    TimestampPrecision, TsinkError,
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

fn write_samples(db: &Database) -> Result<()> {
    db.insert_batch(&[
        Row::new("counter", DataPoint::new(-5, u64::MAX)),
        Row::new("counter", DataPoint::new(0, 1_u64)),
        Row::with_labels(
            "wind",
            vec![Label::new("station", "north")],
            DataPoint::new(99, 42.5),
        ),
        Row::new("packet", DataPoint::new(7, vec![0, 1, 2, 3_u8])),
        Row::new("ok", DataPoint::new(-3, true)),
        Row::new("delta", DataPoint::new(-2, i64::MIN)),
    ])
}

fn closed_database() -> Result<TempDir> {
    let dir = TempDir::new()?;
    let db = Database::open(dir.path())?;
    write_samples(&db)?;
    db.close()?;
    Ok(dir)
}

fn check_samples(db: &Database) -> Result<()> {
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
fn typed_samples_survive_snapshot_restore_and_new_writes() -> Result<()> {
    for flush_first in [false, true] {
        let parent = TempDir::new()?;
        let live = Database::open(parent.path().join("live"))?;
        write_samples(&live)?;
        if flush_first {
            live.flush()?;
        }
        let snapshot = parent.path().join("snapshot");
        live.snapshot(&snapshot)?;
        live.close()?;
        let before = files(&snapshot);
        let copy = parent.path().join("restored");
        Database::restore(&snapshot, &copy)?;
        let db = Database::open(&copy)?;
        check_samples(&db)?;
        db.insert("new", 12, 99_u64)?;
        db.flush()?;
        db.close()?;
        let db = Database::open(&copy)?;
        check_samples(&db)?;
        assert_eq!(db.query("new").collect()?, [DataPoint::new(12, 99_u64)]);
        db.close()?;
        assert_eq!(files(&snapshot), before);
    }
    Ok(())
}

#[test]
fn disabling_the_log_requires_recovery_of_an_unpublished_tail() -> Result<()> {
    let dir = closed_database()?;
    let copy = dir.path();
    let log = fs::read_dir(copy.join("wal"))?
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "log"))
        .unwrap();
    assert_eq!(fs::metadata(&log)?.len(), 0);
    fs::write(&log, b"partial write")?;
    let before = files(copy);
    let open_without_log = || Config::new().with_durability(Durability::NoWal).open(copy);
    assert!(matches!(
        open_without_log(),
        Err(TsinkError::InvalidConfiguration(_))
    ));
    assert_eq!(before, files(copy));
    let db = Database::open(copy)?;
    check_samples(&db)?;
    db.close()?;
    let db = open_without_log()?;
    check_samples(&db)?;
    db.close()
}

#[test]
fn precision_is_part_of_the_directory_identity() -> Result<()> {
    let temp = TempDir::new()?;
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
        let dir = closed_database()?;
        let copy = dir.path();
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
    let dir = TempDir::new()?;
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
fn a_nonempty_directory_without_an_identity_is_preserved() -> Result<()> {
    for file in [
        "unrelated",
        "series_index.bin",
        "wal/wal-0000000000000000.log",
        "lane_numeric/segments/L0/seg-0000000000000001/chunks.bin",
        ".tsink.meta.tmp-personal",
    ] {
        let root = TempDir::new()?;
        let bad = root.path().join(file);
        fs::create_dir_all(bad.parent().unwrap())?;
        fs::write(&bad, b"preserve")?;
        let before = files(root.path());
        for policy in [Durability::Sync, Durability::NoWal] {
            assert!(
                matches!(
                    Config::new().with_durability(policy).open(root.path()),
                    Err(TsinkError::UnsupportedFormat(_))
                ),
                "{file}"
            );
            assert_eq!(before, files(root.path()));
        }
    }
    Ok(())
}

#[test]
fn interrupted_initialization_can_resume_without_adopting_data() -> Result<()> {
    let root = TempDir::new()?;
    fs::write(root.path().join(".tsink.lock"), b"")?;
    let temporary = root.path().join(".tsink.meta.tmp-1-0000000000000001");
    fs::write(&temporary, b"partial")?;
    let db = Database::open(root.path())?;
    assert!(!temporary.exists());
    assert!(db.series(&SeriesSelection::new())?.is_empty());
    write_samples(&db)?;
    db.close()?;
    let db = Database::open(root.path())?;
    check_samples(&db)?;
    db.close()
}

#[test]
fn unknown_segment_levels_are_preserved() -> Result<()> {
    let dir = closed_database()?;
    let level = dir.path().join("lane_numeric/segments/L3");
    fs::create_dir(&level)?;
    fs::write(level.join("manifest.bin"), b"preserve")?;
    let before = files(dir.path());
    assert!(matches!(
        Database::open(dir.path()),
        Err(TsinkError::UnsupportedFormat(_))
    ));
    assert_eq!(files(dir.path()), before);
    Ok(())
}

#[test]
fn recovery_refuses_noncanonical_log_names_without_modifying_them() -> Result<()> {
    for name in [
        "wal-.log",
        "wal-123.log",
        "wal-+00000000000000f.log",
        "wal-000000000000000F.log",
    ] {
        let root = TempDir::new()?;
        Database::open(root.path())?.close()?;
        fs::write(root.path().join("wal").join(name), b"unrelated")?;
        let before = files(root.path());
        for policy in [Durability::Sync, Durability::NoWal] {
            assert!(
                matches!(
                    Config::new().with_durability(policy).open(root.path()),
                    Err(TsinkError::UnsupportedFormat(_))
                ),
                "{name}"
            );
            assert_eq!(files(root.path()), before);
        }
    }
    Ok(())
}

#[test]
fn invalid_commit_markers_cannot_truncate_a_snapshot() -> Result<()> {
    let root = TempDir::new()?;
    let snapshot = root.path().join("snapshot");
    let db = Database::open(root.path().join("live"))?;
    db.insert("v", 1, 42_i64)?;
    db.snapshot(&snapshot)?;
    db.close()?;

    let path = snapshot.join("wal/wal.published");
    let current = fs::read(&path)?;
    assert_eq!(&current[..4], b"TSW2");
    let mut unknown = current[..40].to_vec();
    unknown[..4].copy_from_slice(b"????");
    for mut invalid in [current[..20].to_vec(), unknown] {
        // Even a matching checksum cannot make a malformed boundary safe.
        invalid.extend_from_slice(&crc32fast::hash(&invalid).to_le_bytes());
        fs::write(&path, invalid)?;
        let before = files(&snapshot);
        assert!(matches!(
            Database::open(&snapshot),
            Err(TsinkError::DataCorruption(_))
        ));
        assert_eq!(files(&snapshot), before);
    }
    fs::write(path, current)?;
    let db = Database::open(&snapshot)?;
    assert_eq!(db.query("v").collect()?, [DataPoint::new(1, 42_i64)]);
    db.close()
}

#[test]
fn bad_identity_and_missing_commit_marker_fail_closed() -> Result<()> {
    for relative in ["tsink.meta", "wal/wal.published"] {
        let dir = closed_database()?;
        let copy = dir.path();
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
fn initialization_rejects_hard_links_before_creating_files() -> Result<()> {
    let outside = TempDir::new()?;
    let source = outside.path().join("other");
    fs::write(&source, b"preserve")?;
    for name in [".tsink.lock", ".tsink.meta.tmp-1-0000000000000001"] {
        let root = TempDir::new()?;
        fs::hard_link(&source, root.path().join(name))?;
        let before = files(root.path());
        assert!(matches!(
            Database::open(root.path()),
            Err(TsinkError::UnsupportedFormat(_))
        ));
        assert_eq!(files(root.path()), before);
        assert_eq!(fs::read(&source)?, b"preserve");
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn opening_refuses_to_follow_links() -> Result<()> {
    let outside = TempDir::new()?;
    let victim = outside.path().join("other-db");
    fs::write(&victim, b"precious")?;
    for link in [
        ".tsink.lock",
        "wal/wal.published.tmp",
        "lane_blob/segments/link",
    ] {
        let copy = closed_database()?;
        let path = copy.path().join(link);
        if link == ".tsink.lock" {
            fs::remove_file(&path)?;
        }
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
    Ok(())
}

#[test]
fn recovery_removes_abandoned_staging_but_refuses_unknown_files() -> Result<()> {
    let temp = TempDir::new()?;
    let db = Database::open(temp.path())?;
    db.insert("events", 1, 5_i64)?;
    db.close()?;
    let abandoned = temp
        .path()
        .join("lane_numeric/segments/L0/.tmp-seg-0000000000000002");
    fs::create_dir_all(&abandoned)?;
    fs::write(abandoned.join("chunks.bin"), b"partial")?;
    fs::write(abandoned.join("personal"), b"preserve")?;
    assert!(Database::open(temp.path()).is_err());
    assert_eq!(fs::read(abandoned.join("personal"))?, b"preserve");
    fs::remove_file(abandoned.join("personal"))?;
    let reopened = Database::open(temp.path())?;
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
fn permanent_masks_survive_a_reopen_and_reject_later_writes() -> Result<()> {
    let dir = closed_database()?;
    let db = Database::open(dir.path())?;
    db.mask(
        &SeriesSelection::new()
            .with_metric("counter")
            .with_range(-5..0),
    )?;
    db.close()?;
    let db = Database::open(dir.path())?;
    assert!(matches!(
        db.insert("counter", -4, 12_u64),
        Err(TsinkError::RangeMasked { timestamp: -4 })
    ));
    assert_eq!(db.query("counter").collect()?, [DataPoint::new(0, 1_u64)]);
    db.close()
}

#[test]
fn an_incomplete_deletion_store_cannot_resurrect_hidden_samples() -> Result<()> {
    for remove_manifest in [true, false] {
        let dir = closed_database()?;
        let db = Database::open(dir.path())?;
        db.mask(&SeriesSelection::new().with_metric("counter"))?;
        db.close()?;
        let lane = dir.path().join("lane_numeric");
        if remove_manifest {
            fs::remove_file(lane.join("tombstones.bin"))?;
        } else {
            let shards = lane.join("tombstones.bin.store/shards");
            let file = fs::read_dir(shards)?.next().unwrap()?.path();
            fs::remove_file(file)?;
        }
        let before = files(dir.path());
        assert!(matches!(
            Database::open(dir.path()),
            Err(TsinkError::DataCorruption(_) | TsinkError::IoWithPath { .. })
        ));
        assert_eq!(files(dir.path()), before);
    }
    Ok(())
}

#[test]
fn invalid_deletion_records_leave_the_committed_store_untouched() -> Result<()> {
    let dir = TempDir::new()?;
    let root = dir.path();
    let db = Database::open(root)?;
    db.insert("counter", 1, 42)?;
    db.mask(&SeriesSelection::new().with_range(0..2))?;
    db.close()?;

    let shards = root.join("lane_numeric/tombstones.bin.store/shards");
    let file = fs::read_dir(shards)?.next().unwrap()?.path();
    let original = fs::read(&file)?;
    let body = &original[..original.len() - 4];
    let mut bad_count = body.to_vec();
    // The range count follows the 24-byte header and 8-byte series ID.
    bad_count[32..36].copy_from_slice(&u32::MAX.to_le_bytes());
    let mut trailing = body.to_vec();
    trailing.push(1);
    let mut reversed = body.to_vec();
    reversed[body.len() - 8..].copy_from_slice(&(-1_i64).to_le_bytes());
    for mut bytes in [
        bad_count,
        trailing,
        reversed,
        body[..body.len() - 1].to_vec(),
    ] {
        bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
        fs::write(&file, bytes)?;
        let before = files(root);
        assert!(matches!(
            Database::open(root),
            Err(TsinkError::DataCorruption(_))
        ));
        assert_eq!(files(root), before);
    }
    fs::write(file, original)?;
    let db = Database::open(root)?;
    assert!(db.query("counter").latest()?.is_none());
    db.close()
}

#[test]
fn failed_restore_never_changes_its_source_or_publishes_a_partial_copy() -> Result<()> {
    for missing in [false, true] {
        let source = closed_database()?;
        let root = TempDir::new()?;
        let destination = root.path().join("restored");
        let segments = source.path().join("lane_numeric/segments");
        if missing {
            fs::remove_dir_all(segments)?;
        } else {
            let bad = segments.join("L0/seg-0000000000000001/chunks.bin");
            let mut bytes = fs::read(&bad)?;
            bytes[17] ^= 1;
            fs::write(&bad, bytes)?;
        }
        let before = files(source.path());
        assert!(Database::restore(source.path(), &destination).is_err());
        assert_eq!(files(source.path()), before);
        assert_eq!(fs::read_dir(root.path())?.count(), 0);
    }
    Ok(())
}

#[test]
fn missing_database_identity_prevents_reinitialization() -> Result<()> {
    let root = closed_database()?;
    fs::remove_file(root.path().join("tsink.meta"))?;
    let before = files(root.path());
    assert!(matches!(
        Database::open(root.path()),
        Err(TsinkError::DataCorruption(_))
    ));
    let out = TempDir::new()?;
    let copy = out.path().join("copy");
    assert!(Database::restore(root.path(), &copy).is_err());
    assert!(!copy.exists());
    assert_eq!(before, files(root.path()));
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

#[test]
fn truncated_chunk_files_are_rejected_before_mapping() -> Result<()> {
    let dir = closed_database()?;
    let root = dir.path().canonicalize()?;
    let segment = root.join("lane_numeric/segments/L0/seg-0000000000000001");
    let chunks = segment.join("chunks.bin");
    let intact = fs::read(&chunks)?;
    for length in [0, 1, intact.len() - 1] {
        fs::write(&chunks, &intact[..length])?;
        let before = files(&root);
        let error = Database::open(&root).err().unwrap();
        assert!(matches!(error, TsinkError::DataCorruption(_)), "{error}");
        assert!(
            error.to_string().contains(&segment.display().to_string()),
            "{error}"
        );
        assert_eq!(files(&root), before);
    }
    fs::write(&chunks, intact)?;
    let db = Database::open(&root)?;
    check_samples(&db)?;
    db.close()
}

#[test]
#[ignore = "exercises full-size 64 MiB series keys and deletion shards"]
fn deletion_shards_can_exceed_the_write_budget() -> Result<()> {
    // A one-byte metric and its record fields cost 13 bytes. Each label
    // including its four-byte name and two lengths costs 16 KiB, less
    // those first 13 bytes on the first label.
    for count in [4096, 2048] {
        let dir = TempDir::new()?;
        let root = dir.path().join("db");
        let labels = (0..count)
            .map(|i| {
                let len = 16 * 1024 - 8 - if i == 0 { 13 } else { 0 };
                Label::new(format!("{i:04}"), "x".repeat(len))
            })
            .collect::<Vec<_>>();
        let db = Database::open(&root)?;
        db.insert_labeled("a", &labels, 1, 42)?;
        if count == 2048 {
            // Series IDs 1 and 257 occupy the same deletion shard. Delete
            // the two 32 MiB keys separately to exercise the merge path.
            let rows = (0..255)
                .map(|i| Row::new(format!("other-{i}"), DataPoint::new(1, 0)))
                .collect::<Vec<_>>();
            db.insert_batch(&rows)?;
            db.insert_labeled("b", &labels, 1, "event")?;
        }
        db.flush()?;
        db.close()?;
        drop(db);

        let db = Database::open(&root)?;
        let delete = |metric| db.mask(&SeriesSelection::new().with_metric(metric));
        assert_eq!(delete("a")?.tombstones_applied, 1);
        if count == 2048 {
            assert_eq!(delete("b")?.tombstones_applied, 1);
        }
        let backup = dir.path().join("backup");
        db.snapshot(&backup)?;
        db.close()?;
        drop(db);
        let restored = dir.path().join("restored");
        Database::restore(&backup, &restored)?;
        for path in [root, restored] {
            let db = Database::open(path)?;
            assert!(matches!(
                db.insert_labeled("a", &labels, 1, 43),
                Err(TsinkError::RangeMasked { timestamp: 1 })
            ));
            assert!(db.query("a").labels(&labels).latest()?.is_none());
            if count == 2048 {
                assert!(db.query("b").labels(&labels).latest()?.is_none());
                assert_eq!(db.query("other-0").latest()?, Some(DataPoint::new(1, 0)));
            }
            db.close()?;
        }
    }
    Ok(())
}

#[test]
#[ignore = "uses several GiB of RAM to cross the 512 MiB registry boundary"]
fn registry_crosses_metadata_limit_after_acknowledged_batches() -> Result<()> {
    let root = TempDir::new()?;
    // The v3 logical index for these keys is 79 + 32768 * (16352 + 32)
    // bytes, just 79 bytes over the single-frame limit before compression.
    let labels = |id| [Label::new("sensor", format!("{id:016352}"))];
    let db = Database::open(root.path())?;
    for batch in 0..32_i64 {
        let rows = (batch * 1024..(batch + 1) * 1024)
            .map(|i| Row::with_labels("m", labels(i).into(), DataPoint::new(1, i)))
            .collect::<Vec<_>>();
        db.insert_batch(&rows)?;
        db.flush()?;
    }
    db.close()?;
    drop(db);
    for _ in 0..2 {
        let db = Database::open(root.path())?;
        assert_eq!(db.stats().series, 32768);
        for i in [0, 16384, 32767] {
            assert_eq!(
                db.query("m").labels(&labels(i)).latest()?,
                Some(DataPoint::new(1, i))
            );
        }
        db.close()?;
    }
    Ok(())
}

#[test]
fn existing_only_never_adopts_or_creates_a_directory() -> Result<()> {
    let temp = TempDir::new()?;
    let root = temp.path();
    fs::write(root.join("file"), b"keep")?;
    for name in ["empty", "unrelated", "lock-only", "incomplete"] {
        fs::create_dir(root.join(name))?;
    }
    fs::write(root.join("unrelated/file"), b"keep me")?;
    fs::write(root.join("lock-only/.tsink.lock"), b"")?;
    fs::write(
        root.join("incomplete/.tsink.meta.tmp-1-0000000000000001"),
        b"interrupted",
    )?;
    let before = files(root);
    for relative in [
        "nested/missing/db",
        "missing",
        "file",
        "file/db",
        "empty",
        "unrelated",
        "lock-only",
        "incomplete",
    ] {
        let path = root.join(relative);
        assert!(Config::new().open_existing(&path).is_err(), "{relative}");
        assert_eq!(files(root), before, "{relative}");
        assert!(!root.join("nested").exists());
        assert!(!root.join("missing").exists());
        for (name, count) in [
            ("empty", 0),
            ("unrelated", 1),
            ("lock-only", 1),
            ("incomplete", 1),
        ] {
            assert_eq!(fs::read_dir(root.join(name))?.count(), count, "{relative}");
        }
    }
    // Ordinary open retains both initialization and interrupted-first-open semantics.
    for relative in ["nested/missing/db", "empty", "lock-only", "incomplete"] {
        let path = root.join(relative);
        Config::new().open(&path)?.close()?;
        let db = Config::new().open_existing(&path)?;
        assert_eq!(db.stats().series, 0);
        db.close()?;
    }
    Ok(())
}

#[test]
fn existing_only_checks_identity_format_and_required_files_without_reinitializing() -> Result<()> {
    for damaged in [
        "tsink.meta",
        "future",
        ".tsink.lock",
        "wal/wal.published",
        "lane_numeric/tombstones.bin",
    ] {
        let dir = closed_database()?;
        let root = dir.path();
        if damaged == "future" {
            future_version(&root.join("tsink.meta"));
        } else {
            fs::remove_file(root.join(damaged))?;
        }
        let before = files(root);
        assert!(Config::new().open_existing(root).is_err(), "{damaged}");
        assert_eq!(files(root), before);
    }
    let dir = closed_database()?;
    let identity = dir.path().join("tsink.meta");
    let original = fs::read(&identity)?;
    fs::write(&identity, b"bad")?;
    let before = files(dir.path());
    assert!(matches!(
        Config::new().open_existing(dir.path()),
        Err(TsinkError::DataCorruption(_))
    ));
    assert_eq!(files(dir.path()), before);
    fs::write(identity, original)?;
    let before = files(dir.path());
    let wrong = Config::new().with_timestamp_precision(TimestampPrecision::Seconds);
    assert!(matches!(
        wrong.open_existing(dir.path()),
        Err(TsinkError::InvalidConfiguration(_))
    ));
    assert_eq!(files(dir.path()), before);
    let db = Config::new().open_existing(dir.path())?;
    check_samples(&db)?;
    db.close()
}

#[test]
fn existing_only_recovers_a_restored_log_and_releases_the_lock_on_failure() -> Result<()> {
    let temp = TempDir::new()?;
    let live = Database::open(temp.path().join("live"))?;
    write_samples(&live)?;
    let backup = temp.path().join("backup");
    live.snapshot(&backup)?;
    live.close()?;
    let copy = temp.path().join("working");
    Database::restore(&backup, &copy)?;
    let log = fs::read_dir(copy.join("wal"))?
        .map(|entry| entry.unwrap().path())
        .find(|p| p.extension().is_some_and(|ext| ext == "log"))
        .unwrap();
    let len = fs::metadata(&log)?.len();
    use std::io::Write;
    fs::OpenOptions::new()
        .append(true)
        .open(&log)?
        .write_all(b"incomplete unpublished tail")?;
    let before = files(&copy);
    assert!(matches!(
        Config::new()
            .with_durability(Durability::NoWal)
            .open_existing(&copy),
        Err(TsinkError::InvalidConfiguration(_))
    ));
    assert_eq!(files(&copy), before);
    let db = Config::new().open_existing(&copy)?;
    check_samples(&db)?;
    assert_eq!(fs::metadata(&log)?.len(), len);
    db.insert("more", 0, true)?;
    db.close()?;
    let reopened = Config::new().open_existing(&copy)?;
    check_samples(&reopened)?;
    assert_eq!(reopened.query("more").collect()?, [DataPoint::new(0, true)]);
    reopened.close()
}

#[test]
fn existing_only_and_normal_open_contend_for_the_same_lock() -> Result<()> {
    let dir = closed_database()?;
    let path = dir.path();
    let start = std::sync::Barrier::new(3);
    std::thread::scope(|scope| -> Result<()> {
        // Keeping the winning handle in its JoinHandle holds the lock through
        // both attempts, regardless of scheduling.
        let ordinary = scope.spawn(|| {
            start.wait();
            Config::new().open(path)
        });
        let existing = scope.spawn(|| {
            start.wait();
            Config::new().open_existing(path)
        });
        start.wait();
        let (owner, blocked) = match (ordinary.join().unwrap(), existing.join().unwrap()) {
            (Ok(owner), Err(err)) | (Err(err), Ok(owner)) => (owner, err),
            _ => panic!("exactly one open must succeed"),
        };
        assert!(
            matches!(blocked, TsinkError::DatabaseLocked(_)),
            "{blocked}"
        );
        check_samples(&owner)?;
        owner.close()
    })?;
    Config::new().open_existing(path)?.close()
}

#[cfg(unix)]
#[test]
fn existing_only_rejects_links_at_the_root_and_lock() -> Result<()> {
    use std::os::unix::fs::symlink;
    let dir = closed_database()?;
    let alias = TempDir::new()?;
    let link = alias.path().join("db");
    symlink(dir.path(), &link)?;
    let before = files(dir.path());
    assert!(Config::new().open_existing(link.join("")).is_err());
    assert_eq!(before, files(dir.path()));
    let lock = dir.path().join(".tsink.lock");
    let outside = alias.path().join("outside");
    fs::write(&outside, b"unrelated")?;
    fs::remove_file(&lock)?;
    symlink(&outside, lock)?;
    assert!(Config::new().open_existing(dir.path()).is_err());
    assert_eq!(fs::read(outside)?, b"unrelated");
    Ok(())
}
