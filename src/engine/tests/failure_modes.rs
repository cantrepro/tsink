use super::*;

#[test]
fn segment_loading_rejects_damaged_files_without_changing_them() {
    let base_dir = TempDir::new().unwrap();
    let lane_path = base_dir.path().join(NUMERIC_LANE_ROOT);
    let labels = vec![Label::new("host", "server")];
    let registry = SeriesRegistry::new();
    let series_id = registry
        .resolve_or_insert("readings", &labels)
        .unwrap()
        .series_id;
    let mut chunks_by_series = HashMap::new();
    chunks_by_series.insert(
        series_id,
        vec![make_persisted_numeric_chunk(
            series_id,
            &[(1, 1.0), (2, 2.0)],
        )],
    );
    let writer = SegmentWriter::new(&lane_path, 0, 1).unwrap();
    writer.write_segment(&registry, &chunks_by_series).unwrap();
    let layout = writer.layout();
    for target in [
        &layout.manifest_path,
        &layout.chunks_path,
        &layout.chunk_index_path,
        &layout.series_path,
        &layout.postings_path,
    ] {
        let original = std::fs::read(target).unwrap();
        let check = |damaged: &[u8]| {
            std::fs::write(target, damaged).unwrap();
            match load_segment_indexes(&lane_path) {
                Err(TsinkError::DataCorruption(_) | TsinkError::UnsupportedFormat(_)) => {}
                Err(err) => panic!("{} returned {err}", target.display()),
                Ok(_) => panic!("accepted damage in {}", target.display()),
            }
            assert_eq!(std::fs::read(target).unwrap(), damaged);
        };

        // Check magic, version, flags, the first body byte, interior and end.
        for offset in [0, 4, 7, 8, original.len() / 2, original.len() - 1] {
            let mut altered = original.clone();
            altered[offset] ^= 0x80;
            check(&altered);
            check(&original[..offset]);
        }
        for extra in [1, 16] {
            let mut extended = original.clone();
            extended.resize(original.len() + extra, 0xff);
            check(&extended);
        }
        std::fs::write(target, original).unwrap();
        assert_eq!(
            load_segment_indexes(&lane_path)
                .unwrap()
                .indexed_segments
                .len(),
            1
        );
    }
}

#[test]
fn snapshot_failure_leaves_no_partial_destination_or_discards_a_completed_one() {
    use crate::engine::fs_utils::{fail_directory_sync_matching_once, fail_directory_sync_once};
    let root = tempfile::tempdir().unwrap();
    let db = crate::Database::open(root.path().join("db")).unwrap();
    db.insert("v", 5, true).unwrap();
    let dest = root.path().join("backup");
    {
        let base = root.path().canonicalize().unwrap();
        let _guard = fail_directory_sync_matching_once(
            move |p| {
                p.starts_with(&base)
                    && p.file_name()
                        .is_some_and(|n| n.to_string_lossy().starts_with(".tmp-tsink-snapshot-"))
            },
            "during copy",
        );
        assert!(db.snapshot(&dest).is_err());
    }
    assert!(!dest.exists());
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
    {
        let _guard =
            fail_directory_sync_once(root.path().canonicalize().unwrap(), "publishing copy");
        assert!(matches!(
            db.snapshot(&dest),
            Err(crate::TsinkError::CommitUncertain { .. })
        ));
    }
    let copy = crate::Database::open(&dest).unwrap();
    assert_eq!(
        copy.query("v").collect().unwrap(),
        [crate::DataPoint::new(5, true)]
    );
    copy.close().unwrap();
    db.close().unwrap();
}

fn failure_fixture(root: &Path) -> (Arc<ChunkStorage>, crate::Database) {
    // We bypass Config::build to keep workers stopped. Resolve parent links
    // as it does so sync hooks match even when TMPDIR contains a symlink.
    let root = crate::engine::fs_utils::absolute_root(root).unwrap();
    let config = Config::new().with_data_path(root);
    let engine = super::super::bootstrap::open(config, false).unwrap();
    let db = crate::Database::from_storage(engine.clone());
    (engine, db)
}

#[test]
fn idle_wal_sync_failure_preserves_pending_status_and_fences_writes() -> crate::Result<()> {
    let dir = TempDir::new()?;
    let storage = super::super::bootstrap::open(
        Config::new()
            .with_data_path(dir.path())
            .with_durability(crate::Durability::Periodic(Duration::from_millis(100))),
        false,
    )?;
    let db = crate::Database::from_storage(storage.clone());
    // Keep other workers stopped to isolate the timer. An append that
    // already synchronized its own batch starts a fresh interval.
    for _ in 0..3 {
        db.insert("reading", 1, 12)?;
        if db.stats().wal_sync_pending {
            break;
        }
    }
    assert!(db.stats().wal_sync_pending);
    let wal = storage.persisted.wal.as_ref().unwrap();
    let failure = crate::engine::fs_utils::fail_directory_sync_once(
        wal.path().parent().unwrap().to_path_buf(),
        "timer directory sync",
    );
    storage.start_periodic_wal_sync()?;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while storage.ensure_open().is_ok() {
        assert!(
            std::time::Instant::now() < deadline,
            "timer failed to report an error"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(failure);
    let stats = db.stats();
    assert!(stats.wal_sync_pending);
    assert!(stats.background_error.unwrap().contains("wal_sync"));
    assert!(matches!(
        db.insert("reading", 2, 20),
        Err(TsinkError::StorageShuttingDown)
    ));
    db.close()?;
    let db = crate::Database::open(dir.path())?;
    assert_eq!(db.query("reading").collect()?, [DataPoint::new(1, 12)]);
    db.close()
}

#[test]
fn interrupted_appends_restore_data_and_marker_before_retry() {
    use crate::engine::interruption::Fault;
    use std::io::ErrorKind;
    for (fault, kind) in [
        (Fault::WalFull, ErrorKind::StorageFull),
        (Fault::RenameDenied, ErrorKind::PermissionDenied),
    ] {
        let dir = TempDir::new().unwrap();
        let (engine, db) = failure_fixture(dir.path());
        db.insert("n", 1, 10u64).unwrap();
        let wal = engine.persisted.wal.as_ref().unwrap();
        let log = wal.path();
        let marker = log.parent().unwrap().join("wal.published");
        let read = || {
            (
                std::fs::read(&log).unwrap(),
                std::fs::read(&marker).unwrap(),
            )
        };
        let before = read();
        let batch = [
            Row::new("n", DataPoint::new(2, 20u64)),
            Row::new("s", DataPoint::new(1, String::from("text"))),
        ];
        let error = fault.during(|| db.insert_batch(&batch)).unwrap_err();
        assert_io_error(error, kind);
        assert_eq!(read(), before);
        assert_eq!(db.series(&SeriesSelection::new()).unwrap().len(), 1);
        assert_eq!(db.query("n").collect().unwrap(), [DataPoint::new(1, 10u64)]);
        assert_eq!(wal.replay_committed_writes().unwrap().len(), 1);
        db.insert_batch(&batch).unwrap();
        engine.stop_workers_and_release().unwrap();
        let (_, recovered) = failure_fixture(dir.path());
        assert_eq!(
            recovered.query("n").collect().unwrap(),
            [DataPoint::new(1, 10u64), DataPoint::new(2, 20u64)]
        );
        assert_eq!(
            recovered.query("s").collect().unwrap(),
            [DataPoint::new(1, String::from("text"))]
        );
        recovered.close().unwrap();
    }
}

#[test]
fn storage_full_during_flush_preserves_replay_and_allows_retry() {
    use crate::engine::interruption::Fault;
    for fault in [Fault::SegmentFull, Fault::MetadataFull] {
        for retry in [false, true] {
            let dir = TempDir::new().unwrap();
            let (engine, db) = failure_fixture(dir.path());
            db.insert("n", 1, 10u64).unwrap();
            db.flush().unwrap();
            db.insert("new", 2, 20u64).unwrap();
            let before = engine
                .persisted
                .wal
                .as_ref()
                .unwrap()
                .current_durable_highwater();
            let error = fault.during(|| db.flush()).unwrap_err();
            assert_io_error(error, std::io::ErrorKind::StorageFull);
            assert_eq!(
                engine
                    .persisted
                    .wal
                    .as_ref()
                    .unwrap()
                    .current_durable_highwater(),
                before
            );
            assert_eq!(
                db.query("new").collect().unwrap(),
                [DataPoint::new(2, 20u64)]
            );
            if retry {
                db.flush().unwrap();
            }
            engine.stop_workers_and_release().unwrap();
            let (_, recovered) = failure_fixture(dir.path());
            assert_eq!(
                recovered.query("n").collect().unwrap(),
                [DataPoint::new(1, 10u64)]
            );
            assert_eq!(
                recovered.query("new").collect().unwrap(),
                [DataPoint::new(2, 20u64)]
            );
            recovered.close().unwrap();
        }
    }
}

#[cfg(unix)]
#[test]
fn read_only_log_directory_reports_permission_error_without_publishing() {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    let dir = TempDir::new().unwrap();
    let (engine, db) = failure_fixture(dir.path());
    db.insert("n", 1, 10u64).unwrap();
    let log = dir.path().join(WAL_DIR_NAME);
    let original = fs::metadata(&log).unwrap().permissions();
    fs::set_permissions(&log, fs::Permissions::from_mode(0o500)).unwrap();
    let probe = fs::File::create_new(log.join("probe"));
    let write = db.insert("n", 2, 20u64);
    fs::set_permissions(&log, original).unwrap();
    // Privileged processes may bypass mode bits. The portable rename
    // injection above still exercises the error path in those environments.
    if let Err(denied) = probe {
        assert_eq!(denied.kind(), std::io::ErrorKind::PermissionDenied);
        assert_io_error(write.unwrap_err(), std::io::ErrorKind::PermissionDenied);
        assert_eq!(db.query("n").collect().unwrap(), [DataPoint::new(1, 10u64)]);
        db.insert("n", 2, 20u64).unwrap();
    } else {
        fs::remove_file(log.join("probe")).unwrap();
        write.unwrap();
    }
    engine.stop_workers_and_release().unwrap();
    let (_, recovered) = failure_fixture(dir.path());
    assert_eq!(
        recovered.query("n").collect().unwrap(),
        [DataPoint::new(1, 10u64), DataPoint::new(2, 20u64)]
    );
    recovered.close().unwrap();
}

#[test]
fn paged_registry_survives_interrupted_checkpoint_replay_and_restore() -> crate::Result<()> {
    use crate::engine::interruption::Fault;
    use crate::Database;
    let root = TempDir::new()?;
    let source = root.path().join("source");
    let backup = root.path().join("backup");
    let restored = root.path().join("restored");
    let index = source.join(SERIES_INDEX_FILE_NAME);
    let labels = |id| [Label::new("sensor", format!("{id:064}"))];
    let rows: Vec<_> = (0..24_i64)
        .map(|i| Row::with_labels("m", labels(i).into(), DataPoint::new(1, i)))
        .collect();
    crate::engine::binio::with_metadata_limit(512, || -> crate::Result<()> {
        let (engine, db) = failure_fixture(&source);
        let original = std::fs::read(&index)?;
        db.insert_batch(&rows)?;
        db.flush()?;
        let deltas = SeriesRegistry::incremental_segment_paths(&index)?;
        assert_eq!(deltas.len(), 1);
        assert_eq!(&std::fs::read(&deltas[0])?[..8], b"RIDX\x04\0\0\0");
        for fault in [Fault::MetadataFull, Fault::RenameDenied] {
            assert!(fault
                .during(|| engine.checkpoint_series_registry_index())
                .is_err());
            assert_eq!(std::fs::read(&index)?, original);
            assert_eq!(SeriesRegistry::incremental_segment_paths(&index)?, deltas);
        }
        db.insert("log", 2, "wal only")?;
        db.snapshot(&backup)?;
        engine.stop_workers_and_release()?;

        // The old checkpoint, a paged delta and a WAL-only series must
        // all survive the next open and consolidate on close.
        let db = Database::open(&source)?;
        assert_eq!(db.stats().series, 25);
        db.close()?;
        assert!(!SeriesRegistry::incremental_dir(&index).exists());
        let mut checkpoint = std::fs::read(&index)?;
        assert_eq!(&checkpoint[..8], b"RIDX\x04\0\0\0");
        assert_eq!(
            &std::fs::read(backup.join(SERIES_INDEX_FILE_NAME))?[..8],
            b"RIDX\x04\0\0\0"
        );
        // Exercise startup rebuilding an oversized registry after a torn page.
        checkpoint.pop();
        std::fs::write(&index, checkpoint)?;
        Database::restore(&backup, &restored)?;
        for path in [&source, &restored] {
            let db = Database::open(path)?;
            assert_eq!(db.stats().series, 25);
            assert_eq!(
                db.query("log").latest()?,
                Some(DataPoint::new(2, "wal only"))
            );
            for i in 0..24_i64 {
                assert_eq!(
                    db.query("m").labels(&labels(i)).latest()?,
                    Some(DataPoint::new(1, i))
                );
            }
            db.close()?;
            assert_eq!(
                SeriesRegistry::load_from_path(&path.join(SERIES_INDEX_FILE_NAME))?.series_count(),
                25
            );
        }
        Ok(())
    })
}

#[test]
fn edit_failure_before_publication_preserves_both_lanes_and_allows_retry() -> crate::Result<()> {
    use crate::engine::interruption::Fault;
    for fault in [Fault::SegmentFull, Fault::MetadataFull, Fault::RenameDenied] {
        let root = TempDir::new()?;
        let (storage, db) = failure_fixture(root.path());
        db.insert("n", 1, 100)?;
        db.insert("b", 1, "before")?;
        db.flush()?;
        let replacement = [
            Row::new("n", DataPoint::new(1, 10)),
            Row::new("b", DataPoint::new(1, "after")),
            Row::new("extra", DataPoint::new(1, true)),
        ];
        let edit = || db.replace_range(&SeriesSelection::new().with_range(1..2), &replacement);
        let error = fault.during(edit).unwrap_err();
        assert!(!matches!(error, TsinkError::CommitUncertain { .. }));
        assert_eq!(db.stats().series, 2);
        assert_eq!(db.query("n").latest()?, Some(DataPoint::new(1, 100)));
        assert_eq!(db.query("b").latest()?, Some(DataPoint::new(1, "before")));
        storage.stop_workers_and_release()?;
        drop(db);
        let (_, db) = failure_fixture(root.path());
        assert_eq!(db.stats().series, 2);
        assert_eq!(db.query("n").latest()?, Some(DataPoint::new(1, 100)));
        assert_eq!(db.query("b").latest()?, Some(DataPoint::new(1, "before")));
        db.replace_range(&SeriesSelection::new().with_range(1..2), &replacement)?;
        assert_eq!(db.stats().series, 3);
        db.close()?;
    }
    Ok(())
}

#[test]
fn uncertain_edit_fences_writes_and_recovery_checks_the_whole_decision() -> crate::Result<()> {
    use crate::engine::fs_utils::fail_directory_sync_matching_once;
    use crate::engine::segment::set::FILE_NAME;
    use std::fs;
    let root = TempDir::new()?;
    let (storage, db) = failure_fixture(root.path());
    db.insert("count", 3, 200)?;
    db.insert("text", 3, "old")?;
    db.flush()?;
    let numeric = root.path().canonicalize()?.join(NUMERIC_LANE_ROOT);
    let marker = numeric.join(FILE_NAME);
    let snapshot = db.query("count").iter()?;
    // Model a reader that passed the public lifecycle check but hasn't
    // acquired the visibility fence when the edit fails.
    storage.ensure_open()?;
    let resume_read = || storage.cursor_for_metric("count", &[], 0, 4);
    {
        let _failure = fail_directory_sync_matching_once(
            move |candidate| {
                candidate == numeric
                    && fs::read(candidate.join(FILE_NAME))
                        .is_ok_and(|bytes| bytes.starts_with(b"TSE1"))
            },
            "interrupted paired inventory sync",
        );
        let rows = [
            Row::new("count", DataPoint::new(3, 20)),
            Row::new("new", DataPoint::new(3, "replacement")),
        ];
        let result = db.replace_range(&SeriesSelection::new(), &rows);
        assert!(
            matches!(result, Err(TsinkError::CommitUncertain { .. })),
            "{result:?}"
        );
    }
    assert!(matches!(
        db.insert("x", 4, 8),
        Err(TsinkError::StorageShuttingDown)
    ));
    assert!(matches!(db.flush(), Err(TsinkError::StorageShuttingDown)));
    assert!(matches!(
        db.query("new").latest(),
        Err(TsinkError::StorageShuttingDown)
    ));
    assert!(matches!(
        resume_read(),
        Err(TsinkError::StorageShuttingDown)
    ));
    assert_eq!(
        snapshot.collect::<crate::Result<Vec<_>>>()?,
        [DataPoint::new(3, 200)]
    );
    db.close()?;
    let committed = fs::read(&marker)?;
    assert_eq!(&committed[..4], b"TSE1");
    for offset in [0, 4, 8, committed.len() / 2, committed.len() - 1] {
        let mut bad = committed.clone();
        bad[offset] ^= 1;
        fs::write(&marker, &bad)?;
        assert!(crate::Database::open(root.path()).is_err());
        assert_eq!(fs::read(&marker)?, bad);
    }
    fs::write(&marker, &committed)?;
    let staging = fs::read_dir(root.path().join(BLOB_LANE_ROOT).join("segments/L0"))?
        .map(|entry| entry.unwrap().path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(".tmp-seg-")
        })
        .unwrap();
    let data = staging.join("chunks.bin");
    let bytes = fs::read(&data)?;
    fs::write(&data, &bytes[..bytes.len() - 1])?;
    assert!(crate::Database::open(root.path()).is_err());
    assert_eq!(fs::read(&marker)?, committed);
    fs::write(&data, bytes)?;
    for _ in 0..2 {
        let db = crate::Database::open(root.path())?;
        assert_eq!(db.query("count").collect()?, [DataPoint::new(3, 20)]);
        assert_eq!(
            db.query("new").collect()?,
            [DataPoint::new(3, "replacement")]
        );
        assert!(db.query("text").latest()?.is_none());
        assert_eq!(db.stats().series, 2);
        db.close()?;
    }
    assert!(!staging.exists());
    assert_eq!(&fs::read(&marker)?[..4], b"TSLS");
    Ok(())
}

#[test]
fn interrupted_registry_checkpoint_after_deletion_allows_fresh_binding_on_reopen(
) -> crate::Result<()> {
    let root = TempDir::new()?;
    let (_, db) = failure_fixture(root.path());
    db.insert("load", 1, 12)?;
    db.flush()?;
    {
        // The lane inventories are durable, but the old incremental
        // registry entry may coexist with the new empty checkpoint.
        let failure = crate::engine::fs_utils::fail_directory_sync_once(
            root.path().canonicalize()?,
            "registry after removal",
        );
        let result = db.delete(&SeriesSelection::new());
        drop(failure);
        assert!(
            matches!(result, Err(TsinkError::CommitUncertain { .. })),
            "{result:?}"
        );
        assert_eq!(db.stats().series, 0);
        assert!(matches!(
            db.insert("load", 1, 42),
            Err(TsinkError::StorageShuttingDown)
        ));
    }
    db.close()?;
    let (storage, db) = failure_fixture(root.path());
    assert_eq!(db.stats().series, 0);
    db.insert("load", 1, "backfilled")?;
    storage.stop_workers_and_release()?;
    let db = crate::Database::open(root.path())?;
    assert_eq!(db.stats().series, 1);
    assert_eq!(
        db.query("load").collect()?,
        [DataPoint::new(1, "backfilled")]
    );
    db.close()
}

#[test]
fn full_delete_then_wal_only_backfill_replays_with_one_key_binding() -> crate::Result<()> {
    let root = TempDir::new()?;
    let (storage, db) = failure_fixture(root.path());
    for i in 0..6 {
        db.insert("load", i, i)?;
        db.insert("note", i, "pending")?;
        db.flush()?;
    }
    storage.compact_until_settled()?;
    let before = db.query("load").iter()?;
    db.delete(&SeriesSelection::new())?;
    assert_eq!(db.stats().series, 0);
    db.insert("load", 1, "corrected type")?;
    db.insert("note", 1, false)?;
    assert!(db.stats().wal_bytes > 0);
    storage.stop_workers_and_release()?;
    let db = crate::Database::open(root.path())?;
    assert_eq!(db.stats().series, 2);
    assert_eq!(
        db.query("load").collect()?,
        [DataPoint::new(1, "corrected type")]
    );
    assert_eq!(db.query("note").collect()?, [DataPoint::new(1, false)]);
    assert_eq!(before.collect::<crate::Result<Vec<_>>>()?.len(), 6);
    db.close()
}
