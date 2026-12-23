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
    let config = Config::new().with_data_path(root);
    let engine = super::super::bootstrap::open(config, false).unwrap();
    let db = crate::Database::from_storage(engine.clone());
    (engine, db)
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
