use super::*;

fn next_u64(state: &mut u64) -> u64 {
    *state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
    *state
}

fn copy_dir_recursive(source: &std::path::Path, destination: &std::path::Path) {
    std::fs::create_dir_all(destination).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let source_path = entry.path();
        let destination_path = destination.join(entry.file_name());
        let file_type = entry.file_type().unwrap();
        if file_type.is_dir() {
            copy_dir_recursive(&source_path, &destination_path);
        } else if file_type.is_file() {
            std::fs::copy(source_path, destination_path).unwrap();
        }
    }
}

fn collect_bin_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let file_type = entry.file_type().unwrap();
            if file_type.is_dir() {
                stack.push(path);
            } else if file_type.is_file()
                && path.extension().and_then(|ext| ext.to_str()) == Some("bin")
            {
                out.push(path);
            }
        }
    }
    out.sort();
    out
}

#[test]
fn segment_loading_tolerates_random_corruption_without_panics() {
    let base_dir = TempDir::new().unwrap();
    let lane_path = base_dir.path().join(NUMERIC_LANE_ROOT);
    let labels = vec![Label::new("host", "fuzz")];
    let registry = SeriesRegistry::new();
    let series_id = registry
        .resolve_or_insert("segment_fuzz", &labels)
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
    SegmentWriter::new(&lane_path, 0, 1)
        .unwrap()
        .write_segment(&registry, &chunks_by_series)
        .unwrap();

    for seed in 0u64..48 {
        let run_dir = TempDir::new().unwrap();
        let run_lane = run_dir.path().join(NUMERIC_LANE_ROOT);
        copy_dir_recursive(&lane_path, &run_lane);

        let mut files = collect_bin_files(&run_lane);
        assert!(!files.is_empty());

        let mut state = seed.wrapping_mul(31).wrapping_add(7);
        let target_index = (next_u64(&mut state) as usize) % files.len();
        let target = files.swap_remove(target_index);
        let mut bytes = std::fs::read(&target).unwrap();
        match (next_u64(&mut state) % 3) as u8 {
            0 => {
                if !bytes.is_empty() {
                    let offset = (next_u64(&mut state) as usize) % bytes.len();
                    bytes[offset] ^= ((next_u64(&mut state) as u8) | 1).max(1);
                } else {
                    bytes.push(0xff);
                }
            }
            1 => {
                if !bytes.is_empty() {
                    let cut = ((next_u64(&mut state) as usize) % bytes.len()).max(1);
                    bytes.truncate(cut);
                }
            }
            _ => {
                let extra = ((next_u64(&mut state) % 16) + 1) as usize;
                for _ in 0..extra {
                    bytes.push((next_u64(&mut state) & 0xff) as u8);
                }
            }
        }
        std::fs::write(&target, bytes).unwrap();

        let result = load_segment_indexes(&run_lane);
        match result {
            Ok(_) => {}
            Err(TsinkError::DataCorruption(_)) => {}
            Err(TsinkError::Io(_)) => {}
            Err(TsinkError::IoWithPath { .. }) => {}
            Err(TsinkError::InvalidConfiguration(_)) => {}
            Err(TsinkError::MemoryMap { .. }) => {}
            Err(other) => panic!("unexpected error variant during corruption fuzz: {other}"),
        }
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
        let base = root.path().to_path_buf();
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
        let _guard = fail_directory_sync_once(root.path().to_path_buf(), "publishing copy");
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

fn assert_io_error(error: TsinkError, expected: std::io::ErrorKind) {
    match error {
        TsinkError::Io(e) | TsinkError::IoWithPath { source: e, .. } => {
            assert_eq!(e.kind(), expected)
        }
        other => panic!("expected {expected:?}, got {other}"),
    }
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
