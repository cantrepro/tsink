use std::path::Path;

use tempfile::TempDir;

use super::*;

fn startup_builder(data_path: &Path) -> Config {
    Config::new()
        .with_data_path(data_path)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(2)
}

#[test]
fn open_empty_directory_builds_empty_indexes() {
    let temp_dir = TempDir::new().unwrap();
    let storage = startup_builder(temp_dir.path()).build().unwrap();
    assert!(storage
        .list_metrics()
        .expect("empty startup should succeed")
        .is_empty());

    storage.close().unwrap();
}

#[test]
fn build_storage_recovers_rows_from_preexisting_data_path() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "startup")];

    {
        let storage = startup_builder(temp_dir.path()).build().unwrap();
        storage
            .insert_rows(&[Row::with_labels(
                "startup_builder_reopen",
                labels.clone(),
                DataPoint::new(1, 1.0),
            )])
            .unwrap();
        storage.close().unwrap();
    }

    let reopened = startup_builder(temp_dir.path()).build().unwrap();
    assert_eq!(
        reopened
            .select("startup_builder_reopen", &labels, 0, 10)
            .unwrap(),
        vec![DataPoint::new(1, 1.0)]
    );
    reopened.close().unwrap();
}

#[test]
fn incompatible_path_is_rejected_before_any_files_are_created() {
    let temp_dir = TempDir::new().unwrap();
    let file = temp_dir.path().join("unrelated");
    std::fs::write(&file, b"keep").unwrap();
    assert!(matches!(
        startup_builder(temp_dir.path()).build(),
        Err(TsinkError::UnsupportedFormat(_))
    ));
    assert_eq!(std::fs::read_dir(temp_dir.path()).unwrap().count(), 1);
    assert_eq!(std::fs::read(&file).unwrap(), b"keep");
}

#[test]
fn build_storage_returns_structured_error_for_invalid_data_path() {
    let temp_dir = TempDir::new().unwrap();
    let invalid_path = temp_dir.path().join("not-a-directory");
    std::fs::write(&invalid_path, b"lock me").unwrap();

    let err = match startup_builder(&invalid_path).build() {
        Ok(_) => panic!("expected invalid data path to return an initialization error"),
        Err(err) => err,
    };
    assert!(matches!(
        err,
        TsinkError::Io(_) | TsinkError::IoWithPath { .. }
    ));
}

#[test]
fn recovery_phase_rebuilds_registry_from_segments_when_checkpoint_load_fails() {
    let temp_dir = TempDir::new().unwrap();
    let metric = "startup_phase_registry_rebuild";
    let labels = vec![Label::new("host", "startup")];

    {
        let storage = startup_builder(temp_dir.path()).build().unwrap();
        storage
            .insert_rows(&[
                Row::with_labels(metric, labels.clone(), DataPoint::new(1, 1.0)),
                Row::with_labels(metric, labels, DataPoint::new(2, 2.0)),
            ])
            .unwrap();
        storage.close().unwrap();
    }

    let checkpoint_path = temp_dir.path().join(SERIES_INDEX_FILE_NAME);
    let mut checkpoint_bytes = std::fs::read(&checkpoint_path).unwrap();
    checkpoint_bytes[0] ^= 0xff;
    std::fs::write(&checkpoint_path, checkpoint_bytes).unwrap();

    let builder = startup_builder(temp_dir.path());
    let recovered = recovery::recover(&StoragePathLayout::from(&builder)).unwrap();
    assert!(recovered.checkpoint_registry);
    assert!(recovered.registry.is_none());
    assert!(recovered
        .segments
        .series
        .iter()
        .any(|series| series.metric == metric
            && series.labels == vec![Label::new("host", "startup")]));
}

#[test]
fn wal_open_phase_applies_append_floor() {
    let temp_dir = TempDir::new().unwrap();
    let builder = startup_builder(temp_dir.path());
    let plan = StoragePathLayout::from(&builder);

    let wal = open_wal(
        &builder,
        plan.wal_path.as_deref(),
        WalHighWatermark {
            segment: 4,
            frame: 9,
        },
    )
    .unwrap()
    .expect("startup plan should include a WAL path");

    assert_eq!(
        wal.current_highwater(),
        WalHighWatermark {
            segment: 4,
            frame: 9,
        }
    );
    assert_eq!(
        wal.current_durable_highwater(),
        WalHighWatermark {
            segment: 4,
            frame: 9,
        }
    );
    assert_eq!(
        wal.current_published_highwater(),
        WalHighWatermark {
            segment: 4,
            frame: 9,
        }
    );
}

#[test]
fn startup_writes_a_checkpoint_only_when_required() {
    let temp_dir = TempDir::new().unwrap();
    let config = startup_builder(temp_dir.path());
    let paths = StoragePathLayout::from(&config);
    assert!(recovery::recover(&paths).unwrap().checkpoint_registry);
    let storage = config.open(temp_dir.path()).unwrap();
    storage.insert("counter", 1, 1u64).unwrap();
    storage.flush().unwrap();
    storage.close().unwrap();
    let recovered = recovery::recover(&paths).unwrap();
    assert!(!recovered.checkpoint_registry);
    assert!(recovered.registry.is_some());
}

#[test]
fn registry_io_and_incompatible_versions_fail_before_repair() {
    let root = TempDir::new().unwrap();
    let config = startup_builder(root.path());
    config.clone().build().unwrap().close().unwrap();
    let file = root
        .path()
        .canonicalize()
        .unwrap()
        .join(SERIES_INDEX_FILE_NAME);
    let original = std::fs::read(&file).unwrap();
    let version = u16::from_le_bytes(original[4..6].try_into().unwrap());
    for unsupported in [version - 1, version + 1] {
        let mut modified = original.clone();
        modified[4..6].copy_from_slice(&unsupported.to_le_bytes());
        std::fs::write(&file, &modified).unwrap();
        assert!(matches!(
            config.clone().build(),
            Err(TsinkError::UnsupportedFormat(_))
        ));
        assert_eq!(std::fs::read(&file).unwrap(), modified);
    }
    std::fs::remove_file(&file).unwrap();
    std::fs::create_dir(&file).unwrap();
    assert!(
        matches!(config.clone().build(), Err(TsinkError::IoWithPath { path, .. }) if path == file)
    );
    assert!(file.is_dir());
    std::fs::remove_dir(&file).unwrap();
    std::fs::write(&file, &original).unwrap();
    config.build().unwrap().close().unwrap();
}

#[test]
fn foreign_files_in_the_incremental_registry_are_never_cleaned_up() {
    let root = TempDir::new().unwrap();
    let config = startup_builder(root.path());
    let storage = config.clone().build().unwrap();
    let checkpoint = root.path().join(SERIES_INDEX_FILE_NAME);
    let delta = SeriesRegistry::incremental_dir(&checkpoint);
    std::fs::create_dir_all(&delta).unwrap();
    let foreign = delta.join(".delta-not-tsink.bin.tmp-other");
    std::fs::write(&foreign, b"keep").unwrap();
    assert!(matches!(
        storage.close(),
        Err(TsinkError::UnsupportedFormat(_))
    ));
    drop(storage);
    assert_eq!(std::fs::read(&foreign).unwrap(), b"keep");
    assert!(matches!(
        config.build(),
        Err(TsinkError::UnsupportedFormat(_))
    ));
    assert_eq!(std::fs::read(&foreign).unwrap(), b"keep");
}

#[test]
fn registry_cache_checks_value_families_and_heals_bad_cache_files() {
    let dir = TempDir::new().unwrap();
    let cfg = startup_builder(dir.path());
    let index = dir.path().join(SERIES_INDEX_FILE_NAME);
    let cache = registry_catalog::catalog_path(&index);
    let db = cfg.clone().build().unwrap();
    db.insert_rows(&[Row::new("a", DataPoint::new(1, 2_i64))])
        .unwrap();
    let id = db
        .catalog
        .registry
        .read()
        .resolve_existing("a", &[])
        .unwrap()
        .series_id;
    db.close().unwrap();
    let original_cache = std::fs::read(&cache).unwrap();
    assert_eq!(original_cache.len(), 28);

    // A valid checkpoint with the right ID and key, but a different family.
    let wrong = SeriesRegistry::new();
    wrong.register_series_with_id(id, "a", &[]).unwrap();
    wrong
        .record_series_value_family(id, SeriesValueFamily::Bool)
        .unwrap();
    wrong.persist_to_path(&index).unwrap();
    let db = cfg.clone().build().unwrap();
    assert_eq!(
        db.catalog.registry.read().series_value_family(id),
        Some(SeriesValueFamily::I64)
    );
    assert_eq!(
        db.select("a", &[], 0, 10).unwrap(),
        [DataPoint::new(1, 2_i64)]
    );
    db.close().unwrap();

    for broken in [&b"invalid"[..], &original_cache[..27], &[0; 28], &[0; 29]] {
        std::fs::write(&cache, broken).unwrap();
        let db = cfg.clone().build().unwrap();
        assert_eq!(
            db.select("a", &[], 0, 10).unwrap(),
            [DataPoint::new(1, 2_i64)]
        );
        assert_eq!(std::fs::read(&cache).unwrap(), original_cache);
        db.close().unwrap();
    }
}

#[test]
fn existing_open_rechecks_ownership_after_preflight() -> Result<()> {
    use std::fs;
    let parent = TempDir::new()?;
    let path = parent.path().join("db");
    let config = startup_builder(&path);
    let policy = CreationPolicy::ExistingOnly;
    config.clone().build()?.close()?;

    // Simulate a rename between preflight and opening the lock file.
    directory::preflight(&config, policy)?;
    fs::rename(&path, parent.path().join("moved"))?;
    assert!(policy.lock(&path).is_err());
    assert!(!path.exists());
    fs::create_dir(&path)?;
    assert!(policy.lock(&path).is_err());
    assert_eq!(fs::read_dir(&path)?.count(), 0);

    // Even a lock and a staged identity would normally permit initialization.
    // A prior successful identity check cannot authorize that branch.
    let _lock = DataPathProcessLock::acquire(&path)?;
    let staged = path.join(".tsink.meta.tmp-1-0000000000000001");
    fs::write(&staged, b"partial")?;
    assert!(directory::validate_locked(&config, policy).is_err());
    assert!(!path.join(directory::IDENTITY).exists());
    assert_eq!(fs::read(staged)?, b"partial");
    Ok(())
}
