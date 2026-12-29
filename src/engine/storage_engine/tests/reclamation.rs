//! Use Unix seconds and disabled workers to separate logical expiry, physical
//! cleanup and WAL retirement without depending on wall time.
use super::*;
use crate::{Database, Durability, Result};
use std::sync::atomic::Ordering;

fn rolling(now: i64, limit: usize) -> Config {
    Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_retention(Duration::from_secs(80))
        .with_current_time_override_for_tests(now)
        .with_cardinality_limit(limit)
        .with_memory_budget(16 << 20)
        .with_max_writers(4)
}

fn open(config: Config, disk: Option<&Path>) -> Result<(Arc<ChunkStorage>, Database)> {
    let config = match disk {
        // Opening without workers bypasses Config::build. Resolve parent links
        // as it does so directory syncs match the fault hooks' canonical paths.
        Some(path) => config.with_data_path(crate::engine::fs_utils::absolute_root(path)?),
        None => config,
    };
    let storage = super::super::bootstrap::open(config, false)?;
    let db = Database::from_storage(Arc::clone(&storage));
    Ok((storage, db))
}

fn full(db: &Database, ts: i64) {
    assert!(matches!(
        db.insert("b", ts, true),
        Err(TsinkError::CardinalityLimitExceeded {
            current: 1,
            limit: 1,
            requested: 1
        })
    ));
    assert_eq!(db.stats().series, 1);
}

fn id(storage: &ChunkStorage, metric: &str) -> u64 {
    storage
        .catalog
        .registry
        .read()
        .resolve_existing(metric, &[])
        .unwrap()
        .series_id
}

#[test]
fn expired_identity_releases_one_slot_only_after_cleanup() -> Result<()> {
    for mode in [
        None,
        Some(Durability::Sync),
        Some(Durability::NoWal),
        Some(Durability::Periodic(Duration::from_secs(3600))),
    ] {
        let dir = TempDir::new()?;
        let path = mode.map(|_| dir.path());
        let config = |now| rolling(now, 1).with_durability(mode.unwrap_or_default());
        let (storage, db) = open(config(100), path)?;
        db.insert("a", 20, 1_i64)?;
        let first = id(&storage, "a");
        if path.is_some() {
            db.flush()?;
        }
        full(&db, 100);
        let old = db.query("a").iter()?;
        storage.set_current_time_override(101);
        assert!(db.series(&SeriesSelection::new())?.is_empty());
        assert_eq!(db.stats().retention_cutoff, Some(21));
        // The next scheduled in-memory sweep is at 110.
        full(&db, 101);
        db.flush()?;
        assert_eq!(db.stats().series, 0, "{mode:?}");
        assert!(db
            .masked_ranges(&MetricSeries::new("a", vec![]))?
            .is_empty());
        assert!(storage.catalog.pending_series_ids.read().is_empty());
        assert!(storage.chunks.persisted_chunk_watermarks.read().is_empty());
        assert!(storage
            .visibility
            .series_visibility_summaries
            .read()
            .is_empty());
        assert_engine_memory_usage_reconciled(&storage);
        db.insert("b", 101, true)?;
        assert!(id(&storage, "b") > first);
        assert_eq!(db.stats().series, 1);
        assert_eq!(db.query("b").collect()?, [DataPoint::new(101, true)]);
        assert_eq!(
            old.collect::<Result<Vec<_>>>()?,
            [DataPoint::new(20, 1_i64)]
        );
        assert_engine_memory_usage_reconciled(&storage);
        db.close()?;
        if let Some(path) = path {
            let reopened = config(101).open(path)?;
            assert_eq!(reopened.stats().series, 1);
            assert_eq!(reopened.query("b").collect()?, [DataPoint::new(101, true)]);
            assert!(reopened.query("a").collect()?.is_empty());
            reopened.close()?;
        }
    }
    Ok(())
}

#[test]
fn exact_masks_ignore_expired_keys_before_and_after_cleanup() -> Result<()> {
    let key = MetricSeries::new("expired", vec![]);
    for disk in [false, true] {
        let dir = TempDir::new()?;
        let (storage, db) = open(rolling(100, 1), disk.then_some(dir.path()))?;
        db.insert("expired", 20, 1)?;
        db.flush()?;
        storage.set_current_time_override(101);
        assert_eq!(db.stats().series, 1);
        for expected in [1, 0] {
            assert!(matches!(
                db.mask_exact(&key, 20..120),
                Err(TsinkError::SeriesNotFound)
            ));
            assert!(db.masked_ranges(&key)?.is_empty());
            assert_eq!(db.stats().series, expected);
            db.flush()?;
        }
        db.insert("replacement", 101, true)?;
        assert_engine_memory_usage_reconciled(&storage);
        db.close()?;
    }
    Ok(())
}

#[test]
fn retention_keeps_a_live_point_or_permanent_mask() -> Result<()> {
    for disk in [false, true] {
        for mask in [false, true] {
            let dir = TempDir::new()?;
            let path = disk.then_some(dir.path());
            let (storage, db) = open(rolling(100, 1), path)?;
            db.insert("a", 20, 20)?;
            if mask {
                db.mask(&SeriesSelection::new().with_range(20..21))?;
            } else {
                db.insert("a", 21, 21)?;
            }
            db.flush()?;
            storage.set_current_time_override(101);
            db.flush()?;
            let verify = |db: &Database| -> Result<()> {
                full(db, 101);
                if mask {
                    let key = MetricSeries::new("a", vec![]);
                    assert_eq!(db.masked_ranges(&key)?, vec![20..21]);
                    assert!(matches!(
                        db.insert("a", 20, 20),
                        Err(TsinkError::RangeMasked { .. })
                    ));
                } else {
                    assert_eq!(db.query("a").collect()?, [DataPoint::new(21, 21)]);
                }
                Ok(())
            };
            verify(&db)?;
            assert_engine_memory_usage_reconciled(&storage);
            db.close()?;
            if let Some(path) = path {
                let reopened = rolling(101, 1).open(path)?;
                verify(&reopened)?;
                reopened.close()?;
            }
        }
    }
    Ok(())
}

#[test]
fn a_resolved_writer_protects_the_last_binding_during_cleanup() -> Result<()> {
    use std::sync::{mpsc, Mutex};
    for disk in [false, true] {
        let dir = TempDir::new()?;
        let path = disk.then_some(dir.path());
        let (storage, db) = open(rolling(100, 1), path)?;
        db.insert("a", 20, 20)?;
        db.flush()?;
        let binding = id(&storage, "a");
        let (resolved, wait) = mpsc::channel();
        let (resume, rx) = mpsc::channel();
        let rx = Mutex::new(rx);
        let timeout = Duration::from_secs(10);
        *storage.persist_test_hooks.post_resolve_hook.write() = Some(Arc::new(move || {
            resolved.send(()).unwrap();
            rx.lock().unwrap().recv_timeout(timeout).unwrap();
        }));
        let writer = db.clone();
        let pending = std::thread::spawn(move || writer.insert("a", 101, 101));
        wait.recv_timeout(timeout).expect("writer resolved an ID");
        storage.persist_test_hooks.post_resolve_hook.write().take();
        storage.set_current_time_override(111);
        if disk {
            assert_eq!(storage.sweep_expired_persisted_segments()?, 1);
        } else {
            let other = storage.runtime.write_limiter.acquire();
            storage.memory_retention().unwrap().reclaim_if_due()?;
            assert!(other.try_drain_others().is_none());
        }
        assert!(storage.retention_prune_pending());
        assert_eq!(id(&storage, "a"), binding);
        assert!(db.query("a").collect()?.is_empty());
        resume.send(()).unwrap();
        pending.join().unwrap()?;
        db.flush()?;
        assert_eq!(id(&storage, "a"), binding);
        full(&db, 111);
        assert_eq!(db.query("a").collect()?, [DataPoint::new(101, 101)]);
        assert_engine_memory_usage_reconciled(&storage);
        storage.set_current_time_override(182);
        db.flush()?;
        db.insert("b", 182, true)?;
        assert_eq!(db.stats().series, 1);
        db.close()?;
    }
    Ok(())
}

#[test]
fn a_replayable_sample_needs_its_binding_until_recovery() -> Result<()> {
    let dir = TempDir::new()?;
    let (storage, db) = open(rolling(100, 1), Some(dir.path()))?;
    db.insert("a", 20, 20_i64)?;
    db.flush()?;
    // Legacy log records can refer to a persisted ID without defining it.
    let sample = SamplesBatchFrame::from_points(
        id(&storage, "a"),
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 101,
            value: Value::I64(9),
        }],
    )?;
    storage
        .persisted
        .wal
        .as_ref()
        .unwrap()
        .append_samples(&[sample])?;
    storage.set_current_time_override(101);
    assert_eq!(storage.sweep_expired_persisted_segments()?, 1);
    assert!(storage.retention_prune_pending());
    full(&db, 101);
    storage.stop_workers_and_release()?;
    drop(db);
    drop(storage);
    for _ in 0..2 {
        let (storage, db) = open(rolling(101, 1), Some(dir.path()))?;
        assert_eq!(db.query("a").collect()?, [DataPoint::new(101, 9_i64)]);
        full(&db, 101);
        assert_engine_memory_usage_reconciled(&storage);
        db.close()?;
    }
    Ok(())
}

#[test]
fn partial_flush_defers_reclamation_until_log_retirement() -> Result<()> {
    let dir = TempDir::new()?;
    let (storage, db) = open(rolling(100, 2).with_chunk_points(2), Some(dir.path()))?;
    db.insert_batch(&[
        Row::new("a", DataPoint::new(20, 1_i64)),
        Row::new("a", DataPoint::new(21, 2_i64)),
        Row::new("live", DataPoint::new(100, 3_i64)),
    ])?;
    let first = id(&storage, "a");
    assert!(storage.persist_segment()?);
    let wal = storage.persisted.wal.as_ref().unwrap();
    assert!(wal.total_size_bytes() > 0);
    storage.set_current_time_override(102);
    assert_eq!(storage.sweep_expired_persisted_segments()?, 1);
    assert!(matches!(
        db.insert("b", 102, true),
        Err(TsinkError::CardinalityLimitExceeded { current: 2, .. })
    ));
    assert_eq!(id(&storage, "a"), first);
    db.flush()?;
    assert_eq!(wal.total_size_bytes(), 0);
    assert_eq!(db.stats().series, 1);
    db.insert("a", 102, true)?;
    assert!(id(&storage, "a") > first);
    // Recover with retention disabled. No filter can conceal stale points.
    storage.stop_workers_and_release()?;
    drop(db);
    drop(storage);
    for _ in 0..2 {
        let db = Config::new()
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_cardinality_limit(2)
            .open(dir.path())?;
        assert_eq!(db.stats().series, 2);
        assert_eq!(db.query("a").collect()?, [DataPoint::new(102, true)]);
        assert_eq!(db.query("live").collect()?, [DataPoint::new(100, 3_i64)]);
        db.close()?;
    }
    Ok(())
}

#[test]
fn failed_checkpoint_keeps_the_slot_until_a_successful_retry() -> Result<()> {
    for limit in [1, usize::MAX] {
        let dir = TempDir::new()?;
        // Exercise a symlinked TMPDIR even on runners with a direct path.
        #[cfg(unix)]
        let dir = {
            let alias = dir.path().join("tmp");
            std::fs::create_dir(dir.path().join("real"))?;
            std::os::unix::fs::symlink("real", &alias)?;
            TempDir::new_in(alias)?
        };
        let (storage, db) = open(rolling(100, limit), Some(dir.path()))?;
        db.insert("a", 20, 20)?;
        db.flush()?;
        let first = id(&storage, "a");
        storage.set_current_time_override(101);
        {
            let _writer = storage.runtime.write_limiter.acquire();
            assert_eq!(storage.sweep_expired_persisted_segments()?, 1);
        }
        assert!(storage.retention_prune_pending());
        let root = dir.path().canonicalize()?;
        for (path, message) in [
            (root.join(WAL_DIR_NAME), "empty WAL boundary fault"),
            (root, "prune checkpoint fault"),
        ] {
            let fault = crate::engine::fs_utils::fail_directory_sync_once(path, message);
            let err = storage.sweep_expired_persisted_segments().unwrap_err();
            drop(fault);
            assert!(err.to_string().contains(message), "{err}");
            assert!(storage.retention_prune_pending());
            assert_eq!(id(&storage, "a"), first);
            if limit == 1 {
                full(&db, 101);
            }
            assert!(matches!(
                db.insert("a", 101, true),
                Err(TsinkError::ValueTypeMismatch { .. })
            ));
            assert_engine_memory_usage_reconciled(&storage);
        }
        assert_eq!(storage.sweep_expired_persisted_segments()?, 0);
        assert_eq!(db.stats().series, 0);
        assert!(!storage.retention_prune_pending());
        db.insert("a", 101, true)?;
        assert!(id(&storage, "a") > first);
        db.close()?;
        let db = rolling(101, limit).open(dir.path())?;
        assert_eq!(db.query("a").collect()?, [DataPoint::new(101, true)]);
        db.close()?;
    }
    Ok(())
}

#[test]
fn uncertain_inventory_cannot_release_a_slot_or_resurrect_an_old_sample() -> Result<()> {
    for catalog in [false, true] {
        let dir = TempDir::new()?;
        let (storage, db) = open(rolling(100, 1), Some(dir.path()))?;
        db.insert("a", 20, 20)?;
        db.flush()?;
        let first = id(&storage, "a");
        storage.set_current_time_override(101);
        let mut target = dir.path().canonicalize()?;
        if !catalog {
            target.push(NUMERIC_LANE_ROOT);
        }
        {
            let _fault = crate::engine::fs_utils::fail_directory_sync_once(
                target,
                "uncertain retention inventory",
            );
            let err = storage.sweep_expired_persisted_segments().unwrap_err();
            assert!(
                err.to_string().contains("uncertain retention inventory"),
                "{err}"
            );
        }
        assert!(storage
            .persisted
            .persisted_index_dirty
            .load(Ordering::Acquire));
        assert_eq!(id(&storage, "a"), first);
        full(&db, 101);
        db.flush()?;
        assert_eq!(db.stats().series, 0);
        db.insert("a", 101, true)?;
        assert!(id(&storage, "a") > first);
        db.close()?;
        let db = Config::new()
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .open_existing(dir.path())?;
        assert_eq!(db.query("a").collect()?, [DataPoint::new(101, true)]);
        db.close()?;
    }
    Ok(())
}

#[test]
fn a_write_after_a_failed_retirement_is_recoverable_before_retry() -> Result<()> {
    let dir = TempDir::new()?;
    let (storage, db) = open(rolling(100, 1), Some(dir.path()))?;
    db.insert("a", 20, 20_i64)?;
    db.flush()?;
    // Ensure no incremental file can supply the definition if publication
    // reaches the checkpoint rename but fails to sync its parent.
    storage.checkpoint_series_registry_index()?;
    let first = id(&storage, "a");
    storage.set_current_time_override(101);
    {
        let _writer = storage.runtime.write_limiter.acquire();
        assert_eq!(storage.sweep_expired_persisted_segments()?, 1);
    }
    {
        let _fault = crate::engine::fs_utils::fail_directory_sync_once(
            dir.path().canonicalize()?,
            "after checkpoint rename",
        );
        let err = storage.sweep_expired_persisted_segments().unwrap_err();
        assert!(err.to_string().contains("after checkpoint rename"), "{err}");
    }
    let snapshot = SeriesRegistry::load_from_path(&dir.path().join(SERIES_INDEX_FILE_NAME))?;
    assert!(snapshot.all_series_ids().is_empty());
    assert!(snapshot.next_series_id_value() > first);
    full(&db, 101);
    db.insert("a", 101, 7_i64)?;
    assert_eq!(id(&storage, "a"), first);
    storage.stop_workers_and_release()?;
    drop(db);
    drop(storage);
    for _ in 0..2 {
        let db = Config::new()
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .open_existing(dir.path())?;
        assert_eq!(db.query("a").collect()?, [DataPoint::new(101, 7_i64)]);
        db.close()?;
    }
    Ok(())
}

#[test]
fn rejected_edits_do_not_trigger_expiry_before_validation() -> Result<()> {
    let key = MetricSeries::new("a", vec![]);
    for limit in [usize::MAX, 1] {
        let (storage, db) = open(rolling(100, limit), None)?;
        db.insert("a", 20, 7_i64)?;
        let binding = id(&storage, "a");
        storage.set_current_time_override(110);
        // A sweep is due, but neither a type error nor a single invalid
        // point in a replacement may initiate it.
        assert!(matches!(
            db.upsert("a", 110, true),
            Err(TsinkError::ValueTypeMismatch { .. })
        ));
        assert!(matches!(
            db.replace_exact_range(
                &key,
                20..111,
                &[DataPoint::new(110, 8_i64), DataPoint::new(20, 9_i64)]
            ),
            Err(TsinkError::OutOfRetention { timestamp: 20 })
        ));
        storage.set_current_time_override(100);
        assert_eq!(db.query("a").collect()?, [DataPoint::new(20, 7_i64)]);
        // A valid edit can trim the old sample, but still needs the ID
        // that was resolved in its private plan. Another key can claim
        // the slot once this replacement has itself expired.
        storage.set_current_time_override(110);
        db.replace_exact_range(&key, 110..111, &[DataPoint::new(110, 8_i64)])?;
        assert_eq!(id(&storage, "a"), binding);
        assert_eq!(db.query("a").collect()?, [DataPoint::new(110, 8_i64)]);
        storage.set_current_time_override(191);
        db.upsert("b", 191, true)?;
        assert_eq!(db.query("b").collect()?, [DataPoint::new(191, true)]);
        assert_eq!(db.stats().series, 1);
        assert_engine_memory_usage_reconciled(&storage);
        db.close()?;
    }
    Ok(())
}

#[test]
fn failed_edit_admission_leaves_expiry_retryable() -> Result<()> {
    let (storage, db) = open(rolling(100, 1), None)?;
    db.insert("a", 20, 7_i64)?;
    let old = db.query("a").iter()?;
    let original = id(&storage, "a");
    storage.set_current_time_override(110);
    // Both writes are individually valid. Cleanup may trim A, but must
    // protect its pending replacement until the whole batch is refused.
    assert!(matches!(
        db.upsert_batch(&[
            Row::new("a", DataPoint::new(110, 8_i64)),
            Row::new("b", DataPoint::new(110, true)),
        ]),
        Err(TsinkError::CardinalityLimitExceeded { .. })
    ));
    assert_eq!(id(&storage, "a"), original);
    assert_eq!(db.stats().series, 1);
    assert!(db.series(&SeriesSelection::new())?.is_empty());
    db.flush()?;
    assert_eq!(db.stats().series, 0);
    db.upsert("b", 110, true)?;
    assert_eq!(db.query("b").collect()?, [DataPoint::new(110, true)]);
    assert_eq!(
        old.collect::<Result<Vec<_>>>()?,
        [DataPoint::new(20, 7_i64)]
    );
    assert_engine_memory_usage_reconciled(&storage);
    db.close()?;
    Ok(())
}

#[test]
fn scheduled_cleanup_reuses_a_slot_before_write_resolution() -> Result<()> {
    for writers in [1, 4] {
        let (storage, db) = open(rolling(100, 1).with_max_writers(writers), None)?;
        db.insert("a", 20, 1)?;
        let old = db.query("a").iter()?;
        storage.set_current_time_override(110);
        db.insert("b", 110, true)?;
        assert_eq!(db.stats().series, 1);
        let selected = db.read_selection(&SeriesSelection::new(), 110..111)?;
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].series.name, "b");
        assert_eq!(selected[0].points, [DataPoint::new(110, true)]);
        let key = &selected[0].series;
        db.replace_exact_range(key, 110..111, &[DataPoint::new(110, false)])?;
        assert_eq!(db.query("b").collect()?, [DataPoint::new(110, false)]);
        db.mask_exact(key, 110..111)?;
        assert_eq!(db.masked_ranges(key)?, vec![110..111]);
        assert_eq!(old.collect::<Result<Vec<_>>>()?, [DataPoint::new(20, 1)]);
        assert_engine_memory_usage_reconciled(&storage);
        db.close()?;
    }
    Ok(())
}

#[test]
fn scheduled_and_explicit_cleanup_keep_the_boundary_with_future_samples() -> Result<()> {
    for disk in [false, true] {
        let dir = TempDir::new()?;
        let (storage, db) = open(rolling(100, 2), disk.then_some(dir.path()))?;
        db.insert("old", 20, 7)?;
        db.insert("clock", 110, 8)?;
        db.flush()?;
        assert_eq!(db.query("old").collect()?, [DataPoint::new(20, 7)]);
        assert!(matches!(
            db.insert("new", 110, 9),
            Err(TsinkError::CardinalityLimitExceeded { current: 2, .. })
        ));
        db.delete(&SeriesSelection::new().with_metric("clock"))?;
        assert_eq!(db.query("old").collect()?, [DataPoint::new(20, 7)]);
        assert_engine_memory_usage_reconciled(&storage);
        db.close()?;
    }
    Ok(())
}

#[test]
fn churn_and_reintroduction_retire_old_labels_and_keep_the_live_index() -> Result<()> {
    for disk in [false, true] {
        let dir = TempDir::new()?;
        let mut cfg = rolling(100, 2).with_chunk_points(1);
        if disk {
            cfg = cfg.with_data_path(dir.path());
        }
        // Include normal workers in the explicit flush contract.
        let storage = cfg.build()?;
        let db = Database::from_storage(Arc::clone(&storage));
        db.insert("fixed", 100, 42)?;
        db.flush()?;
        let fixed = id(&storage, "fixed");
        let mut last = fixed;
        let stable = storage.catalog.registry.read().memory_usage_bytes();
        for now in 100..164 {
            let tag = if now % 2 == 0 {
                "again".to_owned()
            } else {
                format!("unique-{now}")
            };
            let labels = [Label::new("tag", tag)];
            db.insert_labeled("rolling", &labels, now - 80, now)?;
            let next = storage
                .catalog
                .registry
                .read()
                .resolve_existing("rolling", &labels)
                .unwrap()
                .series_id;
            assert!(next > last);
            last = next;
            assert!(matches!(
                db.insert("overflow", now, true),
                Err(TsinkError::CardinalityLimitExceeded { current: 2, .. })
            ));
            storage.set_current_time_override(now + 1);
            db.flush()?;
            assert_eq!(db.stats().series, 1);
            assert_eq!(db.stats().reserved_write_bytes, 0);
            assert_eq!(db.query("fixed").collect()?, [DataPoint::new(100, 42)]);
            assert!(db
                .series(&SeriesSelection::new().with_metric("rolling"))?
                .is_empty());
            {
                let registry = storage.catalog.registry.read();
                assert_eq!(registry.all_series_ids(), [fixed]);
                assert_eq!(registry.memory_usage_bytes(), stable);
                assert!(registry.resolve_existing("rolling", &labels).is_none());
                assert!(registry.series_id_postings_for_label_name("tag").is_none());
            }
            let _maintenance = storage.background_maintenance_gate();
            assert_engine_memory_usage_reconciled(&storage);
        }
        db.close()?;
        if disk {
            let (storage, db) = open(rolling(164, 2), Some(dir.path()))?;
            assert_eq!(db.stats().series, 1);
            assert_eq!(db.query("fixed").collect()?, [DataPoint::new(100, 42)]);
            db.insert("reused", 164, false)?;
            assert!(id(&storage, "reused") > last);
            db.close()?;
        }
    }
    Ok(())
}

#[test]
fn removing_interior_dictionary_entries_preserves_other_bindings() -> Result<()> {
    for disk in [false, true] {
        let dir = TempDir::new()?;
        let (storage, db) = open(rolling(100, 4), disk.then_some(dir.path()))?;
        let left = [Label::new("room", "left")];
        let right = [Label::new("room", "right")];
        db.insert_labeled("s", &left, 100, 1)?;
        db.insert_labeled("s", &[Label::new("room", "old")], 20, 2)?;
        db.insert_labeled("old", &[Label::new("old", "right")], 20, 3)?;
        db.insert_labeled("s", &right, 100, 4)?;
        db.flush()?;
        storage.set_current_time_override(101);
        db.flush()?;
        assert_eq!(db.stats().series, 2);
        if disk {
            // Read the actual retirement checkpoint before close can replace it.
            let checkpoint =
                SeriesRegistry::load_from_path(&dir.path().join(SERIES_INDEX_FILE_NAME))?;
            assert_eq!(checkpoint.metric_dictionary_len(), 1);
            assert_eq!(checkpoint.label_name_dictionary_len(), 1);
            assert_eq!(checkpoint.label_value_dictionary_len(), 2);
            for labels in [&left, &right] {
                let stored = checkpoint.resolve_existing("s", labels).unwrap();
                assert_eq!(
                    checkpoint.series_value_family(stored.series_id),
                    Some(SeriesValueFamily::I64)
                );
                assert_eq!(
                    stored.series_id,
                    storage
                        .catalog
                        .registry
                        .read()
                        .resolve_existing("s", labels)
                        .unwrap()
                        .series_id
                );
            }
        }
        {
            let registry = storage.catalog.registry.read();
            assert_eq!(registry.metric_dictionary_len(), 1);
            assert_eq!(registry.label_name_dictionary_len(), 1);
            assert_eq!(registry.label_value_dictionary_len(), 2);
            assert!(registry.label_name_id("old").is_none());
        }
        let surviving =
            db.series(&SeriesSelection::new().with_matcher(SeriesMatcher::equal("old", "")))?;
        assert_eq!(surviving.len(), 2);
        assert_eq!(
            db.query("s").labels(&left).collect()?,
            [DataPoint::new(100, 1)]
        );
        assert_eq!(
            db.query("s").labels(&right).collect()?,
            [DataPoint::new(100, 4)]
        );
        assert_engine_memory_usage_reconciled(&storage);
        db.close()?;
    }
    Ok(())
}

#[test]
fn type_lifetime_depends_on_physical_references_at_any_limit() -> Result<()> {
    let masked = MetricSeries::new("masked", vec![]);
    for disk in [false, true] {
        for limit in [2, usize::MAX] {
            let dir = TempDir::new()?;
            let path = disk.then_some(dir.path());
            let (storage, db) = open(rolling(100, limit), path)?;
            db.insert("a", 20, 1_i64)?;
            db.insert("a", 21, 2_i64)?;
            db.insert("masked", 20, 3_i64)?;
            db.mask_exact(&masked, 110..120)?;
            db.flush()?;
            let pinned = db.query("a").iter()?;
            let first = id(&storage, "a");

            storage.set_current_time_override(101);
            db.flush()?;
            assert_eq!(db.query("a").collect()?, [DataPoint::new(21, 2_i64)]);
            assert_eq!(db.stats().series, 2);
            assert_engine_memory_usage_reconciled(&storage);

            storage.set_current_time_override(102);
            assert!(db.series(&SeriesSelection::new())?.is_empty());
            assert!(matches!(
                db.insert("a", 102, true),
                Err(TsinkError::ValueTypeMismatch { .. })
            ));
            assert_eq!(id(&storage, "a"), first);
            db.flush()?;
            assert_eq!(db.stats().series, 1);
            db.insert("a", 102, true)?;
            assert!(id(&storage, "a") > first);
            assert_eq!(
                pinned.collect::<Result<Vec<_>>>()?,
                [DataPoint::new(20, 1_i64), DataPoint::new(21, 2_i64)]
            );
            let check = |db: &Database| -> Result<()> {
                assert_eq!(db.stats().series, 2);
                assert_eq!(db.query("a").collect()?, [DataPoint::new(102, true)]);
                assert_eq!(db.masked_ranges(&masked)?, vec![110..120]);
                assert!(matches!(
                    db.upsert("masked", 102, true),
                    Err(TsinkError::ValueTypeMismatch { .. })
                ));
                assert!(matches!(
                    db.insert("masked", 110, 4_i64),
                    Err(TsinkError::RangeMasked { .. })
                ));
                if limit == 2 {
                    assert!(matches!(
                        db.insert("new", 102, true),
                        Err(TsinkError::CardinalityLimitExceeded { current: 2, .. })
                    ));
                }
                Ok(())
            };
            check(&db)?;
            assert_engine_memory_usage_reconciled(&storage);
            db.close()?;
            if let Some(path) = path {
                let reopened = rolling(102, limit).open(path)?;
                check(&reopened)?;
                reopened.close()?;
            }
        }
    }
    Ok(())
}

#[test]
fn reopening_above_the_limit_keeps_existing_keys_writable() -> Result<()> {
    let dir = TempDir::new()?;
    let db = rolling(100, usize::MAX).open(dir.path())?;
    db.insert("a", 100, 1)?;
    db.insert("b", 100, 2)?;
    db.close()?;

    let db = rolling(100, 1).open(dir.path())?;
    assert_eq!(db.stats().series, 2);
    db.insert("a", 101, 3)?;
    db.upsert("b", 100, 4)?;
    for result in [db.insert("c", 101, 5), db.upsert("c", 101, 5)] {
        assert!(matches!(
            result,
            Err(TsinkError::CardinalityLimitExceeded {
                current: 2,
                limit: 1,
                requested: 1
            })
        ));
    }
    db.close()?;
    let db = rolling(100, 1).open(dir.path())?;
    assert_eq!(db.stats().series, 2);
    assert_eq!(
        db.query("a").collect()?,
        [DataPoint::new(100, 1), DataPoint::new(101, 3)]
    );
    assert_eq!(db.query("b").collect()?, [DataPoint::new(100, 4)]);
    assert!(db.query("c").collect()?.is_empty());
    db.close()
}

#[test]
fn disk_correction_does_not_queue_replaced_keys_for_expiry() -> Result<()> {
    for limit in [100, usize::MAX] {
        let dir = TempDir::new()?;
        let (storage, db) = open(rolling(100, limit), Some(dir.path()))?;
        let rows = (0..100)
            .map(|i| Row::new(format!("sample_{i}"), DataPoint::new(100, i)))
            .collect::<Vec<_>>();
        db.upsert_batch(&rows)?;

        // Use exactly the admission estimate for one identical correction.
        storage.memory.budget_bytes.store(1, Ordering::Release);
        let Err(TsinkError::MemoryBudgetExceeded { required, .. }) = db.upsert_batch(&rows) else {
            panic!("expected rejection under the one-byte budget")
        };
        storage
            .memory
            .budget_bytes
            .store(required as u64, Ordering::Release);
        db.upsert_batch(&rows)?;
        db.upsert_batch(&rows)?;
        assert!(storage.catalog.retention_candidates.lock().is_empty());
        assert_eq!(db.stats().series, rows.len());
        assert_engine_memory_usage_reconciled(&storage);

        // Later removal of the actual last references must still retire the keys.
        storage.set_current_time_override(181);
        db.flush()?;
        assert_eq!(db.stats().series, 0);
        assert_engine_memory_usage_reconciled(&storage);
        db.close()?;
    }
    Ok(())
}

#[test]
fn partial_disk_corrections_reuse_timestamp_and_segment_tables() -> Result<()> {
    let dir = TempDir::new()?;
    let (storage, db) = open(Config::new().with_memory_budget(2 << 20), Some(dir.path()))?;
    // Fill both tables. Each key contributes one multi-timestamp chunk.
    let rows: Vec<_> = (0..224)
        .flat_map(|i| (1..=2).map(move |t| Row::new(format!("s{i}"), DataPoint::new(t, i))))
        .collect();
    for group in rows.chunks(16) {
        db.upsert_batch(group)?;
    }
    assert_eq!(db.stats().segments, 28);
    let before = db.stats().memory_bytes;
    for _ in 0..3 {
        db.upsert_batch(&rows[..16])?;
        assert_engine_memory_usage_reconciled(&storage);
        assert!(db.stats().memory_bytes <= before);
    }
    for i in [0, 223] {
        assert_eq!(
            db.query(&format!("s{i}")).collect()?,
            [DataPoint::new(1, i), DataPoint::new(2, i)]
        );
    }
    db.close()
}

#[test]
fn discovery_during_rejected_inserts_does_not_retain_visibility_summaries() -> Result<()> {
    for disk in [false, true] {
        let dir = TempDir::new()?;
        let (storage, db) = open(rolling(100, usize::MAX), disk.then_some(dir.path()))?;
        let reader = db.clone();
        let filter = SeriesSelection::new().with_metric("uncommitted");
        // The registry can expose a provisional ID to filtered discovery.
        *storage.persist_test_hooks.post_resolve_hook.write() = Some(Arc::new(move || {
            assert!(reader.series(&filter).unwrap().is_empty());
        }));
        for _ in 0..16 {
            assert!(matches!(
                db.insert("uncommitted", 1, 5),
                Err(TsinkError::OutOfRetention { .. })
            ));
        }
        storage.persist_test_hooks.post_resolve_hook.write().take();
        db.flush()?;
        assert_eq!(db.stats().series, 0);
        assert!(storage
            .visibility
            .series_visibility_summaries
            .read()
            .is_empty());
        assert_engine_memory_usage_reconciled(&storage);
        db.insert("uncommitted", 100, true)?;
        assert_eq!(
            db.query("uncommitted").collect()?,
            [DataPoint::new(100, true)]
        );
        db.close()?;
    }
    Ok(())
}

#[test]
fn compaction_releases_overlapping_input_and_output_capacity() -> Result<()> {
    let dir = TempDir::new()?;
    let config = Config::new()
        .with_chunk_points(2)
        .with_memory_budget(2 << 20);
    let (storage, db) = open(config, Some(dir.path()))?;
    // Each series has three chunks before and after the merge.
    let rows: Vec<_> = (0..112)
        .flat_map(|i| (0..5).map(move |t| Row::new(format!("s{i}"), DataPoint::new(t, i))))
        .collect();
    for group in rows.chunks(111 * 5) {
        db.upsert_batch(group)?;
    }
    let before = db.stats();
    assert_eq!(before.segments, 2);
    storage.compact_until_settled()?;
    storage.sync_persisted_segments_from_disk_if_dirty()?;
    let after = db.stats();
    assert_eq!(after.segments, 1);
    assert_eq!(after.series, before.series);
    assert_engine_memory_usage_reconciled(&storage);
    assert!(after.memory_bytes <= before.memory_bytes);
    for i in [0, 111] {
        assert_eq!(
            db.query(&format!("s{i}")).collect()?,
            (0..5).map(|t| DataPoint::new(t, i)).collect::<Vec<_>>()
        );
    }
    db.close()
}
