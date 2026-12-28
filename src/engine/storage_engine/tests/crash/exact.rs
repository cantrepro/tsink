//! Kill the writer, then (for committed operations) the recovery process.
//! The second and third reopens have no retention filter to hide stale rows.
use super::*;

fn settings() -> Config {
    Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_cardinality_limit(3)
        .with_current_time_override_for_tests(4)
}

fn key() -> MetricSeries {
    MetricSeries {
        name: "n".into(),
        labels: vec![],
    }
}

pub(super) fn child(root: &Path, scenario: &str, target: &str) -> Result<()> {
    let path = root.join("db");
    let pause = || arm(target.into(), root.join("ready"));
    if scenario == "recover" {
        pause();
        settings().open_existing(&path)?;
        panic!("did not pause during recovery at {target}");
    }
    let mut cfg = settings().with_data_path(&path);
    if scenario == "cleanup" {
        cfg = cfg.with_retention(Duration::from_secs(10));
    }
    let engine = super::super::super::bootstrap::open(cfg, false)?;
    let db = Database::from_storage(engine.clone());
    let mut acks = fs::File::create_new(root.join("ack"))?;
    let mut ack = |tag| -> Result<()> {
        acks.write_all(&[tag])?;
        acks.sync_all()?;
        Ok(())
    };
    db.insert_batch(&[
        Row::new("n", DataPoint::new(1, 1_i64)),
        Row::with_labels("n", vec![Label::new("a", "")], DataPoint::new(3, 33_i64)),
        Row::new("s", DataPoint::new(4, "keep")),
    ])?;
    ack(1)?;
    db.flush()?;
    if scenario == "cleanup" {
        engine.set_current_time_override(13);
        pause();
        db.flush()?;
        assert_eq!(db.stats().series, 2);
        // Only the synchronized log contains this new binding and type.
        db.insert("n", 13, true)?;
    } else {
        db.insert("n", 2, 2_i64)?;
        ack(2)?;
        pause();
        match scenario {
            "replace" => {
                db.replace_exact_range(
                    &key(),
                    1..3,
                    &[DataPoint::new(1, 10_i64), DataPoint::new(2, 20_i64)],
                )?;
            }
            "delete" => {
                db.delete_exact(&key(), 1..3)?;
            }
            "mask" => {
                db.mask_exact(&key(), 1..3)?;
            }
            _ => unreachable!(),
        }
    }
    ack(3)?;
    hit("acknowledged");
    panic!("did not reach {scenario}/{target}");
}

fn interrupt(root: &Path, scenario: &str, target: &str) -> Result<()> {
    eprintln!("terminating {scenario} at {target}");
    terminate(root, &format!("{scenario}/{target}"))?;
    fs::remove_file(root.join("ready"))?;
    Ok(())
}

fn check_neighbors(db: &Database) -> Result<()> {
    let labeled = MetricSeries {
        name: "n".into(),
        labels: vec![Label::new("a", "")],
    };
    assert!(db.masked_ranges(&labeled)?.is_empty());
    assert_eq!(
        db.query("n").labels(&labeled.labels).collect()?,
        [DataPoint::new(3, 33_i64)]
    );
    assert_eq!(db.query("s").collect()?, [DataPoint::new(4, "keep")]);
    Ok(())
}

#[test]
fn interrupted_exact_edits_and_recovery_preserve_neighbors_and_acknowledged_values() -> Result<()> {
    for (scenario, cuts) in [
        (
            "replace",
            &[
                "edit.staged",
                "edit.renamed",
                "edit.installed",
                "acknowledged",
            ][..],
        ),
        (
            "delete",
            &["edit.staged", "edit.renamed", "acknowledged"][..],
        ),
        (
            "mask",
            &["delete.synced", "delete.renamed", "acknowledged"][..],
        ),
    ] {
        for &cut in cuts {
            let dir = TempDir::new()?;
            let root = dir.path();
            interrupt(root, scenario, cut)?;
            let acks = fs::read(root.join("ack"))?;
            assert_eq!(
                acks,
                if cut == "acknowledged" {
                    &[1, 2, 3][..]
                } else {
                    &[1, 2]
                }
            );
            if cut == "edit.renamed" {
                if scenario == "replace" {
                    interrupt(root, "recover", "edit.promoted")?;
                }
                interrupt(root, "recover", "edit.blob")?;
            }
            interrupt(root, "recover", "recovery.replayed")?;
            let committed = !matches!(cut, "edit.staged" | "delete.synced");
            for _ in 0..2 {
                let db = settings().open_existing(root.join("db"))?;
                check_neighbors(&db)?;
                let expected = match (scenario, committed) {
                    (_, false) => vec![DataPoint::new(1, 1_i64), DataPoint::new(2, 2_i64)],
                    ("replace", true) => vec![DataPoint::new(1, 10_i64), DataPoint::new(2, 20_i64)],
                    _ => vec![],
                };
                assert_eq!(db.query("n").collect()?, expected);
                if scenario == "mask" && committed {
                    assert_eq!(db.masked_ranges(&key())?, vec![1..3]);
                    assert!(matches!(
                        db.insert("n", 2, 2_i64),
                        Err(TsinkError::RangeMasked { timestamp: 2 })
                    ));
                } else {
                    assert!(db.masked_ranges(&key())?.is_empty());
                }
                assert_eq!(
                    db.stats().series,
                    if scenario == "delete" && committed {
                        2
                    } else {
                        3
                    }
                );
                db.close()?;
            }
        }
    }
    Ok(())
}

#[test]
fn interrupted_cleanup_checkpoint_and_binding_reuse_are_replay_safe() -> Result<()> {
    for cut in [
        "retention.committed",
        "retention.removed",
        "retention.before_checkpoint",
        "registry.checkpoint",
        "retention.checkpoint",
        "acknowledged",
    ] {
        let dir = TempDir::new()?;
        let root = dir.path();
        interrupt(root, "cleanup", cut)?;
        let reused = cut == "acknowledged";
        assert_eq!(
            fs::read(root.join("ack"))?,
            if reused { &[1, 3][..] } else { &[1] }
        );
        interrupt(root, "recover", "recovery.replayed")?;
        for pass in 0..2 {
            let db = settings().open_existing(root.join("db"))?;
            check_neighbors(&db)?;
            if pass == 0 && !reused {
                assert!(db.query("n").collect()?.is_empty());
                assert_eq!(db.stats().series, 2);
                db.insert("n", 13, true)?;
            }
            assert_eq!(db.query("n").collect()?, [DataPoint::new(13, true)]);
            assert_eq!(db.stats().series, 3);
            db.close()?;
        }
    }
    Ok(())
}
