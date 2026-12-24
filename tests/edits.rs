//! Public contracts shared by memory, logged and unlogged databases.
use std::time::Duration;
use tempfile::tempdir;
use tsink::{
    Aggregation, Config, DataPoint, Database, Durability, Label, Result, Row, SeriesMatcher,
    SeriesSelection, TsinkError,
};

fn exercise(
    cfg: Config,
    change: impl Fn(&Database) -> Result<()>,
    check: impl Fn(&Database) -> Result<()>,
) -> Result<()> {
    let memory = cfg.clone().in_memory()?;
    change(&memory)?;
    check(&memory)?;
    memory.close()?;
    for mode in [
        Durability::Sync,
        Durability::NoWal,
        Durability::Periodic(Duration::from_secs(3600)),
    ] {
        let dir = tempdir()?;
        let live = dir.path().join("live");
        let backup = dir.path().join("backup");
        let restored = dir.path().join("restored");
        let cfg = cfg.clone().with_durability(mode);
        let db = cfg.clone().open(&live)?;
        change(&db)?;
        check(&db)?;
        db.snapshot(&backup)?;
        db.close()?;
        Database::restore(backup, &restored)?;
        for path in [live, restored] {
            let db = cfg.clone().open(path)?;
            check(&db)?;
            db.close()?;
        }
    }
    Ok(())
}

#[test]
fn backfill_survives_repeated_partial_deletions_and_old_readers() -> Result<()> {
    let room = [Label::new("room", "lab")];
    let selected = SeriesSelection::new()
        .with_metric("temperature")
        .with_matcher(SeriesMatcher::equal("room", "lab"))
        .with_range(-1..3);
    exercise(
        Config::new().with_chunk_points(3),
        |db| {
            db.insert("temperature", 0, 28)?;
            let insert = |ts, value: i64| db.insert_labeled("temperature", &room, ts, value);
            for ts in -2..2 {
                insert(ts, ts)?;
            }
            db.flush()?;
            for ts in 1..4 {
                insert(ts, ts)?;
            }
            insert(0, 99)?;
            let before = db.query("temperature").labels(&room).iter()?;
            assert_eq!(db.delete(&selected)?.matched_series, 1);
            assert_eq!(db.delete(&selected)?.matched_series, 0);
            insert(0, 17)?;
            db.flush()?;
            assert_eq!(db.delete(&selected)?.matched_series, 1);
            insert(-1, 19)?;
            insert(0, 20)?;
            assert_eq!(
                before.collect::<Result<Vec<_>>>()?,
                [
                    DataPoint::new(-2, -2),
                    DataPoint::new(-1, -1),
                    DataPoint::new(0, 0),
                    DataPoint::new(0, 99),
                    DataPoint::new(1, 1),
                    DataPoint::new(2, 2),
                    DataPoint::new(3, 3)
                ]
            );
            Ok(())
        },
        |db| {
            let q = db.query("temperature").labels(&room);
            assert_eq!(
                q.clone().collect()?,
                [
                    DataPoint::new(-2, -2),
                    DataPoint::new(-1, 19),
                    DataPoint::new(0, 20),
                    DataPoint::new(3, 3)
                ]
            );
            assert_eq!(
                q.aggregate(Aggregation::Sum)?.unwrap().value_as_f64(),
                Some(40.0)
            );
            assert_eq!(
                db.query("temperature").latest()?,
                Some(DataPoint::new(0, 28))
            );
            assert_eq!(db.series(&selected)?.len(), 1);
            Ok(())
        },
    )
}

#[test]
fn full_deletion_releases_cardinality_and_allows_a_new_value_family() -> Result<()> {
    let all = SeriesSelection::new();
    exercise(
        Config::new().with_cardinality_limit(1),
        |db| {
            db.insert("a", 1, 1)?;
            db.flush()?;
            db.insert("a", 2, 2)?;
            assert_eq!(db.delete(&all.clone().with_range(1..2))?.matched_series, 1);
            assert!(matches!(
                db.insert("b", 1, false),
                Err(TsinkError::CardinalityLimitExceeded { .. })
            ));
            assert_eq!(db.delete(&all)?.matched_series, 1);
            assert_eq!(db.stats().series, 0);
            assert!(db.series(&all)?.is_empty());
            db.insert("b", 1, false)?;
            assert_eq!(
                db.replace_range(&all, &[Row::new("a", DataPoint::new(1, "new"))])?
                    .matched_series,
                1
            );
            Ok(())
        },
        |db| {
            assert_eq!(db.stats().series, 1);
            assert_eq!(db.query("a").collect()?, [DataPoint::new(1, "new")]);
            assert!(db.query("b").latest()?.is_none());
            Ok(())
        },
    )
}

#[test]
fn upsert_replaces_ties_by_input_order_in_both_lanes() -> Result<()> {
    let labels = [Label::new("a", "1"), Label::new("b", "2")];
    exercise(
        Config::new().with_chunk_points(2),
        |db| {
            for t in [i64::MIN + 1, 0, 1, i64::MAX - 1] {
                db.insert("n", t, 8)?;
                db.insert("n", t, 9)?;
                db.insert_labeled("s", &labels, t, "old")?;
            }
            db.flush()?;
            db.insert("n", 0, 10)?;
            db.upsert("n", 0, 1)?;
            db.upsert_labeled("s", &labels, 0, "updated")?;
            let batch = [
                Row::new("n", DataPoint::new(i64::MAX - 1, 20)),
                Row::new("n", DataPoint::new(i64::MIN + 1, -3)),
                Row::new("n", DataPoint::new(i64::MAX - 1, 2)),
                Row::with_labels("s", labels.to_vec(), DataPoint::new(1, "first")),
                Row::with_labels(
                    "s",
                    labels.iter().cloned().rev().collect(),
                    DataPoint::new(1, "final"),
                ),
                Row::new("new", DataPoint::new(5, true)),
            ];
            db.upsert_batch(&batch)?;
            db.upsert_batch(&batch)?;
            db.insert("n", 0, 2)?;
            Ok(())
        },
        |db| {
            assert_eq!(
                db.query("n").collect()?,
                [
                    DataPoint::new(i64::MIN + 1, -3),
                    DataPoint::new(0, 1),
                    DataPoint::new(0, 2),
                    DataPoint::new(1, 8),
                    DataPoint::new(1, 9),
                    DataPoint::new(i64::MAX - 1, 2)
                ]
            );
            assert_eq!(
                db.query("s").labels(&labels).collect()?,
                [
                    DataPoint::new(i64::MIN + 1, "old"),
                    DataPoint::new(0, "updated"),
                    DataPoint::new(1, "final"),
                    DataPoint::new(i64::MAX - 1, "old")
                ]
            );
            assert_eq!(db.query("new").latest()?, Some(DataPoint::new(5, true)));
            Ok(())
        },
    )
}

#[test]
fn permanent_masks_reject_complete_batches_and_preserve_other_ranges() -> Result<()> {
    let mask = SeriesSelection::new().with_metric("a").with_range(1..3);
    let all = SeriesSelection::new();
    let bad = [
        Row::new("new", DataPoint::new(1, 1)),
        Row::new("a", DataPoint::new(2, 4)),
    ];
    exercise(
        Config::new(),
        |db| {
            db.insert("a", 1, 2)?;
            db.insert("a", 3, 3)?;
            assert_eq!(db.mask(&mask)?.tombstones_applied, 1);
            assert_eq!(db.mask(&mask)?.tombstones_applied, 0);
            db.delete(&all)?;
            db.insert("a", 3, 5)?;
            db.insert("b", 2, "allowed")?;
            db.flush()
        },
        |db| {
            let before = db.stats();
            assert!(matches!(
                db.insert_batch(&bad),
                Err(TsinkError::RangeMasked { timestamp: 2 })
            ));
            assert!(matches!(
                db.upsert_batch(&bad),
                Err(TsinkError::RangeMasked { timestamp: 2 })
            ));
            assert!(matches!(
                db.replace_range(&all, &bad),
                Err(TsinkError::RangeMasked { timestamp: 2 })
            ));
            let after = db.stats();
            assert_eq!(after.series, before.series);
            assert_eq!(after.wal_bytes, before.wal_bytes);
            assert_eq!(after.memory_bytes, before.memory_bytes);
            assert_eq!(db.query("a").collect()?, [DataPoint::new(3, 5)]);
            assert_eq!(db.query("b").collect()?, [DataPoint::new(2, "allowed")]);
            Ok(())
        },
    )
}

#[test]
fn replacements_validate_all_rows_before_removing_anything() -> Result<()> {
    let room = vec![Label::new("room", "lab")];
    let selection = SeriesSelection::new()
        .with_range(1..3)
        .with_metric("a")
        .with_matcher(SeriesMatcher::equal("room", "lab"));
    let row = |t, v: i64| Row::with_labels("a", room.clone(), DataPoint::new(t, v));
    exercise(
        Config::new().with_cardinality_limit(2),
        |db| {
            db.insert_batch(&[row(1, 5), row(2, 6), row(3, 7)])?;
            for invalid in [
                row(3, 4),
                Row::new("a", DataPoint::new(1, 1)),
                Row::with_labels("b", room.clone(), DataPoint::new(1, 2)),
            ] {
                assert!(matches!(
                    db.replace_range(&selection, &[row(2, 9), invalid]),
                    Err(TsinkError::ReplacementOutsideSelection { row: 1 })
                ));
            }
            assert!(matches!(
                db.upsert_batch(&[
                    row(1, 3),
                    Row::with_labels("a", room.clone(), DataPoint::new(2, false))
                ]),
                Err(TsinkError::ValueTypeMismatch { .. })
            ));
            assert!(matches!(
                db.upsert_batch(&[
                    row(1, 3),
                    Row::new("b", DataPoint::new(1, false)),
                    Row::new("c", DataPoint::new(1, 1))
                ]),
                Err(TsinkError::CardinalityLimitExceeded { .. })
            ));
            assert_eq!(db.stats().series, 1);
            assert_eq!(
                db.query("a").labels(&room).collect()?,
                [
                    DataPoint::new(1, 5),
                    DataPoint::new(2, 6),
                    DataPoint::new(3, 7)
                ]
            );
            db.replace_range(&selection, &[row(2, 8), row(2, 7), row(2, 7)])?;
            Ok(())
        },
        |db| {
            assert_eq!(
                db.query("a").labels(&room).collect()?,
                [
                    DataPoint::new(2, 7),
                    DataPoint::new(2, 8),
                    DataPoint::new(3, 7)
                ]
            );
            assert_eq!(db.stats().series, 1);
            Ok(())
        },
    )
}

#[test]
fn memory_corrections_leave_unrelated_active_partitions_open() -> Result<()> {
    let db = Config::new()
        .with_partition_duration(Duration::from_nanos(100))
        .with_max_active_partition_heads_per_series(1)
        .with_reject_late_writes(true)
        .in_memory()?;
    db.insert("other", 101, 1)?;
    for t in [3, 2, 4, 0, 1] {
        db.insert("sample", t, t)?;
    }
    db.delete(
        &SeriesSelection::new()
            .with_metric("sample")
            .with_range(1..3),
    )?;
    db.upsert("sample", 3, -1)?;
    assert_eq!(
        db.query("sample").collect()?,
        [
            DataPoint::new(0, 0),
            DataPoint::new(3, -1),
            DataPoint::new(4, 4)
        ]
    );
    assert!(matches!(
        db.insert("other", 99, 2),
        Err(TsinkError::LateWritePartitionFanoutExceeded { .. })
    ));
    assert_eq!(db.query("other").collect()?, [DataPoint::new(101, 1)]);
    db.close()
}

#[test]
fn replacement_and_mask_match_the_same_missing_labels_as_discovery() -> Result<()> {
    let selected = SeriesSelection::new()
        .with_metric("t")
        .with_matcher(SeriesMatcher::regex_match("room", "lab-[12]"))
        .with_matcher(SeriesMatcher::equal("floor", ""))
        .with_range(0..2);
    let first = vec![Label::new("room", "lab-1")];
    let second = vec![Label::new("room", "lab-2"), Label::new("floor", "")];
    let other = vec![Label::new("room", "lab-1"), Label::new("floor", "upper")];
    exercise(
        Config::new(),
        |db| {
            db.insert_labeled("t", &first, 0, 90)?;
            db.insert_labeled("t", &other, 0, 20)?;
            assert_eq!(db.series(&selected)?.len(), 1);
            let replacement = [Row::with_labels("t", second.clone(), DataPoint::new(1, 21))];
            assert_eq!(db.replace_range(&selected, &replacement)?.matched_series, 1);
            assert_eq!(db.series(&selected)?.len(), 1);
            assert!(db.query("t").labels(&first).latest()?.is_none());
            assert_eq!(db.mask(&selected)?.matched_series, 1);
            db.insert_labeled("t", &first, 1, 18)?;
            Ok(())
        },
        |db| {
            assert!(matches!(
                db.insert_labeled("t", &second, 0, 20),
                Err(TsinkError::RangeMasked { timestamp: 0 })
            ));
            assert_eq!(db.series(&selected)?[0].labels, first);
            assert_eq!(
                db.query("t").labels(&first).latest()?,
                Some(DataPoint::new(1, 18))
            );
            assert_eq!(
                db.query("t").labels(&other).latest()?,
                Some(DataPoint::new(0, 20))
            );
            Ok(())
        },
    )
}
