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
            assert_eq!(db.series(&selected)?[0].labels(), first);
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

fn key(name: &str, labels: &[(&str, &str)]) -> tsink::MetricSeries {
    tsink::MetricSeries::new(
        name,
        labels.iter().map(|&(k, v)| Label::new(k, v)).collect(),
    )
}

#[test]
fn exact_edits_isolate_complete_keys_and_half_open_endpoints() -> Result<()> {
    let keys = [
        key("m", &[]),
        key("m", &[("a", "")]),
        key("m", &[("a", "x")]),
        key("m", &[("a", "x"), ("b", "y")]),
        key("other", &[("a", "x")]),
    ];
    let value = |i: usize, t: i64| DataPoint::new(t, i as i64 * 100 + t);
    for operation in ["delete", "replace", "mask"] {
        for target in 0..keys.len() {
            let mut labels = keys[target].labels().to_vec();
            labels.reverse();
            let selected = tsink::MetricSeries::new(&keys[target].name, labels);
            exercise(
                Config::new(),
                |db| {
                    for times in [[9, 10], [19, 20]] {
                        let mut rows = Vec::new();
                        for (i, k) in keys.iter().enumerate() {
                            for t in times {
                                rows.push(Row::with_labels(
                                    &k.name,
                                    k.labels().to_vec(),
                                    value(i, t),
                                ));
                            }
                        }
                        db.insert_batch(&rows)?;
                        if times[0] == 9 {
                            db.flush()?;
                        }
                    }
                    let matches = |a: &str| {
                        db.series(
                            &SeriesSelection::new()
                                .with_metric("m")
                                .with_matcher(SeriesMatcher::equal("a", a)),
                        )
                    };
                    assert_eq!(matches("")?, keys[..2]);
                    assert_eq!(matches("x")?, keys[2..4]);
                    let changed = match operation {
                        "delete" => db.delete_exact(&selected, 10..20)?,
                        "replace" => db.replace_exact_range(
                            &selected,
                            10..20,
                            &[
                                DataPoint::new(10, -1),
                                DataPoint::new(10, -2),
                                DataPoint::new(10, -1),
                            ],
                        )?,
                        _ => db.mask_exact(&selected, 10..20)?,
                    };
                    assert_eq!(
                        changed,
                        tsink::DeleteSeriesResult {
                            matched_series: 1,
                            tombstones_applied: 1
                        }
                    );
                    Ok(())
                },
                |db| {
                    assert_eq!(db.series(&SeriesSelection::new().with_range(0..21))?, keys);
                    for (i, result) in db.read_many(&keys, 0..21)?.into_iter().enumerate() {
                        let mut expected = vec![value(i, 9)];
                        if i != target {
                            expected.extend([value(i, 10), value(i, 19)]);
                        } else if operation == "replace" {
                            expected.extend([DataPoint::new(10, -2), DataPoint::new(10, -1)]);
                        }
                        expected.push(value(i, 20));
                        assert_eq!(result.series, keys[i]);
                        assert_eq!(result.points, expected, "{operation} of {selected:?}");
                    }
                    if operation == "mask" {
                        assert!(matches!(
                            db.insert_labeled(&selected.name, selected.labels(), 19, 0),
                            Err(TsinkError::RangeMasked { timestamp: 19 })
                        ));
                    }
                    Ok(())
                },
            )?;
        }
    }
    Ok(())
}

#[test]
fn exact_edits_validate_before_changing_or_creating_a_series() -> Result<()> {
    let series = key("m", &[("b", "2"), ("a", "1")]);
    let missing = key("m", &[("a", "1")]);
    exercise(
        Config::new().with_cardinality_limit(1),
        |db| {
            assert!(matches!(
                db.mask_exact(&series, 10..20),
                Err(TsinkError::SeriesNotFound)
            ));
            assert_eq!(db.delete_exact(&series, 10..20)?, Default::default());
            assert_eq!(
                db.replace_exact_range(&series, 10..20, &[])?,
                Default::default()
            );
            assert_eq!(db.stats().series, 0);
            let before = [DataPoint::new(10, 1), DataPoint::new(19, 2)];
            assert_eq!(
                db.replace_exact_range(&series, 10..20, &before)?,
                Default::default()
            );
            assert!(matches!(
                db.mask_exact(&missing, 10..20),
                Err(TsinkError::SeriesNotFound)
            ));
            assert_eq!(db.delete_exact(&missing, 10..20)?, Default::default());
            for end in [10, 9] {
                for result in [
                    db.delete_exact(&series, 10..end),
                    db.mask_exact(&series, 10..end),
                    db.replace_exact_range(&series, 10..end, &[]),
                ] {
                    assert!(matches!(result, Err(TsinkError::InvalidTimeRange { .. })));
                }
            }
            for invalid in [key("m", &[("", "")]), key("m", &[("a", "1"), ("a", "2")])] {
                for result in [
                    db.delete_exact(&invalid, 10..20),
                    db.mask_exact(&invalid, 10..20),
                    db.replace_exact_range(&invalid, 10..20, &before),
                ] {
                    assert!(matches!(result, Err(TsinkError::InvalidLabel(_))));
                }
            }
            assert!(matches!(
                db.delete_exact(&key("", &[]), 0..1),
                Err(TsinkError::MetricRequired)
            ));
            for ts in [9, 20] {
                assert!(matches!(
                    db.replace_exact_range(
                        &series,
                        10..20,
                        &[DataPoint::new(11, 4), DataPoint::new(ts, 3)]
                    ),
                    Err(TsinkError::ReplacementOutsideSelection { row: 1 })
                ));
            }
            assert!(matches!(
                db.replace_exact_range(&series, 10..20, &[DataPoint::new(11, true)]),
                Err(TsinkError::ValueTypeMismatch { .. })
            ));
            assert_eq!(db.query("m").labels(series.labels()).collect()?, before);
            assert_eq!(
                db.replace_exact_range(&series, 10..20, &[])?.matched_series,
                1
            );
            assert_eq!(db.stats().series, 0);
            db.insert_labeled("m", series.labels(), 10, "backfill")?;
            db.insert_labeled("m", series.labels(), 19, "hidden")?;
            db.mask_exact(&series, 18..20)?;
            assert!(matches!(
                db.replace_exact_range(
                    &series,
                    10..20,
                    &[DataPoint::new(11, "changed"), DataPoint::new(18, "bad")]
                ),
                Err(TsinkError::RangeMasked { timestamp: 18 })
            ));
            Ok(())
        },
        |db| {
            assert_eq!(db.stats().series, 1);
            assert_eq!(
                db.query("m").labels(series.labels()).collect()?,
                [DataPoint::new(10, "backfill")]
            );
            Ok(())
        },
    )
}

#[test]
fn exact_replacement_charges_the_whole_key_for_each_borrowed_point() -> Result<()> {
    let db = Database::in_memory()?;
    let long = key(&"m".repeat(65_535), &[]);
    db.insert(&long.name, 1, 42)?;
    let replacement = vec![DataPoint::new(1, 9); 1_024];
    assert!(matches!(
        db.replace_exact_range(&long, 0..2, &replacement),
        Err(TsinkError::BatchTooLarge { .. })
    ));
    assert!(matches!(
        db.replace_exact_range(&long, 0..i64::MAX, &[DataPoint::new(i64::MAX, 10)]),
        Err(TsinkError::InvalidTimestamp(i64::MAX))
    ));
    assert_eq!(db.query(&long.name).collect()?, [DataPoint::new(1, 42)]);
    db.close()
}

#[test]
fn mask_inspection_uses_the_complete_key_even_after_the_last_point_disappears() -> Result<()> {
    let exact = key("m", &[("a", ""), ("b", "x")]);
    let reversed = key("m", &[("b", "x"), ("a", "")]);
    let absent = key("m", &[("b", "x")]);
    let other = key("other", &[("a", ""), ("b", "x")]);
    let unknown = key("m", &[("a", "")]);
    exercise(
        Config::new().with_chunk_points(2),
        |db| {
            assert!(db.masked_ranges(&exact)?.is_empty());
            for ts in [i64::MIN + 1, -10, 1, 3, 6, 9, 10, 24, i64::MAX - 1] {
                db.insert_labeled(&exact.name, exact.labels(), ts, ts)?;
            }
            db.insert_labeled(&absent.name, absent.labels(), 6, 6)?;
            db.insert_labeled(&other.name, other.labels(), 6, 6)?;
            db.flush()?;
            assert_eq!(db.mask_exact(&exact, 11..20)?.matched_series, 1);
            for range in [5..8, 2..6, 8..10, 0..2, 20..25, i64::MIN..-20, 30..i64::MAX] {
                assert_eq!(db.mask_exact(&reversed, range)?.tombstones_applied, 1);
            }
            for redundant in [3..7, 0..10] {
                assert_eq!(db.mask_exact(&exact, redundant)?.tombstones_applied, 0);
            }
            assert_eq!(
                db.query(&exact.name).labels(exact.labels()).collect()?,
                [DataPoint::new(-10, -10_i64), DataPoint::new(10, 10_i64)]
            );
            db.delete_exact(&exact, -10..-9)?;
            // A matcher-based mask contributes to the same effective intervals.
            db.mask(&SeriesSelection::new().with_metric("m").with_range(10..11))?;
            // Only permanent masks now qualify this key for an exact mask.
            assert_eq!(db.mask_exact(&exact, 26..28)?.tombstones_applied, 1);
            db.flush()
        },
        |db| {
            let expected = [i64::MIN..-20, 0..25, 26..28, 30..i64::MAX];
            assert_eq!(db.masked_ranges(&exact)?, expected);
            assert_eq!(db.masked_ranges(&reversed)?, expected);
            let covered = db.mask_exact(&reversed, 26..28)?;
            assert_eq!(covered.matched_series, 1);
            assert_eq!(covered.tombstones_applied, 0);
            for unmasked in [&absent, &other, &unknown] {
                assert!(db.masked_ranges(unmasked)?.is_empty());
            }
            assert!(db
                .query(&exact.name)
                .labels(exact.labels())
                .collect()?
                .is_empty());
            assert_eq!(
                db.query(&absent.name).labels(absent.labels()).collect()?,
                [DataPoint::new(6, 6)]
            );
            assert_eq!(db.stats().series, 3);
            for timestamp in [i64::MIN + 1, -21, 0, 10, 15, 20, 24, 27, 30, i64::MAX - 1] {
                assert!(matches!(
                    db.insert_labeled(&exact.name, exact.labels(), timestamp, 1_i64),
                    Err(TsinkError::RangeMasked { timestamp: rejected }) if rejected == timestamp
                ));
            }
            Ok(())
        },
    )
}

#[test]
fn exact_masks_cover_gaps_while_selection_masks_require_visible_points() -> Result<()> {
    let target = key("m", &[("host", "h")]);
    let sibling = key("m", &[("host", "h"), ("zone", "")]);
    let changed = tsink::DeleteSeriesResult {
        matched_series: 1,
        tombstones_applied: 1,
    };
    exercise(
        Config::new().with_memory_budget(16 << 20),
        |db| {
            db.insert_labeled("m", target.labels(), 5, 5)?;
            let gap = SeriesSelection::new().with_metric("m").with_range(10..20);
            assert_eq!(db.mask(&gap)?, Default::default());
            assert_eq!(db.delete_exact(&target, 10..20)?, Default::default());
            assert!(db.masked_ranges(&target)?.is_empty());
            assert_eq!(db.mask_exact(&target, 10..20)?, changed);
            assert_eq!(db.masked_ranges(&target)?, vec![10..20]);
            assert_eq!(
                db.mask_exact(&target, 10..20)?,
                tsink::DeleteSeriesResult {
                    matched_series: 1,
                    tombstones_applied: 0,
                }
            );
            let mixed = [
                Row::with_labels("m", sibling.labels().to_vec(), DataPoint::new(12, 12)),
                Row::with_labels("m", target.labels().to_vec(), DataPoint::new(15, 15)),
            ];
            for result in [db.insert_batch(&mixed), db.upsert_batch(&mixed)] {
                assert!(matches!(
                    result,
                    Err(TsinkError::RangeMasked { timestamp: 15 })
                ));
            }
            assert_eq!(db.stats().series, 1);
            db.insert_labeled("m", sibling.labels(), 15, 15)?;
            db.insert_labeled("m", target.labels(), 20, 20)?;
            assert_eq!(db.mask_exact(&target, 8..12)?, changed);
            assert_eq!(db.mask_exact(&target, 7..8)?, changed);
            Ok(())
        },
        |db| {
            assert_eq!(db.masked_ranges(&target)?, vec![7..20]);
            assert!(db.masked_ranges(&sibling)?.is_empty());
            for result in [
                db.insert_labeled("m", target.labels(), 15, 0),
                db.upsert_labeled("m", target.labels(), 15, 0),
                db.replace_exact_range(&target, 5..20, &[DataPoint::new(15, 0)])
                    .map(|_| ()),
            ] {
                assert!(matches!(
                    result,
                    Err(TsinkError::RangeMasked { timestamp: 15 })
                ));
            }
            assert_eq!(
                db.query("m").labels(target.labels()).collect()?,
                [DataPoint::new(5, 5), DataPoint::new(20, 20)]
            );
            assert_eq!(
                db.query("m").labels(sibling.labels()).collect()?,
                [DataPoint::new(15, 15)]
            );
            Ok(())
        },
    )
}

#[test]
fn unrestricted_masks_only_cover_the_current_visible_series() -> Result<()> {
    let db = Database::in_memory()?;
    let all = SeriesSelection::new();
    assert_eq!(db.mask(&all)?, Default::default());
    db.insert("a", 1, 1)?;
    db.insert("b", 2, 2)?;
    let result = db.mask(&all)?;
    assert_eq!((result.matched_series, result.tombstones_applied), (2, 2));
    assert_eq!(db.mask(&all)?, Default::default());
    for name in ["a", "b"] {
        assert_eq!(db.masked_ranges(&key(name, &[]))?, vec![i64::MIN..i64::MAX]);
    }
    db.insert_labeled("a", &[Label::new("extra", "")], 1, 3)?;
    db.close()
}

#[test]
fn inspecting_masks_does_not_register_data_or_charge_the_query_budget() -> Result<()> {
    let db = Config::new()
        .with_cardinality_limit(1)
        .with_memory_budget(1 << 20)
        .with_query_memory_budget(1)
        .in_memory()?;
    let a = key("a", &[]);
    db.insert("a", 1, 5)?;
    db.mask_exact(&a, i64::MIN..i64::MAX)?;
    let before = db.stats();
    for _ in 0..4 {
        assert_eq!(db.masked_ranges(&a)?, vec![i64::MIN..i64::MAX]);
        assert!(db.masked_ranges(&key("unseen", &[]))?.is_empty());
    }
    for bad in [
        key("", &[]),
        key("a", &[("", "x")]),
        key("a", &[("tag", "1"), ("tag", "2")]),
    ] {
        assert!(db.masked_ranges(&bad).is_err());
    }
    let after = db.stats();
    assert_eq!(after.series, before.series);
    assert_eq!(after.memory_bytes, before.memory_bytes);
    assert_eq!(after.index_bytes, before.index_bytes);
    assert_eq!(after.query_memory_bytes, 0);
    db.close()?;
    assert!(matches!(
        db.masked_ranges(&a),
        Err(TsinkError::StorageClosed)
    ));
    Ok(())
}
