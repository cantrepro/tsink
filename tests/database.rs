use std::time::Duration;
use tempfile::tempdir;
use tsink::{
    Aggregation, Config, DataPoint, Database, Durability, Label, Result, Row, SeriesMatcher,
    SeriesSelection, TsinkError, Value,
};

#[test]
fn open_and_recover_on_a_one_mib_stack() -> Result<()> {
    // Also exercise the main-thread stack budget of Windows doctests on Unix.
    std::thread::Builder::new()
        .stack_size(1024 * 1024)
        .spawn(|| -> Result<()> {
            let root = tempdir()?;
            let db = Database::open(root.path())?;
            db.insert("sample", 1, 99_u64)?;
            db.upsert("sample", 1, 42_u64)?;
            db.close()?;
            let db = Database::open(root.path())?;
            assert_eq!(
                db.query("sample").latest()?,
                Some(DataPoint::new(1, 42_u64))
            );
            db.close()
        })?
        .join()
        .unwrap()
}

#[test]
fn shared_handles_distinguish_exact_series_and_selection() -> Result<()> {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Database>();
    let db = Database::in_memory()?;
    let writer = db.clone();
    let room = Label::new("room", "lab");
    let id = Label::new("id", "7");
    writer.insert_labeled("temperature", &[room.clone(), id.clone()], 7, 3_i64)?;
    writer.insert_batch(&[
        Row::with_labels(
            "temperature",
            vec![id.clone(), room.clone()],
            DataPoint::new(-5, 2_i64),
        ),
        Row::new("temperature", DataPoint::new(-4, 99_i64)),
    ])?;
    assert_eq!(db.stats().series, 2);
    let q = db.query("temperature").labels(&[id, room]).range(-5..8);
    assert_eq!(
        q.clone().aggregate(Aggregation::Sum)?.unwrap().value,
        Value::I64(5)
    );
    assert_eq!(q.clone().latest()?, Some(DataPoint::new(7, 3_i64)));
    assert_eq!(
        q.clone().range(-5..7).collect()?,
        vec![DataPoint::new(-5, 2_i64)]
    );
    assert_eq!(q.clone().limit(usize::MAX).collect()?.len(), 2);
    assert!(q.clone().limit(0).collect()?.is_empty());
    assert!(q.clone().offset(usize::MAX).collect()?.is_empty());
    assert_eq!(
        q.downsample(5, Aggregation::Last)?,
        vec![DataPoint::new(-5, 2_i64), DataPoint::new(5, 3_i64)]
    );
    assert_eq!(
        db.query("temperature").latest()?,
        Some(DataPoint::new(-4, 99_i64))
    );
    assert!(db.query("missing").latest()?.is_none());
    let selection = SeriesSelection::new().with_matcher(SeriesMatcher::equal("room", "lab"));
    let matching = db.series(&selection)?;
    assert_eq!(matching.len(), 1);
    assert_eq!(db.read_many(&matching, -5..8)?[0].points.len(), 2);
    writer.close()?;
    assert!(matches!(
        db.insert("after", 2, 1),
        Err(TsinkError::StorageClosed)
    ));
    Ok(())
}

#[test]
fn first_batch_with_permuted_labels_reserves_one_identity() -> Result<()> {
    for config in [Config::new(), Config::new().with_memory_budget(4 << 20)] {
        let root = tempdir()?;
        let config = config.with_cardinality_limit(1);
        let db = config.clone().open(root.path())?;
        let labels = [Label::new("host", "edge"), Label::new("rack", "1")];
        let mut reversed = labels.clone();
        reversed.reverse();
        let points = [DataPoint::new(1, 22_i64), DataPoint::new(2, 24_i64)];
        db.insert_batch(&[
            Row::with_labels("temp", reversed.to_vec(), points[1].clone()),
            Row::with_labels("temp", labels.to_vec(), points[0].clone()),
        ])?;
        assert_eq!(db.stats().series, 1);
        assert_eq!(db.query("temp").labels(&labels).collect()?, points);
        assert!(matches!(
            db.insert("temp", 3, 26_i64),
            Err(TsinkError::CardinalityLimitExceeded { .. })
        ));
        db.close()?;
        let db = config.open(root.path())?;
        assert_eq!(db.stats().series, 1);
        assert_eq!(db.query("temp").labels(&reversed).collect()?, points);
        db.close()?;
    }
    Ok(())
}

#[test]
fn validation_failure_rejects_the_whole_batch() -> Result<()> {
    let db = Database::in_memory()?;
    let invalid = Row::with_labels(
        "bad",
        vec![Label::new("id", "a"), Label::new("id", "b")],
        DataPoint::new(1, 1),
    );
    let result = db.insert_batch(&[Row::new("first", DataPoint::new(1, 0)), invalid]);
    assert!(matches!(result, Err(TsinkError::InvalidLabel(_))));
    assert!(db.series(&SeriesSelection::new())?.is_empty());
    assert!(db.query("first").collect()?.is_empty());
    Ok(())
}

#[test]
fn explicit_sync_flush_and_restore_in_all_durability_modes() -> Result<()> {
    for durability in [
        Durability::Sync,
        Durability::Periodic(Duration::from_secs(3600)),
        Durability::NoWal,
    ] {
        let root = tempdir()?;
        let path = root.path().join("db");
        let snapshot = root.path().join("snapshot");
        let restored = root.path().join("restored");
        let db = Config::default().with_durability(durability).open(&path)?;
        db.insert("count", -1, u64::MAX)?;
        db.sync()?;
        db.flush()?;
        assert!(db.stats().segments > 0);
        db.snapshot(&snapshot)?;
        db.insert("count", 1, 0_u64)?;
        db.close()?;
        Database::restore(&snapshot, &restored)?;
        let copy = Database::open(&restored)?;
        assert_eq!(
            copy.query("count").collect()?,
            vec![DataPoint::new(-1, u64::MAX)]
        );
        copy.close()?;
        let reopened = Database::open(&path)?;
        assert_eq!(reopened.query("count").collect()?.len(), 2);
        reopened.close()?;
    }
    Ok(())
}

#[test]
fn wal_limit_allows_an_exact_fit_and_a_smaller_retry_after_rejection() -> Result<()> {
    let root = tempdir()?;
    let path = root.path().join("db");
    let batch = [
        Row::new("events", DataPoint::new(1, 11_u64)),
        Row::new("payload", DataPoint::new(1, vec![9_u8; 4096])),
    ];
    let open = |limit| {
        Config::new()
            .with_wal_size_limit(limit)
            .with_write_timeout(Duration::from_millis(100))
            .open(&path)
    };
    let db = open(1)?;
    let required = match db.insert_batch(&batch).unwrap_err() {
        TsinkError::WalSizeLimitExceeded { limit: 1, required } => required,
        other => panic!("unexpected error {other:?}"),
    };
    assert!(required > 4096);
    assert_eq!(db.stats().wal_bytes, 0);
    assert!(db.series(&SeriesSelection::new())?.is_empty());
    db.close()?;

    let db = open(usize::try_from(required).unwrap() - 1)?;
    assert!(matches!(
        db.insert_batch(&batch),
        Err(TsinkError::WalSizeLimitExceeded { required: n, .. }) if n == required
    ));
    db.insert_batch(&batch[..1])?;
    assert!(db.query("payload").collect()?.is_empty());
    db.close()?;

    let db = open(usize::try_from(required).unwrap())?;
    db.insert_batch(&batch)?;
    db.close()?;
    let db = Database::open(&path)?;
    for row in batch {
        assert_eq!(
            db.query(row.metric()).collect()?,
            [row.data_point().clone()]
        );
    }
    db.close()
}

#[test]
fn invalid_options_do_not_initialize_the_directory() -> Result<()> {
    let root = tempdir()?;
    let path = root.path().join("db");
    for config in [
        Config::default().with_write_timeout(Duration::MAX),
        Config::default().with_retention(Duration::ZERO),
        Config::default().with_partition_duration(Duration::ZERO),
        Config::default().with_partition_duration(Duration::MAX),
        Config::default().with_durability(Durability::Periodic(Duration::ZERO)),
        Config::default().with_chunk_points(0),
        Config::default().with_chunk_points(65536),
        Config::default().with_max_active_partition_heads_per_series(0),
    ] {
        assert!(matches!(
            config.open(&path),
            Err(TsinkError::InvalidConfiguration(_))
        ));
        assert!(!path.exists());
    }
    Ok(())
}

#[test]
fn streaming_series_preserves_input_order_and_can_reuse_the_output_buffer() -> Result<()> {
    let db = Database::in_memory()?;
    for id in ["one", "two", "three"] {
        for t in [3, 1, 2] {
            db.insert_labeled("level", &[Label::new("id", id)], t, t)?;
        }
    }
    let series = db.series(&SeriesSelection::new().with_metric("level"))?;
    let expected = db
        .read_many(&series, 1..4)?
        .into_iter()
        .flat_map(|s| {
            s.points
                .into_iter()
                .map(move |p| (s.series.labels().to_vec(), p))
        })
        .collect::<Vec<_>>();
    assert_eq!(expected.len(), 9);
    assert_eq!(db.read_metric("level", 1..4)?.len(), 3);
    let mut rows = Vec::new();
    for item in &series {
        for point in db
            .query(&item.name)
            .labels(item.labels())
            .range(1..4)
            .iter()?
        {
            rows.push((item.labels().to_vec(), point?));
        }
    }
    assert_eq!(rows, expected);
    let mut points = vec![DataPoint::new(-1, 3)];
    db.query("level")
        .labels(series[0].labels())
        .collect_into(&mut points)?;
    assert_eq!(points.len(), 3);
    db.query("missing").collect_into(&mut points)?;
    assert!(points.is_empty());
    Ok(())
}

#[test]
fn byte_values_stay_lossless_and_can_be_reduced_by_the_application() -> Result<()> {
    let root = tempdir()?;
    let db = Database::open(root.path())?;
    for (ts, value) in [(1, 10_u32), (2, 20_u32), (5, 7_u32)] {
        db.insert("bytes", ts, value.to_le_bytes().to_vec())?;
    }
    db.close()?;
    let db = Database::open(root.path())?;
    let buckets =
        db.query("bytes")
            .range(0..6)
            .collect()?
            .into_iter()
            .fold([0_u32; 2], |mut sums, point| {
                let bytes = point.value.as_bytes().unwrap().try_into().unwrap();
                sums[(point.timestamp / 3) as usize] += u32::from_le_bytes(bytes);
                sums
            });
    assert_eq!(buckets, [30, 7]);
    assert!(db.query("bytes").aggregate(Aggregation::Sum).is_err());
    db.close()
}

#[test]
fn reserved_timestamps_reject_the_whole_batch_in_all_modes() -> Result<()> {
    for durability in [Durability::NoWal, Durability::Sync] {
        let root = tempdir()?;
        let db = Config::new()
            .with_durability(durability)
            .open(root.path())?;
        for bound in [i64::MIN, i64::MAX] {
            let result = db.insert_batch(&[
                Row::new("valid", DataPoint::new(0, 1_i64)),
                Row::new("invalid", DataPoint::new(bound, 2_i64)),
            ]);
            assert!(
                matches!(result,Err(TsinkError::InvalidTimestamp(timestamp)) if timestamp==bound)
            );
            assert!(db.series(&SeriesSelection::new())?.is_empty());
        }
        db.insert("extreme", i64::MIN + 1, 1_i64)?;
        db.insert("extreme", i64::MAX - 1, 2_i64)?;
        db.close()?;
        let db = Database::open(root.path())?;
        assert_eq!(
            db.query("extreme").collect()?,
            [
                DataPoint::new(i64::MIN + 1, 1_i64),
                DataPoint::new(i64::MAX - 1, 2_i64)
            ]
        );
        assert!(db.query("valid").collect()?.is_empty());
        db.close()?;
    }
    Ok(())
}

#[test]
fn excessive_label_count_rejected_without_registering_series() -> Result<()> {
    let db = Database::in_memory()?;
    let labels = vec![Label::new("id", "x"); 65_536];
    let result = db.insert_labeled("invalid", &labels, -1, true);
    assert!(
        matches!(result,Err(TsinkError::InvalidLabel(message)) if message.contains("too many"))
    );
    assert_eq!(db.stats().series, 0);
    Ok(())
}

#[test]
fn no_wal_close_drains_later_partitions_after_a_full_head() -> Result<()> {
    let root = tempdir()?;
    let config = Config::new()
        .with_chunk_points(2)
        .with_partition_duration(Duration::from_nanos(10))
        .with_durability(Durability::NoWal);
    let db = config.clone().open(root.path())?;
    let points = [1, 2, 12, 21, 22, 33].map(|ts| DataPoint::new(ts, ts));
    db.insert_batch(&points.clone().map(|p| Row::new("events", p)))?;
    db.close()?;
    let recovered = config.open(root.path())?;
    assert_eq!(recovered.query("events").collect()?, points);
    recovered.close()
}

#[test]
fn signed_values_and_timestamps_cover_the_complete_supported_range() -> Result<()> {
    let points = [
        DataPoint::new(i64::MIN + 1, i64::MAX),
        DataPoint::new(i64::MAX - 2, i64::MIN),
        DataPoint::new(i64::MAX - 1, i64::MAX),
    ];
    for durability in [Durability::Sync, Durability::NoWal] {
        let root = tempdir()?;
        let db = Config::new()
            .with_durability(durability)
            .open(root.path())?;
        db.insert_batch(&[2, 0, 1].map(|idx| Row::new("extreme", points[idx].clone())))?;
        assert_eq!(db.query("extreme").collect()?, points);
        db.flush()?;
        assert_eq!(
            db.query("extreme").range(0..i64::MAX).collect()?,
            points[1..]
        );
        db.close()?;
        let db = Database::open(root.path())?;
        assert_eq!(db.query("extreme").collect()?, points);
        db.close()?;
    }
    Ok(())
}

#[test]
fn one_series_can_cross_the_wal_group_boundary_in_a_single_write() -> Result<()> {
    let root = tempdir()?;
    let db = Database::open(root.path())?;
    let rows = (0..=u16::MAX)
        .map(|i| Row::new("many", DataPoint::new(i64::from(i), u64::from(i))))
        .collect::<Vec<_>>();
    db.insert_batch(&rows)?;
    let check = |db: &Database| -> Result<()> {
        let points = db.query("many").collect()?;
        assert_eq!(points.len(), rows.len());
        for (point, row) in points.iter().zip(&rows) {
            assert_eq!(point, row.data_point());
        }
        Ok(())
    };
    check(&db)?;
    db.close()?;
    let db = Database::open(root.path())?;
    check(&db)?;
    db.close()
}

#[test]
fn indexed_matchers_agree_with_full_value_matching() -> Result<()> {
    fn check(db: &Database) -> Result<()> {
        let mut all = db.series(&SeriesSelection::new())?;
        all.sort();
        for name in ["zone", "__name__", "absent"] {
            for pattern in ["", "a", "a|", ".*", ".+", "(?s:.+)", "a.*", "(a|b)?"] {
                let regex = regex::Regex::new(&format!("^(?:{pattern})$")).unwrap();
                let matchers = [
                    SeriesMatcher::equal(name, pattern),
                    SeriesMatcher::not_equal(name, pattern),
                    SeriesMatcher::regex_match(name, pattern),
                    SeriesMatcher::regex_no_match(name, pattern),
                ];
                for (op, matcher) in matchers.into_iter().enumerate() {
                    for restrict in [false, true] {
                        let mut selection = SeriesSelection::new().with_matcher(matcher.clone());
                        if restrict {
                            selection = selection.with_metric("metric");
                        }
                        let expected: Vec<_> = all
                            .iter()
                            .filter(|series| {
                                if restrict && series.name != "metric" {
                                    return false;
                                }
                                let value = series
                                    .labels()
                                    .iter()
                                    .find(|l| l.name == name)
                                    .map_or("", |l| l.value.as_str());
                                let matches = if op < 2 {
                                    value == pattern
                                } else {
                                    regex.is_match(value)
                                };
                                matches == (op % 2 == 0)
                            })
                            .cloned()
                            .collect();
                        let mut got = db.series(&selection)?;
                        got.sort();
                        assert_eq!(got, expected, "{selection:?}");
                    }
                }
            }
        }
        Ok(())
    }
    let dir = tempdir()?;
    let db = Database::open(dir.path())?;
    for metric in ["metric", "a\nb", "a"] {
        db.insert(metric, 1, 1)?;
        for zone in ["", "a", "a\nb", "b"] {
            for name in ["zone", "__name__"] {
                db.insert_labeled(metric, &[Label::new(name, zone)], 1, 1)?;
            }
        }
    }
    assert_eq!(db.series(&SeriesSelection::new())?.len(), 27);
    check(&db)?;
    db.flush()?;
    check(&db)?;
    db.insert_labeled(
        "metric",
        &[Label::new("extra", "yes"), Label::new("zone", "")],
        1,
        1,
    )?;
    check(&db)?;
    db.close()?;
    check(&Database::open(dir.path())?)
}

#[test]
fn regex_alternatives_cannot_escape_the_full_value_anchors() -> Result<()> {
    let db = Database::in_memory()?;
    db.insert_labeled("word", &[Label::new("__name__", "alphabet")], 0, 1)?;
    let select = |pattern| {
        db.series(
            &SeriesSelection::new().with_matcher(SeriesMatcher::regex_match("__name__", pattern)),
        )
    };
    assert!(select("a)|(?:t").is_err());
    assert!(select("a|t")?.is_empty());
    assert!(select(r"alpha\bbet")?.is_empty());
    assert_eq!(select("alphabe[tv]")?.len(), 1);
    assert!(select("(a{8}){8}")?.is_empty());
    Ok(())
}

#[test]
fn a_literal_name_label_and_the_metric_have_distinct_deletion_targets() -> Result<()> {
    let dir = tempdir()?;
    let db = Database::open(dir.path())?;
    let labels = [Label::new("__name__", "other")];
    db.insert_labeled("sensor", &labels, 1, 10)?;
    db.insert("other", 2, 20)?;
    db.flush()?;
    let literal = SeriesSelection::new().with_matcher(SeriesMatcher::equal("__name__", "other"));
    let metric = SeriesSelection::new().with_metric("other");
    let matching = db.series(&literal)?;
    assert_eq!(matching.len(), 1);
    assert_eq!(matching[0].name, "sensor");
    assert_eq!(db.series(&metric)?.len(), 1);
    assert!(db.series(&literal.clone().with_metric("other"))?.is_empty());
    assert_eq!(db.delete(&literal)?.matched_series, 1);
    db.close()?;

    let db = Database::open(dir.path())?;
    assert!(db.query("sensor").labels(&labels).collect()?.is_empty());
    assert_eq!(db.query("other").latest()?, Some(DataPoint::new(2, 20)));
    assert_eq!(db.series(&SeriesSelection::new())?, db.series(&metric)?);
    db.close()
}

#[cfg(feature = "serde")]
#[test]
fn serde_supports_samples_and_series_selection() {
    fn assert_serde<T: serde::Serialize + serde::de::DeserializeOwned>() {}
    assert_serde::<Value>();
    assert_serde::<DataPoint>();
    assert_serde::<Label>();
    assert_serde::<tsink::TimestampPrecision>();
    assert_serde::<tsink::MetricSeries>();
    assert_serde::<tsink::SeriesPoints>();
    assert_serde::<SeriesMatcher>();
    assert_serde::<SeriesSelection>();
    assert_serde::<tsink::DeleteSeriesResult>();
}

#[test]
fn flush_frees_strict_partition_heads_and_preserves_existing_readers() -> Result<()> {
    for disk in [false, true] {
        // Include an exact chunk boundary, which leaves an empty open head.
        for chunk_points in [1, 128] {
            let root = tempdir()?;
            let config = Config::new()
                .with_partition_duration(Duration::from_nanos(100))
                .with_max_active_partition_heads_per_series(1)
                .with_reject_late_writes(true)
                .with_chunk_points(chunk_points);
            let db = if disk {
                config.open(root.path())?
            } else {
                config.in_memory()?
            };
            db.insert("sensor", 101, 1)?;
            assert!(matches!(
                db.insert("sensor", 99, 2),
                Err(TsinkError::LateWritePartitionFanoutExceeded { .. })
            ));
            let before = db.query("sensor").iter()?;
            db.flush()?;
            db.flush()?;
            db.insert("sensor", 99, 2)?;
            assert_eq!(
                before.collect::<Result<Vec<_>>>()?,
                [DataPoint::new(101, 1)]
            );
            assert_eq!(
                db.query("sensor").collect()?,
                [DataPoint::new(99, 2), DataPoint::new(101, 1)]
            );
            db.close()?;
        }
    }
    Ok(())
}

#[test]
fn reverse_chronological_backfills_respect_the_head_limit() -> tsink::Result<()> {
    let rows = (0..32_i64)
        .rev()
        .map(|hour| Row::new("temperature", DataPoint::new(hour * 3600, hour)))
        .collect::<Vec<_>>();
    let config = Config::new()
        .with_timestamp_precision(tsink::TimestampPrecision::Seconds)
        .with_max_active_partition_heads_per_series(2);
    let strict = config.clone().with_reject_late_writes(true).in_memory()?;
    assert!(matches!(
        strict.insert_batch(&rows),
        Err(TsinkError::LateWritePartitionFanoutExceeded { .. })
    ));
    assert!(strict.query("temperature").collect()?.is_empty());
    strict.close()?;
    let root = tempfile::tempdir()?;
    let db = config.clone().open(root.path())?;
    db.insert_batch(&rows)?;
    db.insert("temperature", -3600, -1_i64)?;
    let expected = (-1..32_i64)
        .map(|n| DataPoint::new(n * 3600, n))
        .collect::<Vec<_>>();
    assert_eq!(db.query("temperature").collect()?, expected);
    db.close()?;
    let db = config.open(root.path())?;
    assert_eq!(db.query("temperature").collect()?, expected);
    db.close()
}
