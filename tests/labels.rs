//! Exercise exact series, whole metrics and label selection through the public API.

use tempfile::tempdir;
use tsink::{DataPoint, Database, Label, MetricSeries, Result, Row, SeriesSelection, TsinkError};

#[test]
fn series_keys_agree_across_construction_discovery_and_reads() -> Result<()> {
    use std::collections::{BTreeSet, HashMap, HashSet};

    let raw = vec![Label::new("zone", "a"), Label::new("host", "b")];
    let expected = vec![Label::new("host", "b"), Label::new("zone", "a")];
    let reversed = MetricSeries::new("m", raw.clone());
    let canonical = MetricSeries::new("m", expected.clone());
    assert_eq!(reversed.labels(), expected);
    assert_eq!(reversed, canonical);
    assert_eq!(reversed.cmp(&canonical), std::cmp::Ordering::Equal);
    let pair = [reversed.clone(), canonical.clone()];
    assert_eq!(HashSet::from(pair.clone()).len(), 1);
    assert_eq!(BTreeSet::from(pair).len(), 1);

    let missing = MetricSeries::new("m", vec![Label::new("host", "b")]);
    let requested = [reversed, missing, canonical];
    let check = |db: &Database| -> Result<()> {
        let points = [DataPoint::new(5, 3)];
        let rows = db.read_many(&requested, 0..10)?;
        assert_eq!(rows.len(), 3);
        for (row, key) in rows.iter().zip(&requested) {
            assert_eq!(&row.series, key);
        }
        assert_eq!(rows[0].series.labels(), expected);
        assert_eq!(rows[0].points, points);
        assert!(rows[1].points.is_empty());
        assert_eq!(rows[2], rows[0]);
        assert_eq!(db.query("m").labels(&raw).collect()?, points);
        let map = HashMap::from([(rows[0].series.clone(), &rows[0].points)]);
        let filter = SeriesSelection::new().with_metric("m");
        let discovered = db.series(&filter)?;
        assert_eq!(discovered.len(), 1);
        assert_eq!(discovered[0].labels(), expected);
        assert_eq!(map[&discovered[0]], &points);
        for result in [
            db.read_metric("m", 0..10)?,
            db.read_selection(&filter, 0..10)?,
        ] {
            assert_eq!(result.len(), 1);
            assert_eq!(result[0].series.labels(), expected);
            assert_eq!(map[&result[0].series], &result[0].points);
        }
        Ok(())
    };
    let dir = tempdir()?;
    for db in [Database::in_memory()?, Database::open(dir.path())?] {
        db.insert_labeled("m", &raw, 5, 3)?;
        check(&db)?;
        db.close()?;
    }
    assert_eq!(raw[0].name, "zone");
    let db = Database::open(dir.path())?;
    check(&db)?;
    db.close()
}

#[cfg(feature = "serde")]
#[test]
fn deserialization_orders_labels_even_in_nested_keys() {
    use tsink::SeriesPoints;
    let raw = vec![Label::new("zone", "a"), Label::new("host", "b")];
    let expected = [Label::new("host", "b"), Label::new("zone", "a")];
    let json = serde_json::json!({"name": "m", "labels": raw});
    let key: MetricSeries = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(key.labels(), expected);
    let nested: SeriesPoints =
        serde_json::from_value(serde_json::json!({"series": json, "points": []})).unwrap();
    assert_eq!(nested.series, key);
    let bytes = bincode::serialize(&("m", &raw)).unwrap();
    assert_eq!(bincode::deserialize::<MetricSeries>(&bytes).unwrap(), key);
    let bytes = bincode::serialize(&(("m", raw), Vec::<DataPoint>::new())).unwrap();
    assert_eq!(
        bincode::deserialize::<SeriesPoints>(&bytes).unwrap(),
        nested
    );
    assert_eq!(
        bincode::serialize(&key).unwrap(),
        bincode::serialize(&("m", &expected[..])).unwrap()
    );
}

#[test]
fn read_metric_groups_points_by_complete_label_set() -> Result<()> {
    let dir = tempdir()?;
    let db = Database::open(dir.path())?;
    let east = [Label::new("host", "a"), Label::new("region", "east")];
    let west = [Label::new("host", "b"), Label::new("region", "west")];
    let host_only = [Label::new("host", "b")];
    for (timestamp, labels) in [(4, &west), (1, &east), (3, &east), (2, &west)] {
        db.insert_labeled("cpu", labels, timestamp, timestamp)?;
    }
    db.insert_labeled("cpu", &host_only, 5, 5_i64)?;
    db.close()?;

    let db = Database::open(dir.path())?;
    let groups = db.read_metric("cpu", 1..6)?;
    assert_eq!(groups.len(), 3);
    for (group, labels, timestamps) in [
        (&groups[0], &east[..], &[1_i64, 3][..]),
        (&groups[1], &host_only[..], &[5][..]),
        (&groups[2], &west[..], &[2, 4][..]),
    ] {
        assert_eq!(group.series.name, "cpu");
        assert_eq!(group.series.labels(), labels);
        let points: Vec<_> = timestamps.iter().map(|&t| DataPoint::new(t, t)).collect();
        assert_eq!(group.points, points);
    }
    db.close()
}

#[test]
fn read_metric_includes_the_unlabeled_series() -> Result<()> {
    let db = Database::in_memory()?;
    db.insert("requests", 1, 10_u64)?;
    db.insert("requests", 3, 12_u64)?;
    let unlabeled = db.read_metric("requests", 0..4)?;
    assert_eq!(unlabeled.len(), 1);
    assert!(unlabeled[0].series.labels().is_empty());
    assert_eq!(unlabeled[0].points, db.query("requests").collect()?);

    let route = [Label::new("path", "/status")];
    db.insert_labeled("requests", &route, 2, 7_u64)?;
    let all = db.read_metric("requests", 0..4)?;
    assert_eq!(all.len(), 2);
    assert_eq!(all[0], unlabeled[0]);
    assert_eq!(all[1].series.labels(), route);
    assert_eq!(all[1].points, [DataPoint::new(2, 7_u64)]);
    assert_eq!(db.query("requests").collect()?, unlabeled[0].points);
    db.close()
}

#[test]
fn empty_labels_match_only_the_unlabeled_series() -> Result<()> {
    let db = Database::in_memory()?;
    let labels = [Label::new("path", "/status")];
    db.insert_labeled("requests", &labels, 5, 1_u64)?;
    assert!(db.query("requests").collect()?.is_empty());
    assert!(db.query("requests").labels(&[]).latest()?.is_none());
    assert_eq!(
        db.query("requests").labels(&labels).latest()?,
        Some(DataPoint::new(5, 1_u64))
    );
    assert!(db.read_metric("missing", 0..10)?.is_empty());
    db.close()
}

#[test]
fn discovery_and_metric_reads_agree_on_a_time_range() -> Result<()> {
    let db = Database::in_memory()?;
    for (sensor, times) in [
        ("a", vec![10, 20, 30]),
        ("b", vec![15, 25]),
        ("c", vec![30]),
    ] {
        let labels = vec![Label::new("sensor", sensor)];
        let rows: Vec<_> = times
            .into_iter()
            .map(|t| Row::with_labels("voltage", labels.clone(), DataPoint::new(t, t)))
            .collect();
        db.insert_batch(&rows)?;
    }
    let range = 15..30;
    let series = db.series(
        &SeriesSelection::new()
            .with_metric("voltage")
            .with_range(range.clone()),
    )?;
    let groups = db.read_metric("voltage", range.clone())?;
    assert_eq!(db.read_many(&series, range)?, groups);
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].points, [DataPoint::new(20, 20_i64)]);
    assert_eq!(
        groups[1].points,
        [DataPoint::new(15, 15_i64), DataPoint::new(25, 25_i64)]
    );
    db.close()
}

#[test]
fn punctuation_and_empty_values_survive_reopen() -> Result<()> {
    let dir = tempdir()?;
    let db = Database::open(dir.path())?;
    let names = ["", "a b", "a/b", "a=b", "a,b", "a\"b", "café"];
    for (i, name) in names.iter().enumerate() {
        let labels = [Label::new("station", *name), Label::new("unit", "°C")];
        db.insert_labeled("temperature", &labels, i as i64, i as f64)?;
    }
    db.close()?;
    let db = Database::open(dir.path())?;
    for (i, name) in names.iter().enumerate() {
        let labels = [Label::new("unit", "°C"), Label::new("station", *name)];
        assert_eq!(
            db.query("temperature").labels(&labels).collect()?,
            [DataPoint::new(i as i64, i as f64)]
        );
    }
    db.close()
}

#[test]
fn invalid_labels_are_rejected_on_writes_and_reads() -> Result<()> {
    let db = Database::in_memory()?;
    for labels in [
        vec![Label::new("", "value")],
        vec![Label::new("key", "x".repeat(16 * 1024 + 1))],
        vec![Label::new("key", "x"), Label::new("key", "y")],
        vec![Label::new("key", "x"), Label::new("key", "x")],
    ] {
        let series = MetricSeries::new("temperature", labels);
        assert!(matches!(
            db.insert_labeled(&series.name, series.labels(), 1, 1.0),
            Err(TsinkError::InvalidLabel(_))
        ));
        assert!(matches!(
            db.query(&series.name).labels(series.labels()).collect(),
            Err(TsinkError::InvalidLabel(_))
        ));
        assert!(matches!(
            db.read_many(&[series], 0..10),
            Err(TsinkError::InvalidLabel(_))
        ));
    }
    assert_eq!(db.stats().series, 0);
    db.close()
}

#[test]
fn full_match_preserves_a_trailing_verbose_mode_comment() -> Result<()> {
    use tsink::SeriesMatcher;

    let db = Database::in_memory()?;
    for room in ["west", "northwest", "westward", "west\n", "west#1"] {
        db.insert_labeled("temperature", &[Label::new("room", room)], 1, 1)?;
    }
    let select = |matcher| db.series(&SeriesSelection::new().with_matcher(matcher));
    let expected = select(SeriesMatcher::equal("room", "west"))?;
    assert_eq!(expected.len(), 1);
    for pattern in [
        "(?x) west # comment",
        "(?x) west # comment\n",
        "(?x) we # first\n st # last",
        "west",
    ] {
        assert_eq!(
            select(SeriesMatcher::regex_match("room", pattern))?,
            expected
        );
        assert_eq!(
            select(SeriesMatcher::regex_no_match("room", pattern))?.len(),
            4
        );
    }
    let literal = select(SeriesMatcher::equal("room", "west#1"))?;
    for pattern in ["west#1", r"(?x) west \#1 # comment", "(?x:west)#1"] {
        assert_eq!(
            select(SeriesMatcher::regex_match("room", pattern))?,
            literal
        );
    }
    db.close()
}

#[test]
fn invalid_matcher_lengths_cannot_mask_existing_or_future_points() -> Result<()> {
    use tsink::SeriesMatcher;
    let dir = tempdir()?;
    let db = Database::open(dir.path())?;
    for metric in ["pump", "valve"] {
        db.insert(metric, 1, 1_i64)?;
    }
    let name = format!("{}x", "é".repeat(128));
    let value = format!("{}x", "é".repeat(8192));
    for matcher in [
        SeriesMatcher::equal(&name, ""),
        SeriesMatcher::not_equal(&name, "a"),
        SeriesMatcher::regex_match(&name, ".*"),
        SeriesMatcher::regex_no_match(&name, "a"),
        SeriesMatcher::equal("room", &value),
        SeriesMatcher::not_equal("room", &value),
    ] {
        let selection = SeriesSelection::new().with_matcher(matcher);
        assert!(matches!(
            db.series(&selection),
            Err(TsinkError::InvalidLabel(_))
        ));
        assert!(matches!(
            db.delete(&selection),
            Err(TsinkError::InvalidLabel(_))
        ));
    }
    db.close()?;
    let db = Database::open(dir.path())?;
    for metric in ["pump", "valve"] {
        db.insert(metric, 2, 2_i64)?;
        assert_eq!(db.query(metric).collect()?.len(), 2);
    }
    db.close()
}

#[test]
fn matcher_limits_allow_boundary_literals_and_long_regex_patterns() -> Result<()> {
    use tsink::SeriesMatcher;
    let db = Database::in_memory()?;
    let name = "é".repeat(128);
    let value = "é".repeat(8192);
    db.insert_labeled("temp", &[Label::new(&name, &value)], 1, 1_i64)?;
    for matcher in [
        SeriesMatcher::equal(&name, &value),
        SeriesMatcher::not_equal("missing", "a"),
        SeriesMatcher::regex_match(&name, format!("(?x) .+ # {}", "a".repeat(16385))),
    ] {
        assert_eq!(
            db.series(&SeriesSelection::new().with_matcher(matcher))?
                .len(),
            1
        );
    }
    db.close()
}
