//! Read a frozen snapshot made with the 1.0.0 writer. Generating this
//! directory during the test would let reader and writer regress together.
use std::path::Path;

use tsink::{
    Config, DataPoint, Database, Label, Result, SeriesMatcher, SeriesSelection, TimestampPrecision,
    Value,
};

#[cfg(feature = "serde")]
#[test]
fn saved_selections_cannot_silently_widen_a_delete() {
    // Both fixtures were written by 0.10.2 for the same range. Without a
    // version check these decode as all time (JSON) or 10..5121 (bincode).
    let old_json = r#"{"metric":"pump","matchers":[],"start":10,"end":20}"#;
    let old_binary = [
        1, 4, 0, 0, 0, 0, 0, 0, 0, 112, 117, 109, 112, 0, 0, 0, 0, 0, 0, 0, 0, 1, 10, 0, 0, 0, 0,
        0, 0, 0, 1, 20, 0, 0, 0, 0, 0, 0, 0,
    ];
    assert!(serde_json::from_str::<SeriesSelection>(old_json).is_err());
    assert!(bincode::deserialize::<SeriesSelection>(&old_binary).is_err());
    let unversioned = r#"{"metric":"pump","matchers":[],"range":{"start":10,"end":20}}"#;
    assert!(serde_json::from_str::<SeriesSelection>(unversioned).is_err());
    let mixed = r#"{"format":2,"metric":"pump","matchers":[],"start":10,"end":20}"#;
    assert!(serde_json::from_str::<SeriesSelection>(mixed).is_err());

    for selection in [
        SeriesSelection::new(),
        SeriesSelection::new().with_metric("pump"),
        SeriesSelection::new().with_range(10..20),
        SeriesSelection::new()
            .with_metric("pump")
            .with_range(10..20),
        SeriesSelection::new().with_matcher(SeriesMatcher::equal("zone", "east")),
    ] {
        let mut json = serde_json::to_value(&selection).unwrap();
        let mut bytes = bincode::serialize(&selection).unwrap();
        assert_eq!(
            serde_json::from_value::<SeriesSelection>(json.clone()).unwrap(),
            selection
        );
        assert_eq!(
            bincode::deserialize::<SeriesSelection>(&bytes).unwrap(),
            selection
        );
        // Explicit nulls allow an open selection. A lost field must never
        // turn a bounded deletion into an unrestricted one.
        for field in ["metric", "range", "matchers", "format"] {
            let mut incomplete = json.clone();
            incomplete.as_object_mut().unwrap().remove(field).unwrap();
            assert!(
                serde_json::from_value::<SeriesSelection>(incomplete).is_err(),
                "accepted a selection missing {field}"
            );
        }
        json["format"] = 255.into();
        assert!(serde_json::from_value::<SeriesSelection>(json).is_err());
        bytes[0] = 255;
        assert!(bincode::deserialize::<SeriesSelection>(&bytes).is_err());
    }
}

fn check_snapshot(db: &Database) -> Result<()> {
    let tagged = SeriesSelection::new().with_matcher(SeriesMatcher::equal("__name__", "sensor"));
    let keys = db.series(&tagged)?;
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0].name, "temperature");
    let labels = [Label::new("__name__", "sensor"), Label::new("host", "a")];
    assert_eq!(keys[0].labels, labels);
    let floats = db.query("temperature").labels(&labels).collect()?;
    let actual: Vec<_> = floats
        .into_iter()
        .map(|point| {
            let Value::F64(v) = point.value else {
                panic!("expected a floating-point sample")
            };
            (point.timestamp, v.to_bits())
        })
        .collect();
    assert_eq!(
        actual,
        [
            (-2, (-0.0_f64).to_bits()),
            (1, 23.5_f64.to_bits()),
            (2, 0x7ff8_0000_0000_0042),
            (3, 24.0_f64.to_bits()),
        ]
    );
    assert_eq!(
        db.query("offset").collect()?,
        [DataPoint::new(1, i64::MIN), DataPoint::new(3, i64::MAX),]
    );
    let offset = tsink::MetricSeries {
        name: "offset".into(),
        labels: vec![],
    };
    assert_eq!(db.masked_ranges(&offset)?, vec![2..3]);
    assert_eq!(
        db.query("packets").collect()?,
        [DataPoint::new(1, u64::MAX - 1), DataPoint::new(2, u64::MAX),]
    );
    assert_eq!(
        db.query("online").collect()?,
        [DataPoint::new(1, true), DataPoint::new(2, false),]
    );
    assert_eq!(
        db.query("event").collect()?,
        [
            DataPoint::new(1, "ready ✓"),
            DataPoint::new(2, vec![0_u8, 255, 3]),
            DataPoint::new(3, "saved"),
        ]
    );
    assert_eq!(db.query("fresh").collect()?, [DataPoint::new(3, -7_i64)]);
    Ok(())
}

#[test]
fn restore_v1_segments_tombstones_and_unflushed_log() -> Result<()> {
    let snapshot = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/v1");
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("restored");
    Database::restore(snapshot, &path)?;
    let config = Config::new().with_timestamp_precision(TimestampPrecision::Milliseconds);
    let db = config.clone().open(&path)?;
    assert_eq!(db.series(&SeriesSelection::new())?.len(), 6);
    check_snapshot(&db)?;
    // The old deletion must also mask a new write at this timestamp.
    assert!(matches!(
        db.insert("offset", 2, 99_i64),
        Err(tsink::TsinkError::RangeMasked { timestamp: 2 })
    ));
    db.insert("new", 4, true)?;
    db.close()?;

    let db = config.open(&path)?;
    check_snapshot(&db)?;
    assert_eq!(db.query("new").latest()?, Some(DataPoint::new(4, true)));
    db.close()
}
