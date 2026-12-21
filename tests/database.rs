use std::time::Duration;
use tempfile::tempdir;
use tsink::{
    Aggregation, Config, DataPoint, Database, Durability, Label, Result, Row, SeriesMatcher,
    SeriesSelection, TsinkError, Value,
};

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
fn invalid_options_do_not_initialize_the_directory() -> Result<()> {
    let root = tempdir()?;
    let path = root.path().join("db");
    for config in [
        Config::default().with_write_timeout(Duration::MAX),
        Config::default().with_retention(Duration::ZERO),
        Config::default().with_partition_duration(Duration::ZERO),
    ] {
        assert!(matches!(
            config.open(&path),
            Err(TsinkError::InvalidConfiguration(_))
        ));
        assert!(!path.exists());
    }
    Ok(())
}
