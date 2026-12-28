//! Qualification and output have independent half-open ranges.
use tsink::{
    Config, DataPoint, Database, Label, MetricSeries, Result, SeriesMatcher, SeriesPoints,
    SeriesSelection, TsinkError,
};

fn host(name: &str) -> MetricSeries {
    MetricSeries {
        name: "load".into(),
        labels: vec![Label::new("host", name)],
    }
}

fn compare(db: &Database) -> Result<()> {
    let select = SeriesSelection::new()
        .with_metric("load")
        .with_range(100..200);
    assert_eq!(
        db.read_selection(&select, 0..100)?,
        [
            SeriesPoints {
                series: host("A"),
                points: vec![DataPoint::new(50, 50)]
            },
            SeriesPoints {
                series: host("B"),
                points: vec![]
            },
        ]
    );
    // On this quiescent database the two-call path is a useful order and value oracle.
    for selection in [
        SeriesSelection::new(),
        SeriesSelection::new().with_metric("load"),
        SeriesSelection::new().with_range(100..200),
        select.clone(),
        select
            .clone()
            .with_matcher(SeriesMatcher::not_equal("host", "A")),
        select
            .clone()
            .with_matcher(SeriesMatcher::regex_match("host", "[AB]")),
        select
            .clone()
            .with_matcher(SeriesMatcher::equal("absent", "")),
        select.clone().with_range(51..149),
        select.clone().with_range(300..400),
        select.clone().with_metric("absent"),
    ] {
        let keys = db.series(&selection)?;
        for range in [
            0..100,
            100..200,
            100..101,
            149..251,
            0..300,
            200..201,
            300..400,
        ] {
            assert_eq!(
                db.read_selection(&selection, range.clone())?,
                db.read_many(&keys, range.clone())?,
                "{selection:?} {range:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn selection_qualifies_separately_from_returned_points() -> Result<()> {
    for disk in [false, true] {
        let dir = tempfile::tempdir()?;
        let cfg = Config::new().with_chunk_points(8);
        let db = if disk {
            cfg.clone().open(dir.path())?
        } else {
            cfg.clone().in_memory()?
        };
        // Reverse insertion order to distinguish filtered from unfiltered discovery.
        for (name, times) in [("C", &[50, 200][..]), ("B", &[150]), ("A", &[50, 150, 250])] {
            for &ts in times {
                db.insert_labeled("load", &host(name).labels, ts, ts)?;
            }
        }
        compare(&db)?;
        db.flush()?;
        // Coarse bounds on C overlap the qualification range but it has a gap.
        compare(&db)?;
        db.insert("other", 150, "ok")?;
        db.insert_labeled("load", &host("A").labels, 160, 12)?;
        db.mask_exact(&host("A"), 155..165)?;
        db.insert_labeled("load", &host("C").labels, 180, 18)?;
        db.mask_exact(&host("C"), 175..185)?;
        compare(&db)?;
        db.close()?;
        if disk {
            let db = cfg.open(dir.path())?;
            compare(&db)?;
            db.close()?;
        }
    }
    Ok(())
}

#[test]
fn selection_rejects_invalid_input_without_matches_and_releases_charges() -> Result<()> {
    let db = Config::new().with_query_memory_budget(4_096).in_memory()?;
    let all = SeriesSelection::new();
    for end in [1, 0] {
        assert!(matches!(
            db.read_selection(&all, 1..end),
            Err(TsinkError::InvalidTimeRange { .. })
        ));
        assert!(matches!(
            db.read_selection(&all.clone().with_range(1..end), 0..2),
            Err(TsinkError::InvalidTimeRange { .. })
        ));
    }
    assert!(matches!(
        db.read_selection(
            &all.clone()
                .with_matcher(SeriesMatcher::regex_match("host", "(")),
            0..2
        ),
        Err(TsinkError::InvalidConfiguration(_))
    ));
    assert!(db.read_selection(&all, 0..2)?.is_empty());
    db.insert("load", 1, vec![0; 10_000])?;
    assert!(matches!(
        db.read_selection(&all, 0..2),
        Err(TsinkError::QueryMemoryBudgetExceeded { .. })
    ));
    assert_eq!(db.stats().query_memory_bytes, 0);
    assert_eq!(db.read_selection(&all, 2..3)?.len(), 1);
    assert_eq!(db.stats().query_memory_bytes, 0);
    db.close()?;
    assert!(db.read_selection(&all, 0..2).is_err());
    Ok(())
}
