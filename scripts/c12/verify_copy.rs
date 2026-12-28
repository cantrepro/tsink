//! Only pass a disposable copy of the closed v1.1.1 fixture to this program.
use tsink::{
    Config, DataPoint, Database, Label, MetricSeries, Result, SeriesSelection, TsinkError,
};

fn main() -> Result<()> {
    fn shareable<T: Send + Sync + Clone + 'static>() {}
    shareable::<Config>();
    shareable::<Database>();
    let path = std::env::args_os().nth(1).unwrap();
    let temp = MetricSeries {
        name: "temp".into(),
        labels: vec![Label::new("room", "lab")],
    };
    let other = MetricSeries {
        name: "other".into(),
        labels: vec![],
    };
    let check = |db: &Database| -> Result<()> {
        let rows = db.read_selection(&SeriesSelection::new(), 1..6)?;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].series, temp);
        assert_eq!(rows[1].series, other);
        let bits: Vec<_> = rows[0]
            .points
            .iter()
            .map(|p| (p.timestamp, p.value_as_f64().unwrap().to_bits()))
            .collect();
        assert_eq!(bits, [(1, 1 << 63), (1, 0), (2, 0x7ff8_0000_0000_0012)]);
        assert_eq!(rows[1].points, [DataPoint::new(3, vec![0xff, 0])]);
        assert!(db.masked_ranges(&temp)?.is_empty());
        assert_eq!(db.masked_ranges(&other)?, vec![4..6]);
        assert!(matches!(
            db.insert("other", 5, "blocked"),
            Err(TsinkError::RangeMasked { timestamp: 5 })
        ));
        Ok(())
    };
    for _ in 0..2 {
        let db = Config::new().open_existing(&path)?;
        check(&db)?;
        db.close()?;
    }
    Ok(())
}
