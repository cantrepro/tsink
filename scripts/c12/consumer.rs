// Compile unchanged against both releases. Use a new path or a disposable copy.
use tsink::{DataPoint, Database, Label, Result, SeriesSelection, TsinkError};

fn main() -> Result<()> {
    let path = std::env::args_os().nth(1).unwrap();
    let lab = [Label::new("room", "lab")];
    let db = Database::open(path)?;
    for (t, v) in [
        (2, f64::from_bits(0x7ff8_0000_0000_0012)),
        (1, 0.0),
        (1, -0.0),
    ] {
        db.insert_labeled("temp", &lab, t, v)?;
    }
    let values = db.query("temp").labels(&lab).range(1..3).collect()?;
    let bits: Vec<_> = values
        .iter()
        .map(|p| (p.timestamp, p.value_as_f64().unwrap().to_bits()))
        .collect();
    assert_eq!(bits, [(1, 1 << 63), (1, 0), (2, 0x7ff8_0000_0000_0012)]);
    assert!(matches!(
        db.query("temp").range(2..2).collect(),
        Err(TsinkError::InvalidTimeRange { start: 2, end: 2 })
    ));
    db.insert("other", 3, vec![0xff, 0])?;
    db.insert("other", 4, "hidden")?;
    db.mask(&SeriesSelection::new().with_metric("other").with_range(4..6))?;
    assert_eq!(
        db.query("other").collect()?,
        [DataPoint::new(3, vec![0xff, 0])]
    );
    assert!(matches!(
        db.insert("other", 5, "no"),
        Err(TsinkError::RangeMasked { timestamp: 5 })
    ));
    let keys = db.series(&SeriesSelection::new())?;
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[1].name, "other");
    assert_eq!(keys[0].labels, lab);
    assert_eq!(db.read_many(&keys, 1..3)?[0].points, values);
    println!("{keys:?} {bits:?}");
    db.close()
}
