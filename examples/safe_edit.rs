//! Preview a correction on an isolated copy. Independent calls can see
//! different commits, so give the working copy a single writer.
use tsink::{
    Config, DataPoint, Database, Label, MetricSeries, Result, SeriesSelection, TimestampPrecision,
    TsinkError,
};

fn main() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let config = Config::new().with_timestamp_precision(TimestampPrecision::Seconds);
    let source = config.clone().open(temp.path().join("source"))?;
    let metric = "http_requests_total";
    let orders = MetricSeries::new(metric, vec![Label::new("route", "/orders")]);
    let health = [Label::new("route", "/health")];
    for (second, count) in [(0, 0_u64), (10, 10), (20, 30), (30, 40)] {
        source.insert_labeled(metric, orders.labels(), second, count)?;
        source.insert_labeled(metric, &health, second, second as u64)?;
    }
    let backup = temp.path().join("snapshot");
    source.snapshot(&backup)?;
    source.close()?;

    let path = temp.path().join("working");
    Database::restore(backup, &path)?;
    let db = config.clone().open_existing(&path)?;
    let routes = SeriesSelection::new().with_metric(metric);
    let before = db.read_selection(&routes, 10..30)?;
    for row in &before {
        println!("{} had {:?}", row.series.labels()[0].value, row.points);
    }

    // A matcher can include keys with extra labels. Pass the complete key
    // to correct only the bad sample, leaving the right endpoint untouched.
    assert!(db.masked_ranges(&orders)?.is_empty());
    let correction = DataPoint::new(20, 31_u64);
    let changed = db.replace_exact_range(&orders, 20..21, std::slice::from_ref(&correction))?;
    assert_eq!(changed.matched_series, 1);
    db.close()?;

    let db = config.open_existing(&path)?;
    let after = db.read_selection(&routes, 10..30)?;
    assert_eq!(after.len(), 2);
    assert_eq!(after[0], before[0]); // /health sorts first.
    assert_eq!(after[1].series, orders);
    assert_eq!(after[1].points, [DataPoint::new(10, 10_u64), correction]);

    // delete_exact allows backfill. An exact mask can permanently exclude
    // a gap even when there are no readings in it.
    db.mask_exact(&orders, 11..20)?;
    let exclusions = db.masked_ranges(&orders)?;
    println!("Corrected /orders and verified /health. Permanent exclusions {exclusions:?}");
    assert!(matches!(
        db.insert_labeled(metric, orders.labels(), 15, 0_u64),
        Err(TsinkError::RangeMasked { timestamp: 15 })
    ));
    db.close()
}
