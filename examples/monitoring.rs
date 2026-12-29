//! Batch metrics, discover labeled series, then compute per-host averages.
use tsink::{Aggregation, DataPoint, Database, Label, Result, Row, SeriesMatcher, SeriesSelection};

fn main() -> Result<()> {
    let db = Database::in_memory()?;
    let mut batch = Vec::new();
    for (host, values) in [
        ("web-1", [0.25, 0.75]),
        ("web-2", [0.50, 0.75]),
        ("db-1", [0.25, 0.25]),
    ] {
        for (timestamp, utilization) in [10, 20].into_iter().zip(values) {
            batch.push(Row::with_labels(
                "cpu",
                vec![Label::new("host", host)],
                DataPoint::new(timestamp, utilization),
            ));
        }
    }
    db.insert_batch(&batch)?;

    let web = SeriesSelection::new()
        .with_metric("cpu")
        .with_matcher(SeriesMatcher::regex_match("host", "web-[0-9]+"));
    let hosts = db.series(&web)?;
    assert_eq!(hosts.len(), 2);
    for host in hosts {
        let mean = db
            .query(&host.name)
            .labels(host.labels())
            .range(10..30)
            .aggregate(Aggregation::Mean)?;
        if let Some(fraction) = mean.and_then(|point| point.value_as_f64()) {
            println!(
                "{} averaged {:.1}% CPU",
                host.labels()[0].value,
                100.0 * fraction
            );
        }
    }
    db.close()
}
