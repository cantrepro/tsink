//! Store prices as integer ticks. Arrival order need not match exchange time.
use tsink::{Aggregation, Config, DataPoint, Label, Result, TimestampPrecision};

fn main() -> Result<()> {
    let db = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .in_memory()?;
    let symbol = [Label::new("symbol", "ACME")];
    for (time, cents) in [(54, 10_030_i64), (2, 10_010), (61, 10_025), (54, 10_030)] {
        db.insert_labeled("trade_cents", &symbol, time, cents)?;
    }

    let trades = db.query("trade_cents").labels(&symbol).range(0..120);
    assert_eq!(trades.clone().collect()?.len(), 3); // Exact retry at 54.
    assert_eq!(
        trades.clone().latest()?,
        Some(DataPoint::new(61, 10_025_i64))
    );
    let highs = trades.downsample(60, Aggregation::Max)?;
    assert_eq!(
        highs,
        [
            DataPoint::new(0, 10_030_i64),
            DataPoint::new(60, 10_025_i64)
        ]
    );
    for point in highs {
        println!(
            "Minute {} high in cents: {}",
            point.timestamp / 60,
            point.value
        );
    }
    db.close()
}
