//! Store prices as integer ticks. Arrival order need not match exchange time.
//! Trades in the same second sort by value. Exchange sequence cannot be
//! recovered from a timestamp tie.
use tsink::{Aggregation, Config, DataPoint, Label, Result, TimestampPrecision};

fn main() -> Result<()> {
    let db = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .in_memory()?;
    let symbol = [Label::new("symbol", "ACME")];
    for (time, cents) in [(54, 10_030_i64), (2, 10_010), (61, 10_025), (54, 10_030)] {
        db.insert_labeled("trade_cents", &symbol, time, cents)?;
    }

    let trades = db.query("trade_cents").labels(&symbol);
    assert_eq!(trades.clone().collect()?.len(), 3); // Exact retry at 54.
    assert_eq!(
        trades.clone().latest()?,
        Some(DataPoint::new(61, 10_025_i64))
    );
    // With no lower bound, minute bars align to Unix epoch zero.
    let highs = trades.clone().downsample(60, Aggregation::Max)?;
    assert_eq!(
        highs,
        trades.range(0..120).downsample(60, Aggregation::Max)?
    );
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
    // Two different observations survive. Use upsert for a correction.
    db.insert("quote", 5, 100)?;
    db.insert("quote", 5, 90)?;
    let quote = db.query("quote");
    assert_eq!(
        quote.clone().collect()?,
        [DataPoint::new(5, 90), DataPoint::new(5, 100)]
    );
    assert_eq!(quote.clone().latest()?, Some(DataPoint::new(5, 100)));
    // Disk corrections rewrite affected segments. Batch them with upsert_batch.
    db.upsert("quote", 5, 90)?;
    assert_eq!(quote.collect()?, [DataPoint::new(5, 90)]);
    db.close()
}
