//! Read the candidate's retirement checkpoint and WAL with the old binary.
//! Unix seconds. The two fixtures straddle wall time without a sleep.
use tsink::{Config, Label, Result, TimestampPrecision};

const OLD: i64 = 1;
const LIVE: i64 = 4_102_444_800; // 2100-01-01 UTC

fn main() -> Result<()> {
    let path = std::env::args_os().nth(1).unwrap();
    let config = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_cardinality_limit(3);
    let room = [Label::new("room", "lab")];
    #[cfg(feature = "candidate")]
    {
        use std::time::Duration;
        use tsink::MetricSeries;

        std::fs::create_dir(&path)?;
        let db = config.clone().open(&path)?;
        db.insert_labeled("temp", &room, OLD, -1_i64)?;
        let blocked = MetricSeries {
            name: "masked".into(),
            labels: vec![],
        };
        db.insert(&blocked.name, OLD, true)?;
        db.mask_exact(&blocked, OLD..OLD + 1)?;
        db.insert_labeled("steady", &room, LIVE, 42_u64)?;
        db.close()?;
        let db = config
            .with_retention(Duration::from_secs(10))
            .open_existing(&path)?;
        db.flush()?;
        assert_eq!(db.stats().series, 2);
        db.insert_labeled("temp", &room, LIVE, "new")?;
        // A clean close would replace the checkpoint under test. Leave
        // the synchronized reintroduction in the WAL for v1.1.1 to replay.
        std::process::exit(0)
    }
    #[cfg(not(feature = "candidate"))]
    {
        use tsink::{DataPoint, TsinkError};
        for _ in 0..2 {
            let db = config.clone().open(&path)?;
            assert_eq!(db.stats().series, 3);
            assert_eq!(
                db.query("temp").labels(&room).collect()?,
                [DataPoint::new(LIVE, "new")]
            );
            assert_eq!(
                db.query("steady").labels(&room).collect()?,
                [DataPoint::new(LIVE, 42_u64)]
            );
            assert!(matches!(
                db.insert("masked", OLD, true),
                Err(TsinkError::RangeMasked { timestamp: OLD })
            ));
            db.close()?;
        }
        Ok(())
    }
}
