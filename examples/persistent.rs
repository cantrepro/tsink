//! Retain one day of second-resolution readings across restarts.
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tsink::{Config, DataPoint, Durability, TimestampPrecision};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Substitute an application-owned directory to keep data beyond this run.
    let root = tempfile::tempdir()?;
    let config = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_retention(Duration::from_secs(86_400))
        .with_durability(Durability::Sync);
    let db = config.clone().open(root.path())?;
    let now = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())?;
    db.insert("fan_rpm", now, 840_u64)?;
    db.close()?;

    // Reapply the retention policy and use the original timestamp unit.
    let reopened = config.open_existing(root.path())?;
    let point = reopened.query("fan_rpm").latest()?;
    assert_eq!(point, Some(DataPoint::new(now, 840_u64)));
    println!(
        "Cutoff in Unix seconds: {:?}",
        reopened.stats().retention_cutoff
    );
    reopened.close()?;
    Ok(())
}
