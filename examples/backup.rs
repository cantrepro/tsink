//! Verify a backup independently while the original database stays online.
use tsink::{Config, DataPoint, Database, Result};

fn main() -> Result<()> {
    let root = tempfile::tempdir()?;
    let live = Database::open(root.path().join("live"))?;
    let backup = root.path().join("backup");
    live.insert("power", 1, true)?;
    live.snapshot(&backup)?;
    live.insert("power", 2, false)?;

    let destination = root.path().join("restored");
    Database::restore(&backup, &destination)?;
    let copy = Config::new().open_existing(destination)?;
    assert_eq!(copy.query("power").collect()?, [DataPoint::new(1, true)]);
    assert_eq!(live.query("power").collect()?.len(), 2);
    println!("Restored the state at the snapshot boundary.");
    copy.close()?;
    live.close()
}
