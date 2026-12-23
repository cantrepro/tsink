//! Insert a value and read a half-open time range without creating files.
use tsink::{DataPoint, Database, Result};

fn main() -> Result<()> {
    let db = Database::in_memory()?;
    db.insert("voltage", 10, 3.3)?;
    db.insert("voltage", 20, 3.2)?;

    let samples = db.query("voltage").range(10..20).collect()?;
    assert_eq!(samples, [DataPoint::new(10, 3.3)]);
    println!("{}", samples[0]);
    db.close()
}
