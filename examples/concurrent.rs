//! Share a handle between producers and keep an independent read view.
use std::thread;
use tsink::{DataPoint, Database, Result, Row};

fn main() -> Result<()> {
    let db = Database::in_memory()?;
    db.insert("events", 0, 0_u64)?;
    let before = db.query("events").iter()?;

    let mut writers = Vec::new();
    for worker in 0..4 {
        let client = db.clone();
        writers.push(thread::spawn(move || {
            let batch = (1..=100)
                .map(|t| Row::new("events", DataPoint::new(worker * 100 + t, 1_u64)))
                .collect::<Vec<_>>();
            client.insert_batch(&batch)
        }));
    }
    for writer in writers {
        writer.join().expect("writer panicked")?;
    }

    let previous = before.collect::<Result<Vec<_>>>()?;
    assert_eq!(previous, [DataPoint::new(0, 0_u64)]);
    let current = db.query("events").collect()?;
    assert_eq!(current.len(), 401);
    println!("{} new events", current.len() - previous.len());
    // A close on any clone closes the database for every user.
    db.close()
}
