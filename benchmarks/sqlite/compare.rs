//! Same prebuilt batches, commit boundaries, range predicates and output types.
//! Run from the repository root on the filesystem being measured.
use rusqlite::{params, Connection};
use std::error::Error;
use std::path::Path;
use std::time::{Duration, Instant};
use tsink::{DataPoint, Database, Row};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const SERIES: usize = 64;
const TICKS: i64 = 4096;
const BATCH: usize = 1024;
const WIDTH: i64 = 256;
const QUERIES: usize = 512;

fn sample(id: usize, tick: i64) -> DataPoint {
    DataPoint::new(tick, tick * 17 + id as i64)
}

enum Store {
    Tsink(Database),
    Sqlite(Connection),
}

impl Store {
    fn open(sqlite: bool, root: Option<&Path>) -> Result<Self> {
        if !sqlite {
            return Ok(Self::Tsink(match root {
                Some(path) => Database::open(path.join("tsink"))?,
                None => Database::in_memory()?,
            }));
        }
        let db = match root {
            Some(path) => {
                let db = Connection::open(path.join("sqlite.db"))?;
                let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
                assert_eq!(mode, "wal");
                db.execute_batch("PRAGMA synchronous=FULL")?;
                assert_eq!(
                    db.query_row("PRAGMA synchronous", [], |r| r.get::<_, i64>(0))?,
                    2
                );
                db
            }
            None => Connection::open_in_memory()?,
        };
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS samples (
                metric TEXT NOT NULL, ts INTEGER NOT NULL, value INTEGER NOT NULL,
                PRIMARY KEY (metric, ts, value)
             ) WITHOUT ROWID",
        )?;
        Ok(Self::Sqlite(db))
    }

    fn insert(&mut self, batch: &[Row]) -> Result<()> {
        match self {
            Self::Tsink(db) => db.insert_batch(batch)?,
            Self::Sqlite(db) => {
                let tx = db.transaction()?;
                {
                    let mut stmt = tx.prepare_cached(
                        "INSERT INTO samples VALUES (?1, ?2, ?3) ON CONFLICT DO NOTHING",
                    )?;
                    for row in batch {
                        let p = row.data_point();
                        stmt.execute(params![
                            row.metric(),
                            p.timestamp,
                            p.value.as_i64().unwrap()
                        ])?;
                    }
                }
                tx.commit()?;
            }
        }
        Ok(())
    }

    fn read(&self, metric: &str, start: i64, end: i64) -> Result<Vec<DataPoint>> {
        match self {
            Self::Tsink(db) => Ok(db.query(metric).range(start..end).collect()?),
            Self::Sqlite(db) => {
                let mut stmt = db.prepare_cached(
                    "SELECT ts, value FROM samples WHERE metric=?1 AND ts>=?2 AND ts<?3
                     ORDER BY ts, value",
                )?;
                let rows = stmt.query_map(params![metric, start, end], |row| {
                    Ok(DataPoint::new(row.get(0)?, row.get::<_, i64>(1)?))
                })?;
                Ok(rows.collect::<rusqlite::Result<_>>()?)
            }
        }
    }

    fn close(self) -> Result<()> {
        match self {
            Self::Tsink(db) => db.close()?,
            Self::Sqlite(db) => db.close().map_err(|(_, e)| e)?,
        }
        Ok(())
    }
}

fn report(op: &str, times: &mut [Duration], units: usize) {
    times.sort_unstable();
    let us = |p: usize| times[(times.len() * p).div_ceil(100) - 1].as_secs_f64() * 1e6;
    let seconds = times.iter().sum::<Duration>().as_secs_f64();
    println!(
        "{op} per_second={:.0} p50_us={:.1} p95_us={:.1} p99_us={:.1}",
        units as f64 / seconds,
        us(50),
        us(95),
        us(99)
    );
}

fn run(sqlite: bool, durable: bool, names: &[String], data: &[Row]) -> Result<()> {
    let dir = tempfile::tempdir_in("target")?;
    let root = durable.then_some(dir.path());
    let mut db = Store::open(sqlite, root)?;
    let mut times = Vec::with_capacity(QUERIES);
    for batch in data.chunks(BATCH) {
        let t = Instant::now();
        db.insert(batch)?;
        times.push(t.elapsed());
    }
    report("points", &mut times, data.len());
    if durable {
        let t = Instant::now();
        db.close()?;
        let close = t.elapsed();
        let t = Instant::now();
        db = Store::open(sqlite, root)?;
        println!(
            "close_us={} reopen_us={}",
            close.as_micros(),
            t.elapsed().as_micros()
        );
    }

    // Verify all rows after ingestion (and disk recovery) and warm both caches.
    for (id, name) in names.iter().enumerate() {
        let points = db.read(name, 0, TICKS)?;
        assert!(points.into_iter().eq((0..TICKS).map(|t| sample(id, t))));
    }
    times.clear();
    for index in 0..QUERIES {
        let id = index % SERIES;
        let start = index as i64 * 101 % (TICKS - WIDTH + 1);
        let t = Instant::now();
        let points = db.read(&names[id], start, start + WIDTH)?;
        times.push(t.elapsed());
        assert!(points
            .into_iter()
            .eq((start..start + WIDTH).map(|t| sample(id, t))));
    }
    report("queries", &mut times, QUERIES);
    db.close()
}

fn main() -> Result<()> {
    std::fs::create_dir_all("target")?;
    let names: Vec<_> = (0..SERIES).map(|id| format!("counter_{id:02}")).collect();
    let mut data = Vec::with_capacity(SERIES * TICKS as usize);
    for tick in 0..TICKS {
        for (id, name) in names.iter().enumerate() {
            data.push(Row::new(name, sample(id, tick)));
        }
    }
    println!(
        "sqlite={} series={SERIES} ticks={TICKS} batch={BATCH} width={WIDTH}",
        rusqlite::version()
    );
    for round in 1..=4 {
        for durable in [false, true] {
            for sqlite in [round % 2 == 0, round % 2 == 1] {
                let engine = if sqlite { "sqlite" } else { "tsink" };
                let mode = if durable { "sync" } else { "memory" };
                println!("round={round} engine={engine} mode={mode}");
                run(sqlite, durable, &names, &data)?;
            }
        }
    }
    Ok(())
}
