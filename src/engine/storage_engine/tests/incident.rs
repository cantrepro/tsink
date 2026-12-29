//! A ten-second cadence at a fixed Unix epoch with no retention. The owner
//! submits every completed snapshot as one synchronized storage batch.
use super::*;
use crate::engine::interruption::Fault;
use crate::{Database, Result};

const EPOCH: i64 = 1_700_000_000;
const REQUESTS: &str = "http_requests_total";
const ORDERS: &str = "/orders";
const HEALTH: &str = "/health";

fn config() -> Config {
    Config::new().with_timestamp_precision(TimestampPrecision::Seconds)
}

fn route(name: &str) -> Vec<Label> {
    vec![Label::new("route", name)]
}

fn snapshot(tick: usize) -> Vec<Row> {
    let ts = EPOCH + 10 * tick as i64;
    // The last two ticks model the separate reset case.
    let (orders, slow, errors, active) = [
        (0, 0, 0, 0),
        (10, 0, 0, 2),
        (30, 10, 2, 12),
        (40, 10, 2, 3),
        (0, 0, 0, 0),
        (5, 0, 0, 0),
    ][tick];
    let mut rows = vec![Row::with_labels(
        "http_active_requests",
        route(ORDERS),
        DataPoint::new(ts, active),
    )];
    for (name, total, slow, errors) in [
        (ORDERS, orders, slow, errors),
        (HEALTH, 10 * tick as u64, 0, 0_u64),
    ] {
        let fast = total - slow;
        for (metric, value) in [
            (REQUESTS, total),
            ("http_errors_total", errors),
            ("http_request_duration_seconds_count", total),
        ] {
            rows.push(Row::with_labels(
                metric,
                route(name),
                DataPoint::new(ts, value),
            ));
        }
        for (le, count) in [("0.1", fast), ("1", total), ("+Inf", total)] {
            let mut labels = route(name);
            labels.push(Label::new("le", le));
            rows.push(Row::with_labels(
                "http_request_duration_seconds_bucket",
                labels,
                DataPoint::new(ts, count),
            ));
        }
        let sum = (fast * 50 + slow * 800) as f64 / 1_000.0;
        rows.push(Row::with_labels(
            "http_request_duration_seconds_sum",
            route(name),
            DataPoint::new(ts, sum),
        ));
    }
    rows
}

fn selected(db: &Database) -> Result<Vec<SeriesPoints>> {
    db.read_selection(
        &SeriesSelection::new().with_metric(REQUESTS),
        EPOCH + 10..EPOCH + 30,
    )
}

fn verify(db: &Database) -> Result<()> {
    let readings = selected(db)?;
    assert_eq!(readings.len(), 2);
    for (reading, name, end) in [(&readings[0], HEALTH, 20_u64), (&readings[1], ORDERS, 30)] {
        assert_eq!(reading.series.labels(), route(name));
        assert_eq!(
            reading.points,
            [
                DataPoint::new(EPOCH + 10, 10_u64),
                DataPoint::new(EPOCH + 20, end)
            ]
        );
    }
    // The 10s endpoint supplies the baseline for the interval (10, 20].
    let delta = |metric: &str, labels: &[Label]| -> Result<u64> {
        let points = db
            .query(metric)
            .labels(labels)
            .range(EPOCH + 10..EPOCH + 21)
            .collect()?;
        assert_eq!(points.len(), 2);
        Ok(points[1].value.as_u64().unwrap() - points[0].value.as_u64().unwrap())
    };
    let orders = delta(REQUESTS, &route(ORDERS))?;
    assert_eq!(orders, 20);
    assert_eq!(delta(REQUESTS, &route(HEALTH))?, 10);
    assert_eq!(delta("http_errors_total", &route(ORDERS))? * 10, orders);
    for (le, expected) in [("0.1", 10), ("1", 20), ("+Inf", 20)] {
        let mut labels = route(ORDERS);
        labels.push(Label::new("le", le));
        assert_eq!(
            delta("http_request_duration_seconds_bucket", &labels)?,
            expected
        );
    }
    assert_eq!(
        db.query("http_active_requests")
            .labels(&route(ORDERS))
            .aggregate(crate::Aggregation::Max)?
            .unwrap()
            .value
            .as_i64(),
        Some(12)
    );
    assert_eq!(
        db.query("http_request_duration_seconds_sum")
            .labels(&route(ORDERS))
            .latest()?,
        Some(DataPoint::new(EPOCH + 30, 9.5))
    );
    Ok(())
}

#[test]
fn shared_incident_reopens_before_an_isolated_correction() -> Result<()> {
    let temp = TempDir::new()?;
    let path = temp.path().join("original");
    let db = config().open(&path)?;
    for tick in 0..4 {
        db.insert_batch(&snapshot(tick))?;
    }
    db.flush()?;
    verify(&db)?;
    db.close()?;
    let original = config().open_existing(&path)?;
    verify(&original)?;
    let backup = temp.path().join("snapshot");
    let working = temp.path().join("copy");
    original.snapshot(&backup)?;
    Database::restore(backup, &working)?;
    let copy = config().open_existing(&working)?;
    let mut expected = selected(&copy)?;
    expected[1].points[1] = DataPoint::new(EPOCH + 20, 31_u64);
    copy.replace_exact_range(
        &expected[1].series,
        EPOCH + 20..EPOCH + 21,
        &expected[1].points[1..],
    )?;
    copy.close()?;
    let copy = config().open_existing(working)?;
    assert_eq!(selected(&copy)?, expected);
    copy.close()?;
    verify(&original)?;
    original.close()
}

#[test]
fn reset_and_missing_snapshot_remain_distinct_after_reopen() -> Result<()> {
    for reset in [true, false] {
        let dir = TempDir::new()?;
        let db = config().open(dir.path())?;
        for tick in if reset {
            vec![0, 1, 2, 3, 4, 5]
        } else {
            vec![0, 1, 3]
        } {
            db.insert_batch(&snapshot(tick))?;
        }
        db.close()?;
        let db = config().open_existing(dir.path())?;
        if reset {
            let actual = db
                .query(REQUESTS)
                .labels(&route(ORDERS))
                .range(EPOCH + 30..EPOCH + 51)
                .collect()?;
            assert_eq!(
                actual,
                [
                    DataPoint::new(EPOCH + 30, 40_u64),
                    DataPoint::new(EPOCH + 40, 0_u64),
                    DataPoint::new(EPOCH + 50, 5_u64)
                ]
            );
        } else {
            let gap = db.read_selection(&SeriesSelection::new(), EPOCH + 20..EPOCH + 21)?;
            assert_eq!(gap.len(), snapshot(0).len());
            assert!(gap.iter().all(|s| s.points.is_empty()));
        }
        db.close()?;
    }
    Ok(())
}

#[test]
fn partial_incident_log_record_cannot_publish_half_a_snapshot() -> Result<()> {
    let dir = TempDir::new()?;
    let storage = super::super::bootstrap::open(config().with_data_path(dir.path()), false)?;
    let db = Database::from_storage(storage.clone());
    for tick in 0..2 {
        db.insert_batch(&snapshot(tick))?;
    }
    let err = Fault::WalFull
        .during(|| db.insert_batch(&snapshot(2)))
        .unwrap_err();
    assert_io_error(err, std::io::ErrorKind::StorageFull);
    storage.stop_workers_and_release()?;
    let db = config().open_existing(dir.path())?;
    assert!(db
        .series(&SeriesSelection::new().with_range(EPOCH + 20..EPOCH + 21))?
        .is_empty());
    for tick in 2..4 {
        db.insert_batch(&snapshot(tick))?;
    }
    verify(&db)?;
    db.close()
}
