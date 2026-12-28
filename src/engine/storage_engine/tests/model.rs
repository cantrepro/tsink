//! Black-box histories. The engine is opened without workers so the sequence
//! also determines when maintenance runs. Only the clock, crash-like stop and
//! explicit maintenance use private APIs. Observations use the public API.
use super::*;
use crate::{Aggregation, Database, Result};
use proptest::prelude::*;
use proptest::test_runner::{Config as RunnerConfig, RngSeed};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

mod exact;

const KEEP: i64 = 16;
const SKEW: i64 = 15 * 60;
const SERIES: u8 = 6;

fn series(key: u8) -> MetricSeries {
    let name = if key < 4 { "load" } else { "note" };
    let labels = match key {
        0 | 4 => vec![],
        1 => vec![Label::new("zone", "")],
        2 => vec![Label::new("id", "1"), Label::new("zone", "east")],
        3 => vec![Label::new("id", "2"), Label::new("zone", "west")],
        _ => vec![Label::new("id", "1"), Label::new("zone", "east")],
    };
    MetricSeries {
        name: name.into(),
        labels,
    }
}

fn value(key: u8, v: i8) -> Value {
    if key < 4 {
        Value::I64(v.into())
    } else {
        Value::String(format!("message {:03}", i16::from(v) + 128))
    }
}

#[derive(Clone, Debug)]
struct Sample {
    key: u8,
    age: i16,
    value: i8,
    reversed: bool,
}

#[derive(Clone, Copy)]
enum WriteKind {
    Insert,
    Upsert,
    Replace,
}

#[derive(Debug, Clone)]
enum Op {
    Write(Vec<Sample>),
    Upsert(Vec<Sample>),
    Replace(Vec<Sample>),
    Mask {
        east: bool,
        age: i16,
        width: u8,
    },
    Retry,
    Read {
        key: u8,
        age: i16,
        width: u8,
        offset: u8,
    },
    Delete {
        east: bool,
        age: i16,
        width: u8,
    },
    Advance(u8),
    Flush,
    Compact,
    Reopen {
        checkpoint: bool,
    },
}

fn operation() -> impl Strategy<Value = Op> {
    let sample = (
        0..SERIES,
        prop_oneof![9 => 0..=19i16, 3 => -18i16..0, 1 => -910i16..=-898],
        -5..=5i8,
        any::<bool>(),
    )
        .prop_map(|(key, age, value, reversed)| Sample {
            key,
            age,
            value,
            reversed,
        });
    prop_oneof![
        10=>proptest::collection::vec(sample.clone(),1..=5).prop_map(Op::Write),
        3=>proptest::collection::vec(sample.clone(),1..=4).prop_map(Op::Upsert),
        3=>proptest::collection::vec(sample.clone(),1..=5).prop_map(Op::Replace),
        2=>(any::<bool>(),-18i16..=21,1..=18u8).prop_map(|(east,age,width)| Op::Mask{east,age,width}),
        3=>sample.prop_map(|s|Op::Write(vec![s.clone(),s.clone(),Sample{value:s.value+1,..s}])),
        2=>Just(Op::Retry),
        5=>(0..SERIES,-18i16..=22,1..=24u8,0..=4u8).prop_map(|(key,age,width,offset)|Op::Read{key,age,width,offset}),
        3=>(any::<bool>(),prop_oneof![4 => -18i16..=21, 1 => -910i16..=-880],1..=18u8).prop_map(|(east,age,width)|Op::Delete{east,age,width}),
        2=>(1..=9u8).prop_map(Op::Advance),
        4=>Just(Op::Flush),
        2=>Just(Op::Compact),
        3=>any::<bool>().prop_map(|checkpoint|Op::Reopen{checkpoint}),
    ]
}

// A set models exact retries. At equal timestamps both the signed integers
// and our fixed-width text values are ordered by their generated number.
// Negative ages include points just outside the skew window. They can become
// eligible as the clock advances. Deleting an anchor can lower the cutoff.
#[derive(Default)]
struct Reference {
    now: i64,
    skew: i64,
    samples: BTreeMap<u8, BTreeSet<(i64, i8)>>,
    deleted: BTreeMap<u8, Vec<Range<i64>>>,
}

impl Reference {
    fn range(&self, age: i16, width: u8) -> Range<i64> {
        let start = self.now - i64::from(age);
        start..start + i64::from(width)
    }

    fn unmasked(&self, key: u8, ts: i64) -> bool {
        !self
            .deleted
            .get(&key)
            .into_iter()
            .flatten()
            .any(|r| r.contains(&ts))
    }

    fn reference(&self) -> i64 {
        self.samples
            .iter()
            .flat_map(|(&key, samples)| {
                samples.iter().filter_map(move |&(ts, _)| {
                    (ts <= self.now + self.skew && self.unmasked(key, ts)).then_some(ts)
                })
            })
            .fold(self.now, i64::max)
    }

    fn points(&self, key: u8, range: Range<i64>) -> Vec<DataPoint> {
        let cutoff = self.reference() - KEEP;
        self.samples
            .get(&key)
            .into_iter()
            .flatten()
            .filter(|(ts, _)| *ts >= cutoff && range.contains(ts) && self.unmasked(key, *ts))
            .map(|&(ts, v)| DataPoint::new(ts, value(key, v)))
            .collect()
    }

    fn write(&mut self, db: &Database, samples: &[Sample], kind: WriteKind) -> Result<()> {
        let mut rows = Vec::new();
        for s in samples {
            let mut identity = series(s.key);
            if s.reversed {
                identity.labels.reverse();
            }
            rows.push(Row::with_labels(
                identity.name,
                identity.labels,
                DataPoint::new(self.now - i64::from(s.age), value(s.key, s.value)),
            ));
        }
        // Pick the smallest range that contains this replacement batch.
        let timestamps = rows.iter().map(|row| row.data_point().timestamp);
        let range = timestamps.clone().min().unwrap()..timestamps.max().unwrap() + 1;
        let result = match kind {
            WriteKind::Replace => db
                .replace_range(&SeriesSelection::new().with_range(range.clone()), &rows)
                .map(Some),
            WriteKind::Upsert => db.upsert_batch(&rows).map(|_| None),
            WriteKind::Insert if rows.len() == 1 => {
                let row = &rows[0];
                db.insert_labeled(
                    row.metric(),
                    row.labels(),
                    row.data_point().timestamp,
                    row.data_point().value.clone(),
                )
                .map(|_| None)
            }
            WriteKind::Insert => db.insert_batch(&rows).map(|_| None),
        };
        let cutoff = samples
            .iter()
            .filter_map(|s| {
                let ts = self.now - i64::from(s.age);
                (ts <= self.now + self.skew && self.unmasked(s.key, ts)).then_some(ts)
            })
            .fold(self.reference(), i64::max)
            - KEEP;
        if samples
            .iter()
            .any(|s| !self.unmasked(s.key, self.now - i64::from(s.age)))
        {
            assert!(
                matches!(result, Err(TsinkError::RangeMasked { .. })),
                "{result:?}"
            );
        } else if samples.iter().any(|s| self.now - i64::from(s.age) < cutoff) {
            assert!(
                matches!(result, Err(TsinkError::OutOfRetention { .. })),
                "{result:?}"
            );
        } else {
            if let Some(removed) = result? {
                let matching = self.matching_keys(false, &range);
                assert_eq!(removed.matched_series, matching.len() as u64);
                for key in matching {
                    self.samples
                        .get_mut(&key)
                        .unwrap()
                        .retain(|(ts, _)| !range.contains(ts));
                }
            }
            for s in samples {
                let ts = self.now - i64::from(s.age);
                let points = self.samples.entry(s.key).or_default();
                if matches!(kind, WriteKind::Upsert) {
                    points.retain(|&(t, _)| t != ts);
                }
                points.insert((ts, s.value));
            }
        }
        Ok(())
    }

    fn matching_keys(&self, east: bool, range: &Range<i64>) -> Vec<u8> {
        (0..SERIES)
            .filter(|&key| {
                (!east || matches!(key, 2 | 5)) && !self.points(key, range.clone()).is_empty()
            })
            .collect()
    }

    fn delete(&mut self, db: &Database, east: bool, range: Range<i64>, mask: bool) -> Result<()> {
        let mut selector = SeriesSelection::new().with_range(range.clone());
        if east {
            selector = selector.with_matcher(SeriesMatcher::equal("zone", "east"));
        }
        // A single selection is made before any of its ranges take effect.
        let matching = self.matching_keys(east, &range);
        let n = matching.len() as u64;
        for key in matching {
            if mask {
                self.deleted.entry(key).or_default().push(range.clone());
            } else {
                self.samples
                    .get_mut(&key)
                    .unwrap()
                    .retain(|(ts, _)| !range.contains(ts));
            }
        }
        let result = if mask {
            db.mask(&selector)?
        } else {
            db.delete(&selector)?
        };
        assert_eq!((result.matched_series, result.tombstones_applied), (n, n));
        Ok(())
    }

    fn check_all(&self, db: &Database, step: usize) -> Result<()> {
        let mut live = Vec::new();
        for key in 0..SERIES {
            let id = series(key);
            let want = self.points(key, i64::MIN..i64::MAX);
            let q = db.query(&id.name).labels(&id.labels);
            assert_eq!(q.clone().collect()?, want, "step {step}, {id:?}");
            assert_eq!(
                q.latest()?,
                want.last().cloned(),
                "latest at step {step}, {id:?}"
            );
            if !want.is_empty() {
                live.push(id);
            }
        }
        let mut got = db.series(&SeriesSelection::new())?;
        live.sort();
        got.sort();
        assert_eq!(got, live, "series at step {step}");
        Ok(())
    }

    fn check_range(&self, db: &Database, key: u8, range: Range<i64>, offset: usize) -> Result<()> {
        let want = self.points(key, range.clone());
        let id = series(key);
        let q = db.query(&id.name).labels(&id.labels).range(range.clone());
        let page = q.clone().offset(offset).limit(3);
        let expected: Vec<_> = want.iter().skip(offset).take(3).cloned().collect();
        assert_eq!(page.clone().collect()?, expected);
        assert_eq!(page.iter()?.collect::<Result<Vec<_>>>()?, expected);
        assert_eq!(
            q.clone().aggregate(Aggregation::First)?,
            want.first().cloned()
        );
        assert_eq!(
            q.clone().aggregate(Aggregation::Count)?,
            want.last()
                .map(|p| DataPoint::new(p.timestamp, want.len() as u64))
        );
        if key < 4 {
            let sum = want.iter().map(|p| p.value.as_i64().unwrap()).sum::<i64>();
            assert_eq!(
                q.clone().aggregate(Aggregation::Sum)?,
                want.last().map(|p| DataPoint::new(p.timestamp, sum))
            );
            assert_eq!(
                q.clone().aggregate(Aggregation::Min)?,
                want.iter()
                    .min_by_key(|p| p.value.as_i64().unwrap())
                    .cloned()
            );
        }
        let mut windows = BTreeMap::new();
        for p in &want {
            let origin = range.start + ((p.timestamp - range.start) / 3) * 3;
            windows.insert(origin, p.value.clone());
        }
        assert_eq!(
            q.downsample(3, Aggregation::Last)?,
            windows
                .into_iter()
                .map(|(t, v)| DataPoint::new(t, v))
                .collect::<Vec<_>>()
        );
        Ok(())
    }
}

fn open(root: Option<&Path>, model: &Reference) -> Result<(Arc<ChunkStorage>, Database)> {
    let mut config = Config::new()
        .with_current_time_override_for_tests(model.now)
        .with_retention_future_skew(Duration::from_secs(model.skew as u64))
        .with_max_active_partition_heads_per_series(2)
        .with_memory_budget(4 * 1024 * 1024)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_retention(Duration::from_secs(KEEP as u64))
        .with_chunk_points(3)
        .with_partition_duration(Duration::from_secs(5));
    if let Some(path) = root {
        config = config.with_data_path(path);
    }
    let storage = super::super::bootstrap::open(config, false)?;
    let db = Database::from_storage(Arc::clone(&storage));
    Ok((storage, db))
}

fn history(ops: &[Op]) -> Result<u64> {
    let mut compactions = 0;
    for skew in [0, SKEW] {
        run_history(ops, None, skew)?;
        let dir = TempDir::new()?;
        compactions += run_history(ops, Some(dir.path()), skew)?;
    }
    Ok(compactions)
}

fn run_history(ops: &[Op], root: Option<&Path>, skew: i64) -> Result<u64> {
    let mut model = Reference {
        skew,
        ..Reference::default()
    };
    let mut last = Vec::new();
    let mut compactions = 0;
    let (mut storage, mut db) = open(root, &model)?;
    for (step, op) in ops.iter().enumerate() {
        match op {
            Op::Write(rows) => {
                model.write(&db, rows, WriteKind::Insert)?;
                last.clone_from(rows);
            }
            Op::Upsert(rows) => model.write(&db, rows, WriteKind::Upsert)?,
            Op::Replace(rows) => model.write(&db, rows, WriteKind::Replace)?,
            Op::Retry if !last.is_empty() => model.write(&db, &last, WriteKind::Insert)?,
            Op::Retry => {}
            &Op::Delete { east, age, width } => {
                model.delete(&db, east, model.range(age, width), false)?
            }
            &Op::Mask { east, age, width } => {
                model.delete(&db, east, model.range(age, width), true)?
            }
            &Op::Read {
                key,
                age,
                width,
                offset,
            } => model.check_range(&db, key, model.range(age, width), usize::from(offset))?,
            &Op::Advance(seconds) => {
                model.now += i64::from(seconds);
                for row in &mut last {
                    row.age = row.age.saturating_add(i16::from(seconds));
                }
                storage.set_current_time_override(model.now);
                storage.sweep_expired_persisted_segments()?;
            }
            Op::Flush => db.flush()?,
            // An in-memory database has no segments or restart boundary.
            // Exercise the explicit cleanup path at these steps instead.
            Op::Compact | Op::Reopen { .. } if root.is_none() => db.sync()?,
            Op::Compact => {
                db.flush()?;
                let before = db.stats().compactions;
                storage.compact_until_settled()?;
                storage.sync_persisted_segments_from_disk_if_dirty()?;
                compactions += db.stats().compactions - before;
            }
            Op::Reopen { checkpoint } => {
                if *checkpoint {
                    db.close()?;
                } else {
                    storage.stop_workers_and_release()?;
                }
                (storage, db) = open(root, &model)?;
            }
        }
        model.check_all(&db, step)?;
        assert_engine_memory_usage_reconciled(&storage);
    }
    db.close()?;
    if root.is_some() {
        let (_engine, reopened) = open(root, &model)?;
        model.check_all(&reopened, ops.len())?;
        reopened.close()?;
    }
    Ok(compactions)
}

fn runner_config() -> RunnerConfig {
    RunnerConfig {
        cases: std::env::var("TSINK_MODEL_CASES").map_or(24, |n| n.parse().unwrap()),
        rng_seed: RngSeed::Fixed(
            std::env::var("TSINK_MODEL_SEED").map_or(0x5eed_2026, |n| n.parse().unwrap()),
        ),
        max_shrink_iters: 1024,
        failure_persistence: None,
        ..RunnerConfig::default()
    }
}

proptest! {
    #![proptest_config(runner_config())]
    #[test]
    fn generated_histories_match_the_reference(ops in proptest::collection::vec(operation(),1..46)) {
        history(&ops).unwrap();
    }
}

#[test]
fn deleting_a_future_sample_after_maintenance_restores_the_prior_window() {
    let write = |key, age| {
        Op::Write(vec![Sample {
            key,
            age,
            value: 1,
            reversed: false,
        }])
    };
    history(&[
        write(1, 0),
        Op::Flush,
        write(2, -18),
        Op::Flush,
        Op::Reopen { checkpoint: true },
        Op::Delete {
            east: true,
            age: -18,
            width: 1,
        },
        Op::Read {
            key: 1,
            age: 0,
            width: 1,
            offset: 0,
        },
        Op::Reopen { checkpoint: false },
    ])
    .unwrap();
}

#[test]
fn overlapping_compactions_match_the_reference() {
    let mut ops = vec![];
    for i in 0..8 {
        ops.push(Op::Write(
            (0..SERIES)
                .map(|key| Sample {
                    key,
                    age: (i * 3) % 7,
                    value: i as i8,
                    reversed: i % 2 == 0,
                })
                .collect(),
        ));
        ops.push(Op::Retry);
        ops.push(Op::Flush);
    }
    ops.extend([
        Op::Delete {
            east: true,
            age: 4,
            width: 4,
        },
        Op::Compact,
        Op::Reopen { checkpoint: false },
        Op::Read {
            key: 3,
            age: 18,
            width: 20,
            offset: 1,
        },
        Op::Advance(13),
        Op::Compact,
        Op::Reopen { checkpoint: true },
    ]);
    assert!(history(&ops).unwrap() >= 2);
}

// A registry checkpoint can outlive the final segment of a series.
// An incremental checkpoint alone cannot remove that old ID binding.
#[test]
fn expired_key_recreated_then_replayed_uses_one_binding() {
    let write = |age| {
        Op::Write(vec![Sample {
            key: 3,
            age,
            value: 0,
            reversed: false,
        }])
    };
    history(&[
        write(11),
        Op::Advance(6),
        Op::Reopen { checkpoint: true },
        write(0),
        Op::Reopen { checkpoint: false },
    ])
    .unwrap();
}
