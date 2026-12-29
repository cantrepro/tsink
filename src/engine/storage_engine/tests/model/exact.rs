//! Small discrete clock. Track each permanently excluded second separately,
//! independently of the engine's interval merging and visibility summaries.
use super::*;

const KEYS: u8 = 5;
type Bits = (i64, u64);

#[derive(Clone, Copy, Debug)]
enum Edit {
    Append,
    Replace,
    Delete,
    Mask,
}

#[derive(Clone, Debug)]
enum Step {
    Change(Edit, u8, i64, i64, u64),
    Advance(i64),
    Flush,
    Compact,
    Reopen(bool),
}

fn step() -> impl Strategy<Value = Step> {
    let edit = prop_oneof![3 => Just(Edit::Append), 3 => Just(Edit::Replace),
        2 => Just(Edit::Delete), 2 => Just(Edit::Mask)];
    let bits = prop_oneof![
        Just(0),
        Just((-0.0f64).to_bits()),
        Just(0x7ff8_0000_0000_0042),
        any::<u64>()
    ];
    prop_oneof![
        12 => (edit, 0..KEYS, 0..=KEEP+2, 1..=8i64, bits)
            .prop_map(|(op, key, age, width, value)| Step::Change(op, key, age, width, value)),
        2 => (1..=12i64).prop_map(Step::Advance),
        2 => Just(Step::Flush),
        1 => Just(Step::Compact),
        2 => any::<bool>().prop_map(Step::Reopen),
    ]
}

#[derive(Default)]
struct KeyState {
    points: Vec<Bits>,
    excluded: BTreeSet<i64>,
}

impl KeyState {
    fn change(
        &mut self,
        db: &Database,
        key: &MetricSeries,
        op: Edit,
        range: Range<i64>,
        bits: u64,
        cutoff: i64,
    ) -> Result<()> {
        let matched = self.points.iter().any(|(t, _)| range.contains(t));
        let mut added = vec![];
        let result = match op {
            Edit::Delete => db.delete_exact(key, range.clone()).map(Some),
            Edit::Mask => {
                let result = db.mask_exact(key, range.clone());
                if self.points.is_empty() && self.excluded.is_empty() {
                    assert!(
                        matches!(result, Err(TsinkError::SeriesNotFound)),
                        "{result:?}"
                    );
                    return Ok(());
                }
                let changed = result?;
                let before = self.excluded.len();
                self.excluded.extend(range);
                assert_eq!(changed.matched_series, 1);
                assert_eq!(
                    changed.tombstones_applied,
                    u64::from(self.excluded.len() > before)
                );
                self.points.retain(|(t, _)| !self.excluded.contains(t));
                return Ok(());
            }
            Edit::Append => {
                added.push((range.start, bits));
                db.insert_labeled(&key.name, key.labels(), range.start, f64::from_bits(bits))
                    .map(|_| None)
            }
            Edit::Replace => {
                // Coincident values, exact retries and a possibly masked last point.
                added.extend([
                    (range.start, bits),
                    (range.start, bits),
                    (range.end - 1, bits ^ 1),
                ]);
                let points = added
                    .iter()
                    .map(|&(t, v)| DataPoint::new(t, f64::from_bits(v)))
                    .collect::<Vec<_>>();
                db.replace_exact_range(key, range.clone(), &points)
                    .map(Some)
            }
        };
        if added.iter().any(|(t, _)| self.excluded.contains(t)) {
            assert!(
                matches!(result, Err(TsinkError::RangeMasked { .. })),
                "{result:?}"
            );
            return Ok(());
        }
        if added.iter().any(|(t, _)| *t < cutoff) {
            assert!(
                matches!(result, Err(TsinkError::OutOfRetention { .. })),
                "{result:?}"
            );
            return Ok(());
        }
        if let Some(changed) = result? {
            assert_eq!(changed.matched_series, u64::from(matched));
            assert_eq!(changed.tombstones_applied, u64::from(matched));
            self.points.retain(|(ts, _)| !range.contains(ts));
        }
        self.points.extend(added);
        self.points.sort_unstable_by(|(t, x), (u, y)| {
            t.cmp(u)
                .then_with(|| f64::from_bits(*x).total_cmp(&f64::from_bits(*y)))
        });
        self.points.dedup();
        Ok(())
    }

    fn intervals(&self) -> Vec<Range<i64>> {
        let mut ranges: Vec<Range<i64>> = Vec::new();
        for &ts in &self.excluded {
            match ranges.last_mut() {
                Some(r) if r.end == ts => r.end += 1,
                _ => ranges.push(ts..ts + 1),
            }
        }
        ranges
    }
}

fn as_bits(points: Vec<DataPoint>) -> Vec<Bits> {
    points
        .into_iter()
        .map(|p| {
            let Value::F64(v) = p.value else {
                panic!("wrong family")
            };
            (p.timestamp, v.to_bits())
        })
        .collect()
}

fn compare(
    db: &Database,
    state: &BTreeMap<MetricSeries, KeyState>,
    now: i64,
    index: usize,
) -> Result<()> {
    let mut membership = now - KEEP..now - 4;
    let mut output = now - 4..now + 10;
    if index % 2 == 1 {
        std::mem::swap(&mut membership, &mut output);
    }
    let mut expected = Vec::new();
    for (key, data) in state {
        assert_eq!(
            db.masked_ranges(key)?,
            data.intervals(),
            "masks at {index}, {key:?}"
        );
        let points = db.query(&key.name).labels(key.labels()).collect()?;
        assert_eq!(as_bits(points), data.points, "values at {index}, {key:?}");
        if data.points.iter().any(|(t, _)| membership.contains(t)) {
            let selected = data
                .points
                .iter()
                .copied()
                .filter(|(t, _)| output.contains(t))
                .collect::<Vec<_>>();
            expected.push((key.clone(), selected));
        }
    }
    let selection = SeriesSelection::new().with_range(membership);
    let got = db
        .read_selection(&selection, output)?
        .into_iter()
        .map(|row| (row.series, as_bits(row.points)))
        .collect::<Vec<_>>();
    assert_eq!(got, expected, "selection at {index}");
    Ok(())
}

fn run(steps: &[Step], path: Option<&Path>) -> Result<()> {
    let mut now = 100;
    let mut state = (0..KEYS)
        .map(|i| (series(i), KeyState::default()))
        .collect::<BTreeMap<_, _>>();
    let start = |now| {
        let mut cfg = Config::new()
            .with_current_time_override_for_tests(now)
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_memory_budget(4 << 20)
            .with_cardinality_limit(KEYS.into())
            .with_chunk_points(3)
            .with_retention(Duration::from_secs(KEEP as u64));
        if let Some(path) = path {
            cfg = cfg.with_data_path(path);
        }
        let storage = super::super::super::bootstrap::open(cfg, false)?;
        let db = Database::from_storage(storage.clone());
        Ok::<_, TsinkError>((storage, db))
    };
    let (mut storage, mut db) = start(now)?;
    for (i, step) in steps
        .iter()
        .chain([&Step::Flush, &Step::Reopen(true)])
        .enumerate()
    {
        match *step {
            Step::Change(kind, k, age, width, bits) => {
                let (name, mut labels) = raw_series(k);
                labels.reverse();
                let key = MetricSeries::new(name, labels);
                let data = state.get_mut(&key).unwrap();
                data.change(
                    &db,
                    &key,
                    kind,
                    now - age..now - age + width,
                    bits,
                    now - KEEP,
                )?;
            }
            Step::Advance(seconds) => {
                now += seconds;
                storage.set_current_time_override(now);
                for data in state.values_mut() {
                    data.points.retain(|(t, _)| *t >= now - KEEP);
                }
            }
            Step::Reopen(checkpoint) if path.is_some() => {
                if checkpoint {
                    db.close()?;
                } else {
                    storage.stop_workers_and_release()?;
                }
                (storage, db) = start(now)?;
            }
            _ => {
                db.flush()?;
                if path.is_some() && matches!(step, Step::Compact) {
                    storage.compact_until_settled()?;
                    storage.sync_persisted_segments_from_disk_if_dirty()?;
                }
                assert_eq!(
                    db.stats().series,
                    state
                        .values()
                        .filter(|s| !s.points.is_empty() || !s.excluded.is_empty())
                        .count(),
                    "slots at {i}"
                );
            }
        }
        compare(&db, &state, now, i)?;
        assert_engine_memory_usage_reconciled(&storage);
    }
    db.close()
}

proptest! {
    #![proptest_config(runner_config())]
    #[test]
    fn exact_histories_preserve_float_bits_masks_and_membership(steps in proptest::collection::vec(step(),1..50)) {
        run(&steps, None).unwrap();
        let dir = TempDir::new().unwrap();
        run(&steps, Some(dir.path())).unwrap();
    }
}
