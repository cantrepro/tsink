//! Streaming reductions over a single series.
mod float_sum;

use crate::query_memory::{QueryBudget, ReadCharge};
use crate::{Aggregation, DataPoint, Result, TsinkError, Value};
use float_sum::FloatSum;

fn aggregation_name(aggregation: Aggregation) -> &'static str {
    match aggregation {
        Aggregation::Sum => "sum",
        Aggregation::Min => "min",
        Aggregation::Max => "max",
        Aggregation::Mean => "mean",
        Aggregation::First => "first",
        Aggregation::Last => "last",
        Aggregation::Count => "count",
        Aggregation::Median => "median",
        Aggregation::Range => "range",
        Aggregation::Variance => "variance",
        Aggregation::StdDev => "stddev",
    }
}

fn unsupported(op: Aggregation, value: &Value) -> TsinkError {
    TsinkError::UnsupportedAggregation {
        aggregation: aggregation_name(op).into(),
        value_type: match value {
            Value::I64(_) | Value::U64(_) => {
                format!("{} (cannot be represented exactly as f64)", value.kind())
            }
            _ => value.kind().into(),
        },
    }
}

fn overflow(op: Aggregation) -> TsinkError {
    TsinkError::AggregationOverflow { aggregation: op }
}

/// Cast toward zero first. All integer inputs lie strictly within the i128
/// range, so even a saturating float conversion produces the right ordering.
/// If the integral parts agree, check the fraction and the sign of zero.
fn cmp_f64_with_i128(value: f64, integer: i128) -> std::cmp::Ordering {
    (value as i128)
        .cmp(&integer)
        .then_with(|| value.total_cmp(&(integer as f64)))
}
fn value_cmp(lhs: &Value, rhs: &Value) -> Result<std::cmp::Ordering> {
    match (lhs, rhs) {
        (Value::F64(a), Value::F64(b)) => Ok(a.total_cmp(b)),
        (Value::F64(a), Value::I64(b)) => Ok(cmp_f64_with_i128(*a, *b as i128)),
        (Value::F64(a), Value::U64(b)) => Ok(cmp_f64_with_i128(*a, *b as i128)),
        (Value::I64(a), Value::F64(b)) => Ok(cmp_f64_with_i128(*b, *a as i128).reverse()),
        (Value::I64(a), Value::I64(b)) => Ok(a.cmp(b)),
        (Value::I64(a), Value::U64(b)) => Ok((*a as i128).cmp(&(*b as i128))),
        (Value::U64(a), Value::F64(b)) => Ok(cmp_f64_with_i128(*b, *a as i128).reverse()),
        (Value::U64(a), Value::I64(b)) => Ok((*a as i128).cmp(&(*b as i128))),
        (Value::U64(a), Value::U64(b)) => Ok(a.cmp(b)),
        (Value::Bool(a), Value::Bool(b)) => Ok(a.cmp(b)),
        (Value::Bytes(_) | Value::String(_), Value::Bytes(_) | Value::String(_)) => {
            Ok(lhs.storage_cmp(rhs))
        }
        _ => Err(TsinkError::ValueTypeMismatch {
            expected: lhs.kind().to_string(),
            actual: rhs.kind().to_string(),
        }),
    }
}

enum Total {
    Signed(i128),
    Unsigned(u128),
    Float(FloatSum),
}

impl Total {
    fn add(total: &mut Option<Self>, value: Value, count: u64) -> Result<()> {
        let too_large = || overflow(Aggregation::Sum);
        match (total.as_mut(), value) {
            (None, Value::I64(n)) => *total = Some(Self::Signed(i128::from(n))),
            (None, Value::U64(n)) => *total = Some(Self::Unsigned(u128::from(n))),
            (None, Value::F64(n)) => {
                let mut sum = FloatSum::default();
                sum.add(n, count);
                *total = Some(Self::Float(sum));
            }
            (Some(Self::Signed(sum)), Value::I64(n)) => {
                *sum = sum.checked_add(i128::from(n)).ok_or_else(too_large)?
            }
            (Some(Self::Unsigned(sum)), Value::U64(n)) => {
                *sum = sum.checked_add(u128::from(n)).ok_or_else(too_large)?
            }
            (Some(Self::Float(sum)), Value::F64(n)) => sum.add(n, count),
            (_, other) => return Err(unsupported(Aggregation::Sum, &other)),
        }
        Ok(())
    }

    fn finish(self) -> Result<Value> {
        let too_large = |_| overflow(Aggregation::Sum);
        match self {
            Self::Signed(sum) => i64::try_from(sum).map(Value::I64).map_err(too_large),
            Self::Unsigned(sum) => u64::try_from(sum).map(Value::U64).map_err(too_large),
            Self::Float(sum) => Ok(Value::F64(sum.finish(1))),
        }
    }
}

fn spread(lo: Value, hi: Value) -> Result<Value> {
    match (lo, hi) {
        (Value::I64(a), Value::I64(b)) => b
            .checked_sub(a)
            .map(Value::I64)
            .ok_or_else(|| overflow(Aggregation::Range)),
        (Value::U64(a), Value::U64(b)) => b
            .checked_sub(a)
            .map(Value::U64)
            .ok_or_else(|| overflow(Aggregation::Range)),
        (Value::I64(a), Value::U64(b)) => Ok(Value::F64((i128::from(b) - i128::from(a)) as f64)),
        (Value::U64(a), Value::I64(b)) => Ok(Value::F64((i128::from(b) - i128::from(a)) as f64)),
        (a, b) => {
            let number = |v: &Value| v.as_f64().ok_or_else(|| unsupported(Aggregation::Range, v));
            Ok(Value::F64(number(&b)? - number(&a)?))
        }
    }
}

/// Carry the rounding error of each addition into the next update.
#[derive(Default)]
struct CompensatedSum {
    sum: f64,
    residual: f64,
}

impl CompensatedSum {
    fn add(&mut self, x: f64) {
        let increment = x + self.residual;
        let next = self.sum + increment;
        self.residual = if self.sum.abs() >= increment.abs() {
            (self.sum - next) + increment
        } else {
            (increment - next) + self.sum
        };
        self.sum = next;
    }

    fn rescale(&mut self, factor: f64) {
        self.sum *= factor;
        self.residual *= factor;
    }
}

/// Welford's running mean and sum of squared deviations in scaled units.
/// A power of two keeps small differences between adjacent counters intact.
struct Moments {
    scale: f64,
    mean: CompensatedSum,
    m2: CompensatedSum,
}

impl Moments {
    fn add(&mut self, x: f64, count: u64) {
        if !x.is_finite() {
            self.m2.sum = f64::NAN;
            return;
        }

        // Keep only the exponent. The scale starts at the smallest normal
        // power of two so even subnormal samples can be squared safely.
        let unit = f64::from_bits(x.to_bits() & f64::INFINITY.to_bits());
        if unit > self.scale {
            let ratio = self.scale / unit;
            self.mean.rescale(ratio);
            self.m2.rescale(ratio * ratio);
            self.scale = unit;
        }

        let delta = (x / self.scale - self.mean.sum) - self.mean.residual;
        let step = delta / count as f64;
        // Form x - new_mean before rounding the mean, which can lose the
        // entire step for adjacent large counters.
        self.m2.add(delta * (delta - step));
        self.mean.add(step);
    }

    fn finish(self, op: Aggregation, count: u64) -> f64 {
        // Every scaled magnitude is below 2. Bound the population variance
        // by its largest possible squared sample so roundoff at f64::MAX
        // cannot turn a finite standard deviation into infinity.
        let bound = 2.0_f64.next_down();
        let m2 = self.m2.sum + self.m2.residual;
        let variance = (m2 / count as f64).clamp(0.0, bound * bound);
        // Restore units last. Neither the unscaled variance nor the square
        // of the scale has to fit when the requested result fits.
        match op {
            Aggregation::StdDev => variance.sqrt() * self.scale,
            _ => variance * self.scale * self.scale,
        }
    }
}

enum State {
    Count,
    Sum(Option<Total>),
    Mean(FloatSum),
    Pick(Option<DataPoint>),
    Range(Option<(Value, Value)>),
    Moments(Moments),
    Median {
        values: Vec<f64>,
        charge: ReadCharge,
    },
}

/// One accumulator per nonempty window. Only an exact median needs a buffer
/// proportional to the number of samples in the window.
struct Reducer {
    op: Aggregation,
    state: State,
    last: Option<i64>,
    count: u64,
}

impl Reducer {
    fn new(op: Aggregation, budget: &QueryBudget) -> Self {
        use Aggregation::*;
        let state = match op {
            Count => State::Count,
            First | Last | Min | Max => State::Pick(None),
            Sum => State::Sum(None),
            Range => State::Range(None),
            Mean => State::Mean(FloatSum::default()),
            Variance | StdDev => State::Moments(Moments {
                scale: f64::MIN_POSITIVE,
                mean: CompensatedSum::default(),
                m2: CompensatedSum::default(),
            }),
            Median => State::Median {
                values: Vec::new(),
                charge: budget.charge(),
            },
        };
        Self {
            op,
            state,
            last: None,
            count: 0,
        }
    }

    fn push(&mut self, point: DataPoint) -> Result<()> {
        use Aggregation::*;
        self.last = Some(point.timestamp);
        if !matches!(self.op, First | Last) && matches!(point.value, Value::F64(f) if f.is_nan()) {
            return Ok(());
        }
        self.count = self.count.checked_add(1).ok_or_else(|| overflow(Count))?;
        let op = self.op;
        let number = |v: &Value| v.as_f64().ok_or_else(|| unsupported(op, v));
        match &mut self.state {
            State::Count => {}
            State::Sum(sum) => Total::add(sum, point.value, self.count)?,
            State::Mean(sum) => sum.add(number(&point.value)?, self.count),
            State::Pick(best) => {
                let replace = match (op, best.as_ref()) {
                    (_, None) | (Last, _) => true,
                    (Min, Some(previous)) => value_cmp(&point.value, &previous.value)?.is_lt(),
                    (Max, Some(previous)) => value_cmp(&point.value, &previous.value)?.is_gt(),
                    _ => false,
                };
                if replace {
                    *best = Some(point);
                }
            }
            State::Range(bounds) => {
                if !matches!(point.value, Value::I64(_) | Value::U64(_) | Value::F64(_)) {
                    return Err(unsupported(op, &point.value));
                }
                if let Some((lo, hi)) = bounds {
                    if value_cmp(&point.value, lo)?.is_lt() {
                        *lo = point.value;
                    } else if value_cmp(&point.value, hi)?.is_gt() {
                        *hi = point.value;
                    }
                } else {
                    *bounds = Some((point.value.clone(), point.value));
                }
            }
            State::Median { values, charge } => {
                let value = number(&point.value)?;
                if charge.enabled() && values.len() == values.capacity() {
                    charge.resize(
                        values
                            .len()
                            .saturating_mul(2)
                            .max(4)
                            .saturating_mul(size_of::<f64>()),
                    )?;
                }
                values.push(value);
            }
            State::Moments(moments) => moments.add(number(&point.value)?, self.count),
        }
        Ok(())
    }

    fn finish(self, window_start: Option<i64>) -> Result<Option<DataPoint>> {
        let Some(last) = self.last else {
            return Ok(None);
        };
        if self.count == 0 && self.op != Aggregation::Count {
            return Ok(None);
        }
        let value = match self.state {
            State::Count => Value::U64(self.count),
            State::Pick(point) => {
                return Ok(point.map(|mut p| {
                    p.timestamp = window_start.unwrap_or(p.timestamp);
                    p
                }))
            }
            State::Sum(Some(total)) => total.finish()?,
            State::Range(Some((lo, hi))) => spread(lo, hi)?,
            State::Sum(None) | State::Range(None) => return Ok(None),
            State::Mean(sum) => Value::F64(sum.finish(self.count)),
            State::Moments(moments) => Value::F64(moments.finish(self.op, self.count)),
            State::Median { mut values, .. } => {
                let middle = values.len() / 2;
                let even = values.len() % 2 == 0;
                let (left, upper, _) = values.select_nth_unstable_by(middle, f64::total_cmp);
                let median = if even {
                    left.iter()
                        .copied()
                        .max_by(f64::total_cmp)
                        .map_or(*upper, |lower| lower.midpoint(*upper))
                } else {
                    *upper
                };
                Value::F64(median)
            }
        };
        Ok(Some(DataPoint::new(window_start.unwrap_or(last), value)))
    }
}

/// Input is sorted and restricted to the validated query interval. Compute
/// bucket offsets in i128 to cover windows spanning both ends of i64.
pub(crate) fn aggregate(
    points: impl Iterator<Item = Result<DataPoint>>,
    op: Aggregation,
    opts: &crate::QueryOptions,
    budget: &QueryBudget,
) -> Result<Vec<DataPoint>> {
    let mut charge = budget.charge();
    let mut output = Vec::new();
    let mut skip = opts.offset;
    let origin = if opts.start == i64::MIN {
        0
    } else {
        i128::from(opts.start)
    };
    let mut window_start = None;
    let mut reducer = Reducer::new(op, budget);
    let mut emit = |point: Option<DataPoint>| -> Result<bool> {
        if let Some(point) = point {
            if skip > 0 {
                skip -= 1;
            } else {
                charge.push(&mut output, point)?;
            }
        }
        Ok(Some(output.len()) == opts.limit)
    };
    for point in points {
        let point = point?;
        if let Some(window) = opts.downsample {
            let width = i128::from(window.interval);
            let offset = (i128::from(point.timestamp) - origin).div_euclid(width);
            // A bucket starts at or before its point. Only the first one
            // can cross the lower storage boundary. Clip just its label.
            let start = origin + offset * width;
            let bucket = start.max(i128::from(i64::MIN + 1)) as i64;
            if window_start.is_some_and(|previous| bucket != previous) {
                if emit(reducer.finish(window_start)?)? {
                    return Ok(output);
                }
                reducer = Reducer::new(op, budget);
            }
            window_start = Some(bucket);
        }
        reducer.push(point)?;
    }
    emit(reducer.finish(window_start)?)?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::Reducer;
    fn aggregate_bucket(
        points: &[DataPoint],
        op: Aggregation,
        start: i64,
    ) -> crate::Result<Option<DataPoint>> {
        let mut reducer = Reducer::new(op, &Default::default());
        for p in points {
            reducer.push(p.clone())?;
        }
        reducer.finish(Some(start))
    }
    fn aggregate_series(points: &[DataPoint], op: Aggregation) -> crate::Result<Option<DataPoint>> {
        let mut reducer = Reducer::new(op, &Default::default());
        for p in points {
            reducer.push(p.clone())?;
        }
        reducer.finish(None)
    }

    use crate::{Aggregation, DataPoint, TsinkError, Value};

    #[test]
    fn median_does_not_grow_the_buffer_for_skipped_nans() -> crate::Result<()> {
        // Exactly enough for 32 values. The scratch buffer is gone
        // before the single result is added to the output vector.
        let budget = crate::query_memory::QueryBudget::new(32 * size_of::<f64>());
        let reduce = |last| {
            let points = (0..32)
                .map(|i| Ok(DataPoint::new(i, i as f64)))
                .chain([Ok(DataPoint::new(32, last))]);
            super::aggregate(
                points,
                Aggregation::Median,
                &crate::QueryOptions::new(0, 33),
                &budget,
            )
        };
        assert_eq!(reduce(f64::NAN)?, [DataPoint::new(32, 15.5)]);
        assert_eq!(budget.used(), 0);
        assert!(matches!(
            reduce(32.0),
            Err(TsinkError::QueryMemoryBudgetExceeded { .. })
        ));
        assert_eq!(budget.used(), 0);
        Ok(())
    }

    #[test]
    fn mixed_i64_u64_min_max_use_integer_order_for_large_values() {
        let larger = i64::MAX;
        let smaller = (i64::MAX as u64).saturating_sub(1);

        let min_points = vec![
            DataPoint::new(1, Value::I64(larger)),
            DataPoint::new(2, Value::U64(smaller)),
        ];
        let min = aggregate_series(&min_points, Aggregation::Min)
            .unwrap()
            .unwrap();
        assert_eq!(min.value, Value::U64(smaller));

        let max_points = vec![
            DataPoint::new(1, Value::U64(smaller)),
            DataPoint::new(2, Value::I64(larger)),
        ];
        let max = aggregate_series(&max_points, Aggregation::Max)
            .unwrap()
            .unwrap();
        assert_eq!(max.value, Value::I64(larger));
    }

    #[test]
    fn mixed_i64_u64_range_preserves_unit_difference_at_high_values() {
        let points = vec![
            DataPoint::new(1, Value::I64(i64::MAX - 1)),
            DataPoint::new(2, Value::U64(i64::MAX as u64)),
        ];

        let range = aggregate_series(&points, Aggregation::Range)
            .unwrap()
            .unwrap();
        assert_eq!(range.value, Value::F64(1.0));
    }

    #[test]
    fn mixed_i64_f64_min_max_preserve_order_for_large_values() {
        let larger_f64 = i64::MAX as f64;
        let smaller_i64 = i64::MAX - 1;

        let min_points = vec![
            DataPoint::new(1, Value::F64(larger_f64)),
            DataPoint::new(2, Value::I64(smaller_i64)),
        ];
        let min = aggregate_series(&min_points, Aggregation::Min)
            .unwrap()
            .unwrap();
        assert_eq!(min.value, Value::I64(smaller_i64));

        let max_points = vec![
            DataPoint::new(1, Value::I64(smaller_i64)),
            DataPoint::new(2, Value::F64(larger_f64)),
        ];
        let max = aggregate_series(&max_points, Aggregation::Max)
            .unwrap()
            .unwrap();
        assert_eq!(max.value, Value::F64(larger_f64));
    }

    #[test]
    fn mixed_u64_f64_min_max_preserve_order_for_large_values() {
        let larger_f64 = u64::MAX as f64;
        let smaller_u64 = u64::MAX - 1;

        let min_points = vec![
            DataPoint::new(1, Value::F64(larger_f64)),
            DataPoint::new(2, Value::U64(smaller_u64)),
        ];
        let min = aggregate_series(&min_points, Aggregation::Min)
            .unwrap()
            .unwrap();
        assert_eq!(min.value, Value::U64(smaller_u64));

        let max_points = vec![
            DataPoint::new(1, Value::U64(smaller_u64)),
            DataPoint::new(2, Value::F64(larger_f64)),
        ];
        let max = aggregate_series(&max_points, Aggregation::Max)
            .unwrap()
            .unwrap();
        assert_eq!(max.value, Value::F64(larger_f64));
    }

    #[test]
    fn variance_rejects_non_representable_large_integers() {
        let points = vec![
            DataPoint::new(1, Value::I64(i64::MAX - 1)),
            DataPoint::new(2, Value::I64(i64::MAX)),
        ];

        let err = aggregate_series(&points, Aggregation::Variance).unwrap_err();
        assert!(matches!(err, TsinkError::UnsupportedAggregation { .. }));
        assert!(err
            .to_string()
            .contains("cannot be represented exactly as f64"));
    }

    #[test]
    fn all_nan_numeric_aggregations_return_none_for_series() {
        let points = vec![
            DataPoint::new(1, Value::F64(f64::NAN)),
            DataPoint::new(2, Value::F64(f64::NAN)),
        ];

        for aggregation in [
            Aggregation::Sum,
            Aggregation::Mean,
            Aggregation::Min,
            Aggregation::Max,
            Aggregation::Median,
            Aggregation::Range,
            Aggregation::Variance,
            Aggregation::StdDev,
        ] {
            assert!(aggregate_series(&points, aggregation).unwrap().is_none());
        }
    }

    #[test]
    fn all_nan_numeric_aggregations_return_none_for_bucket() {
        let points = vec![
            DataPoint::new(1, Value::F64(f64::NAN)),
            DataPoint::new(2, Value::F64(f64::NAN)),
        ];

        for aggregation in [
            Aggregation::Sum,
            Aggregation::Mean,
            Aggregation::Min,
            Aggregation::Max,
            Aggregation::Median,
            Aggregation::Range,
            Aggregation::Variance,
            Aggregation::StdDev,
        ] {
            assert!(aggregate_bucket(&points, aggregation, 1_000)
                .unwrap()
                .is_none());
        }
    }
}
