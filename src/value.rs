//! Typed series values.

use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::fmt;

fn f64_eq(lhs: f64, rhs: f64) -> bool {
    lhs == rhs || (lhs.is_nan() && rhs.is_nan())
}

fn f64_slice_eq(lhs: &[f64], rhs: &[f64]) -> bool {
    lhs.len() == rhs.len()
        && lhs
            .iter()
            .zip(rhs)
            .all(|(left, right)| f64_eq(*left, *right))
}

/// Count representation for a native histogram sample.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum HistogramCount {
    /// Whole observations, preserved as an unsigned integer.
    Int(u64),
    /// Fractional or weighted observations.
    Float(f64),
}

impl PartialEq for HistogramCount {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Int(lhs), Self::Int(rhs)) => lhs == rhs,
            (Self::Float(lhs), Self::Float(rhs)) => f64_eq(*lhs, *rhs),
            _ => false,
        }
    }
}

impl Eq for HistogramCount {}

impl HistogramCount {
    /// Convert either representation to a float. Large integers can lose precision.
    pub fn as_f64(&self) -> f64 {
        match self {
            Self::Int(value) => *value as f64,
            Self::Float(value) => *value,
        }
    }
}

/// Sparse bucket span used by native histogram payloads.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct HistogramBucketSpan {
    /// First bucket index, or the gap after the preceding span.
    pub offset: i32,
    /// Number of consecutive buckets represented by this span.
    pub length: u32,
}

/// Reset hint attached to a native histogram sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum HistogramResetHint {
    /// The producer did not specify whether the counter reset.
    Unknown,
    /// The counter reset since the previous observation.
    Yes,
    /// The counter continued from the previous observation.
    No,
    /// This histogram is a gauge and can decrease without a reset.
    Gauge,
}

/// A histogram stored as one sample. The caller supplies the schema and
/// bucket arrays. tsink preserves them without rebucketing or inferring resets.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeHistogram {
    /// Total number or weight of observations, if known.
    pub count: Option<HistogramCount>,
    /// Sum of observed values.
    pub sum: f64,
    /// Producer's identifier for the bucket layout.
    pub schema: i32,
    /// Absolute threshold of the bucket around zero.
    pub zero_threshold: f64,
    /// Observations assigned to the zero bucket, if known.
    pub zero_count: Option<HistogramCount>,
    /// Runs of populated negative buckets.
    pub negative_spans: Vec<HistogramBucketSpan>,
    /// Successive differences of integer counts on the negative side.
    pub negative_deltas: Vec<i64>,
    /// Absolute floating-point counts on the negative side.
    pub negative_counts: Vec<f64>,
    /// Runs of populated positive buckets.
    pub positive_spans: Vec<HistogramBucketSpan>,
    /// Successive differences of integer counts on the positive side.
    pub positive_deltas: Vec<i64>,
    /// Absolute floating-point counts on the positive side.
    pub positive_counts: Vec<f64>,
    /// Producer's interpretation of changes from the preceding sample.
    pub reset_hint: HistogramResetHint,
    /// Explicit bucket boundaries for custom layouts.
    pub custom_values: Vec<f64>,
}

impl PartialEq for NativeHistogram {
    fn eq(&self, other: &Self) -> bool {
        self.count == other.count
            && f64_eq(self.sum, other.sum)
            && self.schema == other.schema
            && f64_eq(self.zero_threshold, other.zero_threshold)
            && self.zero_count == other.zero_count
            && self.negative_spans == other.negative_spans
            && self.negative_deltas == other.negative_deltas
            && f64_slice_eq(&self.negative_counts, &other.negative_counts)
            && self.positive_spans == other.positive_spans
            && self.positive_deltas == other.positive_deltas
            && f64_slice_eq(&self.positive_counts, &other.positive_counts)
            && self.reset_hint == other.reset_hint
            && f64_slice_eq(&self.custom_values, &other.custom_values)
    }
}

impl Eq for NativeHistogram {}

/// A sample's typed payload. A series keeps one value family. Binary and
/// UTF-8 values share a family and retain their distinct tags.
///
/// Equality treats all NaNs as equal and both signs of zero as equal.
/// Storage preserves their bits and collapses only bit-identical retries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Value {
    /// An IEEE 754 double, including signed zeros, infinities and NaNs.
    F64(f64),
    /// A signed integer stored without conversion to floating point.
    I64(i64),
    /// An unsigned integer spanning the full `u64` range.
    U64(u64),
    /// A two-state signal.
    Bool(bool),
    /// An arbitrary sequence of bytes.
    Bytes(Vec<u8>),
    /// UTF-8 text, including the empty string.
    String(String),
    /// A complete distribution recorded at one timestamp.
    Histogram(Box<NativeHistogram>),
}

const F64_EXACT_INT_BITS: u32 = f64::MANTISSA_DIGITS;

fn u64_is_exact_in_f64(value: u64) -> bool {
    if value <= (1u64 << F64_EXACT_INT_BITS) {
        return true;
    }

    let bit_len = u64::BITS - value.leading_zeros();
    let shift = bit_len - F64_EXACT_INT_BITS;
    let mask = (1u64 << shift) - 1;
    (value & mask) == 0
}

pub(crate) fn u64_to_f64_exact(value: u64) -> Option<f64> {
    if u64_is_exact_in_f64(value) {
        Some(value as f64)
    } else {
        None
    }
}

pub(crate) fn i64_to_f64_exact(value: i64) -> Option<f64> {
    if u64_is_exact_in_f64(value.unsigned_abs()) {
        Some(value as f64)
    } else {
        None
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Value::F64(a), Value::F64(b)) => f64_eq(*a, *b),
            (Value::I64(a), Value::I64(b)) => a == b,
            (Value::U64(a), Value::U64(b)) => a == b,
            (Value::Bool(a), Value::Bool(b)) => a == b,
            (Value::Bytes(a), Value::Bytes(b)) => a == b,
            (Value::String(a), Value::String(b)) => a == b,
            (Value::Histogram(a), Value::Histogram(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

// A stable representation order for coincident samples and exact compression.
// Public equality intentionally coalesces NaNs and signed zero. Storage must
// distinguish their bit patterns to keep compression and replay lossless.
impl Value {
    pub(crate) fn storage_cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::F64(a), Self::F64(b)) => a.total_cmp(b),
            (Self::I64(a), Self::I64(b)) => a.cmp(b),
            (Self::U64(a), Self::U64(b)) => a.cmp(b),
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Bytes(a), Self::Bytes(b)) => a.cmp(b),
            (Self::String(a), Self::String(b)) => a.cmp(b),
            (Self::Histogram(a), Self::Histogram(b)) => a.storage_cmp(b),
            _ => self.kind().cmp(other.kind()),
        }
    }
}

fn count_cmp(a: &Option<HistogramCount>, b: &Option<HistogramCount>) -> Ordering {
    use HistogramCount::*;
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) | (Some(Int(_)), Some(Float(_))) => Ordering::Less,
        (Some(_), None) | (Some(Float(_)), Some(Int(_))) => Ordering::Greater,
        (Some(Int(x)), Some(Int(y))) => x.cmp(y),
        (Some(Float(x)), Some(Float(y))) => x.total_cmp(y),
    }
}

fn floats_cmp(a: &[f64], b: &[f64]) -> Ordering {
    a.iter()
        .zip(b)
        .map(|(x, y)| x.total_cmp(y))
        .find(|cmp| !cmp.is_eq())
        .unwrap_or_else(|| a.len().cmp(&b.len()))
}

impl NativeHistogram {
    fn storage_cmp(&self, other: &Self) -> Ordering {
        count_cmp(&self.count, &other.count)
            .then_with(|| self.sum.total_cmp(&other.sum))
            .then_with(|| self.schema.cmp(&other.schema))
            .then_with(|| self.zero_threshold.total_cmp(&other.zero_threshold))
            .then_with(|| count_cmp(&self.zero_count, &other.zero_count))
            .then_with(|| self.negative_spans.cmp(&other.negative_spans))
            .then_with(|| self.negative_deltas.cmp(&other.negative_deltas))
            .then_with(|| floats_cmp(&self.negative_counts, &other.negative_counts))
            .then_with(|| self.positive_spans.cmp(&other.positive_spans))
            .then_with(|| self.positive_deltas.cmp(&other.positive_deltas))
            .then_with(|| floats_cmp(&self.positive_counts, &other.positive_counts))
            .then_with(|| self.reset_hint.cmp(&other.reset_hint))
            .then_with(|| floats_cmp(&self.custom_values, &other.custom_values))
    }
}

impl Value {
    /// Return a short type name such as `"i64"` or `"histogram"`.
    pub fn kind(&self) -> &'static str {
        match self {
            Value::F64(_) => "f64",
            Value::I64(_) => "i64",
            Value::U64(_) => "u64",
            Value::Bool(_) => "bool",
            Value::Bytes(_) => "bytes",
            Value::String(_) => "string",
            Value::Histogram(_) => "histogram",
        }
    }

    /// Return a numeric value if it is exactly representable as `f64`.
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::F64(v) => Some(*v),
            Value::I64(v) => i64_to_f64_exact(*v),
            Value::U64(v) => u64_to_f64_exact(*v),
            _ => None,
        }
    }

    /// Return an integer within the signed 64-bit range. Floats return `None`.
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::I64(v) => Some(*v),
            Value::U64(v) => i64::try_from(*v).ok(),
            _ => None,
        }
    }

    /// Return a nonnegative integer. Floats and negative values return `None`.
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Value::U64(v) => Some(*v),
            Value::I64(v) => u64::try_from(*v).ok(),
            _ => None,
        }
    }

    /// Return the boolean for a [`Self::Bool`] value.
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(v) => Some(*v),
            _ => None,
        }
    }

    /// Borrow raw bytes from [`Self::Bytes`]. Text retains its own type.
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Bytes(v) => Some(v.as_slice()),
            _ => None,
        }
    }

    /// Borrow text from [`Self::String`]. Binary data is never decoded implicitly.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(v) => Some(v.as_str()),
            _ => None,
        }
    }

    /// Borrow the distribution in [`Self::Histogram`] without cloning its buckets.
    pub fn as_histogram(&self) -> Option<&NativeHistogram> {
        match self {
            Value::Histogram(histogram) => Some(histogram.as_ref()),
            _ => None,
        }
    }
}
impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::F64(v) => write!(f, "{v}"),
            Value::I64(v) => write!(f, "{v}"),
            Value::U64(v) => write!(f, "{v}"),
            Value::Bool(v) => write!(f, "{v}"),
            Value::Bytes(v) => write!(f, "bytes(len={})", v.len()),
            Value::String(v) => write!(f, "{v}"),
            Value::Histogram(_) => write!(f, "histogram"),
        }
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Value::F64(value)
    }
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Value::I64(value)
    }
}

impl From<i32> for Value {
    fn from(value: i32) -> Self {
        Value::I64(value as i64)
    }
}

impl From<u64> for Value {
    fn from(value: u64) -> Self {
        Value::U64(value)
    }
}

impl From<u32> for Value {
    fn from(value: u32) -> Self {
        Value::U64(value as u64)
    }
}

impl From<usize> for Value {
    fn from(value: usize) -> Self {
        Value::U64(value as u64)
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Value::Bool(value)
    }
}

impl From<Vec<u8>> for Value {
    fn from(value: Vec<u8>) -> Self {
        Value::Bytes(value)
    }
}

impl From<&[u8]> for Value {
    fn from(value: &[u8]) -> Self {
        Value::Bytes(value.to_vec())
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Value::String(value)
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Value::String(value.to_string())
    }
}

impl From<NativeHistogram> for Value {
    fn from(value: NativeHistogram) -> Self {
        Value::Histogram(Box::new(value))
    }
}

impl PartialEq<f64> for Value {
    fn eq(&self, other: &f64) -> bool {
        self.as_f64().is_some_and(|v| v == *other)
    }
}

impl PartialEq<Value> for f64 {
    fn eq(&self, other: &Value) -> bool {
        other == self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn value_accessors_and_kind_cover_all_variants() {
        let histogram = NativeHistogram {
            count: Some(HistogramCount::Int(3)),
            sum: 1.5,
            schema: 1,
            zero_threshold: 0.0,
            zero_count: Some(HistogramCount::Float(f64::NAN)),
            negative_spans: vec![HistogramBucketSpan {
                offset: -1,
                length: 2,
            }],
            negative_deltas: vec![1, -2],
            negative_counts: vec![1.0, f64::NAN],
            positive_spans: vec![HistogramBucketSpan {
                offset: 0,
                length: 1,
            }],
            positive_deltas: vec![3],
            positive_counts: vec![2.5],
            reset_hint: HistogramResetHint::No,
            custom_values: vec![0.25, f64::NAN],
        };
        let cases = [
            (Value::F64(1.5), "f64"),
            (Value::I64(-7), "i64"),
            (Value::U64(42), "u64"),
            (Value::Bool(true), "bool"),
            (Value::Bytes(vec![1, 2]), "bytes"),
            (Value::String("x".to_string()), "string"),
            (Value::from(histogram.clone()), "histogram"),
        ];

        for (value, expected_kind) in cases {
            assert_eq!(value.kind(), expected_kind);
        }

        assert_eq!(Value::F64(1.5).as_f64(), Some(1.5));
        assert_eq!(Value::I64(-7).as_i64(), Some(-7));
        assert_eq!(Value::U64(42).as_u64(), Some(42));
        assert_eq!(Value::Bool(true).as_bool(), Some(true));
        assert_eq!(Value::Bytes(vec![1, 2]).as_bytes(), Some(&[1, 2][..]));
        assert_eq!(Value::String("x".to_string()).as_str(), Some("x"));
        assert_eq!(
            Value::from(histogram.clone()).as_histogram(),
            Some(&histogram)
        );
    }

    #[test]
    fn as_f64_rejects_non_representable_large_integers() {
        assert_eq!(Value::I64(i64::MAX).as_f64(), None);
        assert_eq!(Value::I64(i64::MAX - 1).as_f64(), None);
        assert_eq!(Value::U64(u64::MAX).as_f64(), None);

        assert_eq!(Value::I64(i64::MIN).as_f64(), Some(i64::MIN as f64));
        assert_eq!(Value::U64(1u64 << 63).as_f64(), Some((1u64 << 63) as f64));
    }

    #[test]
    fn value_equality_treats_nan_values_as_equal() {
        assert_eq!(Value::F64(f64::NAN), Value::F64(f64::NAN));
        assert_ne!(Value::F64(f64::NAN), Value::F64(1.0));

        let left = NativeHistogram {
            count: Some(HistogramCount::Float(f64::NAN)),
            sum: f64::NAN,
            schema: 4,
            zero_threshold: f64::NAN,
            zero_count: Some(HistogramCount::Float(f64::NAN)),
            negative_spans: vec![HistogramBucketSpan {
                offset: -2,
                length: 1,
            }],
            negative_deltas: vec![1],
            negative_counts: vec![f64::NAN],
            positive_spans: vec![HistogramBucketSpan {
                offset: 1,
                length: 2,
            }],
            positive_deltas: vec![2, 3],
            positive_counts: vec![f64::NAN, 4.0],
            reset_hint: HistogramResetHint::Gauge,
            custom_values: vec![f64::NAN],
        };
        let right = left.clone();

        assert_eq!(Value::from(left), Value::from(right));
    }
}
