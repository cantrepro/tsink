//! Typed series values.

use std::cmp::Ordering;
use std::fmt;

fn f64_eq(lhs: f64, rhs: f64) -> bool {
    lhs == rhs || (lhs.is_nan() && rhs.is_nan())
}

/// A sample's typed payload. A series keeps one value family. Binary and
/// UTF-8 values share a family and retain their distinct tags.
///
/// Equality treats all NaNs as equal and both signs of zero as equal.
/// Storage preserves their bits and collapses only bit-identical retries.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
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
            _ => self.kind().cmp(other.kind()),
        }
    }
}

impl Value {
    pub(crate) fn heap_bytes(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.capacity(),
            Self::String(text) => text.capacity(),
            _ => 0,
        }
    }

    /// Return a short type name such as `"i64"` or `"string"`.
    pub fn kind(&self) -> &'static str {
        match self {
            Value::F64(_) => "f64",
            Value::I64(_) => "i64",
            Value::U64(_) => "u64",
            Value::Bool(_) => "bool",
            Value::Bytes(_) => "bytes",
            Value::String(_) => "string",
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
        let cases = [
            (Value::F64(1.5), "f64"),
            (Value::I64(-7), "i64"),
            (Value::U64(42), "u64"),
            (Value::Bool(true), "bool"),
            (Value::Bytes(vec![1, 2]), "bytes"),
            (Value::String("x".to_string()), "string"),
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
    }
}
