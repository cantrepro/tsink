//! Main storage API and query helpers for tsink.

use crate::{DataPoint, Label, Result, TsinkError};

pub(crate) const DEFAULT_CHUNK_POINTS: usize = 2048;
pub const DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES: usize = 8;

/// Unit of signed timestamps, query endpoints and downsampling intervals.
/// Retention compares these values with Unix time in the same unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum TimestampPrecision {
    /// One billion ticks per second, the default.
    Nanoseconds,
    /// One million ticks per second.
    Microseconds,
    /// One thousand ticks per second.
    Milliseconds,
    /// One tick per second.
    Seconds,
}

/// An exact series key returned by [`crate::Database::series`].
/// Labels are ordered by name and value, so permutations are the same
/// key for lookup, comparison and hashing.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct MetricSeries {
    /// Metric name shared by all label sets of this metric.
    pub name: String,
    #[cfg_attr(feature = "serde", serde(deserialize_with = "deserialize_labels"))]
    labels: Vec<Label>,
}

impl MetricSeries {
    /// Build a key from labels in any order. As with [`Label::new`], database
    /// operations validate names, byte limits and duplicate label names.
    pub fn new(name: impl Into<String>, mut labels: Vec<Label>) -> Self {
        order_labels(&mut labels);
        Self {
            name: name.into(),
            labels,
        }
    }

    /// The complete label set in canonical order.
    pub fn labels(&self) -> &[Label] {
        &self.labels
    }
}

fn order_labels(labels: &mut [Label]) {
    if !labels.is_sorted() {
        labels.sort_unstable();
    }
}

#[cfg(feature = "serde")]
fn deserialize_labels<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<Label>, D::Error> {
    let mut labels = <Vec<Label> as serde::Deserialize>::deserialize(deserializer)?;
    order_labels(&mut labels);
    Ok(labels)
}

/// A series and its ordered samples for one multi-series read.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SeriesPoints {
    /// Identity to which all the samples belong.
    pub series: MetricSeries,
    /// Samples in ascending time order, with exact repeats collapsed.
    pub points: Vec<DataPoint>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum SeriesMatcherOp {
    Equal,
    NotEqual,
    RegexMatch,
    RegexNoMatch,
}

/// A predicate on one label. Missing labels compare as empty strings.
/// Label names are literal. Use [`SeriesSelection::with_metric`] for the metric.
/// Names and exact values have the same byte limits as [`Label`] fields.
/// Regular expressions match the complete value and are validated on execution.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SeriesMatcher {
    pub(crate) name: String,
    pub(crate) op: SeriesMatcherOp,
    pub(crate) value: String,
}

impl SeriesMatcher {
    #[must_use]
    pub(crate) fn new(
        name: impl Into<String>,
        op: SeriesMatcherOp,
        value: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            op,
            value: value.into(),
        }
    }

    /// Require the specified value. An empty value also matches missing labels.
    #[must_use]
    pub fn equal(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self::new(name, SeriesMatcherOp::Equal, value)
    }

    /// Exclude an exact value. Excluding the empty string requires a nonempty label.
    #[must_use]
    pub fn not_equal(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self::new(name, SeriesMatcherOp::NotEqual, value)
    }

    /// Require the entire label value to match a Rust `regex` pattern.
    #[must_use]
    pub fn regex_match(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self::new(name, SeriesMatcherOp::RegexMatch, value)
    }

    /// Exclude values that match the entire regular expression.
    #[must_use]
    pub fn regex_no_match(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self::new(name, SeriesMatcherOp::RegexNoMatch, value)
    }
}

// Unversioned selections started with Option<String> (0 or 1 in
// bincode). Check a distinct leading tag before decoding any fields.
#[cfg(feature = "serde")]
mod selection_format {
    const FORMAT: u8 = 2;

    pub(super) fn serialize<S: serde::Serializer>(
        _: &(),
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_u8(FORMAT)
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<(), D::Error> {
        match <u8 as serde::Deserialize>::deserialize(deserializer)? {
            FORMAT => Ok(()),
            _ => Err(serde::de::Error::custom(
                "unsupported series selection format",
            )),
        }
    }
}

/// Intersect metric, label and time restrictions for discovery or deletion.
/// An empty selection matches all visible series.
///
/// With `serde`, selections carry a format version. Every field must be
/// present. In JSON, use `null` for an unrestricted metric or range.
/// Rebuild selections saved by 0.10.2 using this API before applying them
/// to a v1 database.
///
/// ```
/// # fn main() -> tsink::Result<()> {
/// use tsink::{Database, Label, SeriesMatcher, SeriesSelection};
/// let db = Database::in_memory()?;
/// db.insert_labeled("cpu", &[Label::new("host", "web-1")], 3, 0.7)?;
/// let web = SeriesSelection::new()
///     .with_metric("cpu")
///     .with_matcher(SeriesMatcher::regex_match("host", "web-[0-9]+"))
///     .with_range(0..10);
/// let series = db.series(&web)?;
/// assert_eq!(series.len(), 1);
/// assert_eq!(db.read_many(&series, 0..10)?[0].points.len(), 1);
/// # db.close() }
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
pub struct SeriesSelection {
    #[cfg(feature = "serde")]
    #[serde(with = "selection_format")]
    format: (),
    // Going through deserialize_with makes Serde require the field even
    // for Option. Missing restrictions must not silently widen a delete.
    #[cfg_attr(
        feature = "serde",
        serde(deserialize_with = "serde::Deserialize::deserialize")
    )]
    pub(crate) metric: Option<String>,
    pub(crate) matchers: Vec<SeriesMatcher>,
    #[cfg_attr(
        feature = "serde",
        serde(deserialize_with = "serde::Deserialize::deserialize")
    )]
    pub(crate) range: Option<std::ops::Range<i64>>,
}

impl SeriesSelection {
    /// Begin with no restrictions. Take particular care with [`crate::Database::delete`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set or replace the exact metric name.
    #[must_use]
    pub fn with_metric(mut self, metric: impl Into<String>) -> Self {
        self.metric = Some(metric.into());
        self
    }

    /// Add a predicate. A series must satisfy every predicate.
    #[must_use]
    pub fn with_matcher(mut self, matcher: SeriesMatcher) -> Self {
        self.matchers.push(matcher);
        self
    }

    /// Replace all label predicates, keeping the metric and time restrictions.
    #[must_use]
    pub fn with_matchers(mut self, matchers: Vec<SeriesMatcher>) -> Self {
        self.matchers = matchers;
        self
    }

    /// Restrict matches to series with points in the half-open timestamp range.
    #[must_use]
    pub fn with_range(mut self, range: std::ops::Range<i64>) -> Self {
        self.range = Some(range);
        self
    }

    pub(crate) fn normalized_time_range(&self) -> Result<Option<(i64, i64)>> {
        let Some(range) = &self.range else {
            return Ok(None);
        };
        if range.is_empty() {
            return Err(TsinkError::InvalidTimeRange {
                start: range.start,
                end: range.end,
            });
        }
        Ok(Some((range.start, range.end)))
    }
}

/// The boundary reached by a successful batch at commit time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteAcknowledgement {
    /// Only available in memory until a flush.
    Volatile,
    /// Appended to the write-ahead log, awaiting synchronization.
    Appended,
    /// The commit marker has been synchronized.
    Durable,
}

/// Counts of existing series affected by a deletion, replacement or mask.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DeleteSeriesResult {
    /// Series matched before the edit. A successful exact mask always matches one.
    pub matched_series: u64,
    /// Series from which points were removed, or whose permanent mask changed.
    /// The field keeps its historical name for compatibility. Only
    /// [`crate::Database::mask`] and [`crate::Database::mask_exact`] create
    /// permanent tombstones.
    pub tombstones_applied: u64,
}

/// A reduction over a range or a nonempty downsampling window.
///
/// First and last preserve NaNs. Other reductions ignore them. With only
/// NaNs, count returns zero and the remaining numeric reductions return
/// no point. Empty ranges of data never produce a point.
///
/// Reductions returning floats require exactly representable integer
/// inputs. An overflowing integer sum or range returns
/// [`TsinkError::AggregationOverflow`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Aggregation {
    /// Numeric sum in the series' original type. Finite floating-point
    /// samples are summed exactly and rounded once.
    Sum,
    /// Smallest scalar sample, with its timestamp. Bytes sort before strings.
    Min,
    /// Largest scalar sample, with its timestamp. Bytes sort before strings.
    Max,
    /// Arithmetic mean as a float.
    Mean,
    /// First sample in storage order, including its original value type.
    First,
    /// Last sample in storage order, also available through [`crate::Query::latest`].
    /// Value order breaks ties. Inserting 100 then 90 at one timestamp gives
    /// 100. Use [`crate::Database::upsert`] to replace both with 90.
    Last,
    /// Number of non-NaN samples as a `u64`.
    Count,
    /// Exact middle value or midpoint as a float. Buffers the current window.
    Median,
    /// Numeric maximum minus minimum.
    Range,
    /// Population variance as a float, using the number of observations as divisor.
    Variance,
    /// Square root of the population variance.
    StdDev,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DownsampleOptions {
    pub interval: i64,
}

#[derive(Clone)]
pub struct QueryOptions {
    pub labels: Vec<Label>,
    pub start: i64,
    pub end: i64,
    pub aggregation: Option<Aggregation>,
    pub downsample: Option<DownsampleOptions>,
    pub limit: Option<usize>,
    pub offset: usize,
}

impl QueryOptions {
    #[must_use]
    pub fn new(start: i64, end: i64) -> Self {
        Self {
            labels: Vec::new(),
            start,
            end,
            aggregation: None,
            downsample: None,
            limit: None,
            offset: 0,
        }
    }

    #[must_use]
    #[cfg(test)]
    pub fn with_labels(mut self, labels: Vec<Label>) -> Self {
        self.labels = labels;
        self
    }

    #[must_use]
    #[cfg(test)]
    pub fn with_pagination(mut self, offset: usize, limit: Option<usize>) -> Self {
        self.offset = offset;
        self.limit = limit;
        self
    }

    /// Apply downsampling using the given interval and aggregation.
    #[must_use]
    pub fn with_downsample(mut self, interval: i64, aggregation: Aggregation) -> Self {
        self.downsample = Some(DownsampleOptions { interval });
        self.aggregation = Some(aggregation);
        self
    }

    /// Apply aggregation without downsampling (reduces the whole series to one point).
    #[must_use]
    #[cfg(test)]
    pub fn with_aggregation(mut self, aggregation: Aggregation) -> Self {
        self.aggregation = Some(aggregation);
        self
    }
}
