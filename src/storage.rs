//! Main storage API and query helpers for tsink.

use crate::{DataPoint, Label, Result, Row, TsinkError};

pub(crate) const DEFAULT_CHUNK_POINTS: usize = 2048;
pub const DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES: usize = 8;

/// Unit of signed timestamps, query endpoints and downsampling intervals.
/// Retention compares these values with Unix time in the same unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
/// Label order has no effect on lookup.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct MetricSeries {
    /// Metric name shared by all label sets of this metric.
    pub name: String,
    /// Complete set of labels identifying the series.
    pub labels: Vec<Label>,
}

/// A series and its ordered samples for one multi-series read.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SeriesPoints {
    /// Identity to which all the samples belong.
    pub series: MetricSeries,
    /// Samples in ascending time order, with exact repeats collapsed.
    pub points: Vec<DataPoint>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SeriesMatcherOp {
    Equal,
    NotEqual,
    RegexMatch,
    RegexNoMatch,
}

/// A predicate on one label. Missing labels compare as empty strings.
/// The name `__name__` matches the metric. Regular expressions are anchored
/// to the complete value and validated when the selection is executed.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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

/// Intersect metric, label and time restrictions for discovery or deletion.
/// An empty selection matches all visible series.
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
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SeriesSelection {
    pub(crate) metric: Option<String>,
    pub(crate) matchers: Vec<SeriesMatcher>,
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryRowsScanOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_offset: Option<u64>,
}

/// A page of rows from [`crate::Database::scan`], in input series order.
#[derive(Debug, Clone)]
pub struct QueryRowsPage {
    /// Number of rows returned on this page, excluding the skipped offset.
    pub rows_scanned: u64,
    /// The page filled before the scan confirmed exhaustion. A subsequent
    /// page can be empty when the last row filled the page exactly.
    pub truncated: bool,
    /// Pass this offset to the next scan over the same series and range, if present.
    pub next_row_offset: Option<u64>,
    /// Rows for this page, ordered by timestamp within each series.
    pub rows: Vec<Row>,
}

/// Durability guarantee established for a successful write when the call returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteAcknowledgement {
    /// The write is visible in memory but was not protected by a crash-recovery log.
    ///
    /// This is the conservative default for backends that do not expose stronger durability
    /// metadata at the API boundary, and for storage configured without a WAL.
    Volatile,
    /// The write was appended to the WAL but may still be lost in a crash window.
    ///
    /// This is typical for [`crate::Durability::Periodic`] before a later fsync or persistence step
    /// makes the write durable.
    Appended,
    /// The write is known crash-safe when the call returns.
    Durable,
}

impl WriteAcknowledgement {
    #[must_use]
    #[cfg(test)]
    pub const fn is_durable(self) -> bool {
        matches!(self, Self::Durable)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WriteResult {
    pub acknowledgement: WriteAcknowledgement,
}

impl WriteResult {
    #[must_use]
    pub const fn new(acknowledgement: WriteAcknowledgement) -> Self {
        Self { acknowledgement }
    }

    #[must_use]
    pub const fn durable() -> Self {
        Self::new(WriteAcknowledgement::Durable)
    }

    #[must_use]
    #[cfg(test)]
    pub const fn is_durable(self) -> bool {
        self.acknowledgement.is_durable()
    }
}

/// Counts of series affected by [`crate::Database::delete`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DeleteSeriesResult {
    /// Series matched by the selection before applying deletion ranges.
    pub matched_series: u64,
    /// Matched series for which the hidden time ranges changed.
    pub tombstones_applied: u64,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[cfg(test)]
pub struct StorageObservabilitySnapshot {
    pub memory: MemoryObservabilitySnapshot,
    pub wal: WalObservabilitySnapshot,
    pub retention: RetentionObservabilitySnapshot,
    pub flush: FlushObservabilitySnapshot,
    pub compaction: CompactionObservabilitySnapshot,
    pub query: QueryObservabilitySnapshot,
    pub health: StorageHealthSnapshot,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct MemoryObservabilitySnapshot {
    pub budgeted_bytes: usize,
    pub excluded_bytes: usize,
    pub active_and_sealed_bytes: usize,
    pub registry_bytes: usize,
    pub metadata_cache_bytes: usize,
    pub persisted_index_bytes: usize,
    #[serde(default)]
    pub persisted_mmap_bytes: usize,
    pub tombstone_bytes: usize,
    pub excluded_persisted_mmap_bytes: usize,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[cfg(test)]
pub struct WalObservabilitySnapshot {
    pub enabled: bool,
    /// Configured WAL sync mode (`per-append`, `periodic`, or `disabled`).
    pub sync_mode: String,
    /// Whether a successful write acknowledgement implies crash-safe durability immediately.
    pub acknowledged_writes_durable: bool,
    pub size_bytes: u64,
    pub segment_count: u64,
    pub active_segment: u64,
    /// Highest committed write appended to the WAL.
    pub highwater_segment: u64,
    pub highwater_frame: u64,
    /// Highest committed write known durable via WAL fsync or later segment persistence.
    pub durable_highwater_segment: u64,
    pub durable_highwater_frame: u64,
    pub replay_runs_total: u64,
    pub replay_frames_total: u64,
    pub replay_series_definitions_total: u64,
    pub replay_sample_batches_total: u64,
    pub replay_points_total: u64,
    pub replay_errors_total: u64,
    pub replay_duration_nanos_total: u64,
    pub append_series_definitions_total: u64,
    pub append_sample_batches_total: u64,
    pub append_points_total: u64,
    pub append_bytes_total: u64,
    pub append_errors_total: u64,
    pub resets_total: u64,
    pub reset_errors_total: u64,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[cfg(test)]
pub struct RetentionObservabilitySnapshot {
    pub max_observed_timestamp: Option<i64>,
    pub recency_reference_timestamp: Option<i64>,
    pub future_skew_window: i64,
    pub future_skew_points_total: u64,
    pub future_skew_max_timestamp: Option<i64>,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[cfg(test)]
pub struct FlushObservabilitySnapshot {
    pub pipeline_runs_total: u64,
    pub pipeline_success_total: u64,
    pub pipeline_timeout_total: u64,
    pub pipeline_errors_total: u64,
    pub pipeline_duration_nanos_total: u64,
    #[serde(default)]
    pub admission_backpressure_delays_total: u64,
    #[serde(default)]
    pub admission_backpressure_delay_nanos_total: u64,
    #[serde(default)]
    pub admission_pressure_relief_requests_total: u64,
    #[serde(default)]
    pub admission_pressure_relief_observed_total: u64,
    pub active_flush_runs_total: u64,
    pub active_flush_errors_total: u64,
    pub active_flushed_series_total: u64,
    pub active_flushed_chunks_total: u64,
    pub active_flushed_points_total: u64,
    pub persist_runs_total: u64,
    pub persist_success_total: u64,
    pub persist_noop_total: u64,
    pub persist_errors_total: u64,
    pub persisted_series_total: u64,
    pub persisted_chunks_total: u64,
    pub persisted_points_total: u64,
    pub persisted_segments_total: u64,
    pub persist_duration_nanos_total: u64,
    pub evicted_sealed_chunks_total: u64,
    pub expired_segments_total: u64,
    pub segments_visible: u64,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[cfg(test)]
pub struct CompactionObservabilitySnapshot {
    pub runs_total: u64,
    pub success_total: u64,
    pub noop_total: u64,
    pub errors_total: u64,
    pub source_segments_total: u64,
    pub output_segments_total: u64,
    pub source_chunks_total: u64,
    pub output_chunks_total: u64,
    pub source_points_total: u64,
    pub output_points_total: u64,
    pub duration_nanos_total: u64,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[cfg(test)]
pub struct QueryObservabilitySnapshot {
    pub select_calls_total: u64,
    pub select_errors_total: u64,
    pub select_duration_nanos_total: u64,
    pub select_points_returned_total: u64,
    pub select_with_options_calls_total: u64,
    pub select_with_options_errors_total: u64,
    pub select_with_options_duration_nanos_total: u64,
    pub select_with_options_points_returned_total: u64,
    pub select_all_calls_total: u64,
    pub select_all_errors_total: u64,
    pub select_all_duration_nanos_total: u64,
    pub select_all_series_returned_total: u64,
    pub select_all_points_returned_total: u64,
    pub select_series_calls_total: u64,
    pub select_series_errors_total: u64,
    pub select_series_duration_nanos_total: u64,
    pub select_series_returned_total: u64,
    pub merge_path_queries_total: u64,
    pub merge_path_shard_snapshots_total: u64,
    pub merge_path_shard_snapshot_wait_nanos_total: u64,
    pub merge_path_shard_snapshot_hold_nanos_total: u64,
    pub append_sort_path_queries_total: u64,
    pub range_queries_total: u64,
    pub persisted_chunks_read_total: u64,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[cfg(test)]
pub struct StorageHealthSnapshot {
    pub background_errors_total: u64,
    pub maintenance_errors_total: u64,
    pub degraded: bool,
    pub fail_fast_enabled: bool,
    pub fail_fast_triggered: bool,
    pub last_background_error: Option<String>,
    pub last_maintenance_error: Option<String>,
}

pub(crate) fn validate_query_rows_scan_options(options: QueryRowsScanOptions) -> Result<()> {
    if options.max_rows.is_some_and(|value| value == 0) {
        return Err(TsinkError::InvalidConfiguration(
            "max_rows must be greater than zero when set".to_string(),
        ));
    }
    Ok(())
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
    /// Numeric sum in the series' original type.
    Sum,
    /// Smallest scalar sample, with its timestamp.
    Min,
    /// Largest scalar sample, with its timestamp.
    Max,
    /// Arithmetic mean as a float.
    Mean,
    /// First sample in storage order, including its original value type.
    First,
    /// Last sample in storage order, also available through [`crate::Query::latest`].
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
