//! Store typed time-series data in memory or in a local directory.
//!
//! Start with [`Database`]. A metric name and an unordered set of [labels](Label)
//! identify one series. A [`Query`] reads an exact series. Use [`SeriesSelection`]
//! to find series by metric, label predicates or time range.
//!
//! ```
//! use tsink::{Aggregation, Database, Label, Result};
//!
//! fn main() -> Result<()> {
//!     let db = Database::in_memory()?;
//!     let sensor = [Label::new("room", "lab")];
//!     db.insert_labeled("temperature", &sensor, 10, 21.5)?;
//!     db.insert_labeled("temperature", &sensor, 11, 22.5)?;
//!     let q = db.query("temperature").labels(&sensor).range(10..12);
//!     assert_eq!(q.aggregate(Aggregation::Mean)?.unwrap().value_as_f64(), Some(22.0));
//!     db.close()
//! }
//! ```
//!
//! [`Database::open`] uses synchronized writes and nanosecond timestamps.
//! [`Config`] sets other units, retention, resource limits and [`Durability`].
//! All operations are synchronous. Share the database by cloning the handle
//! and call [`Database::close`] to report errors at shutdown.

#![warn(missing_docs)]

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
mod readme {}

pub(crate) mod concurrency;
mod config;
mod database;
pub use config::{Config, Durability};
pub use database::{Database, Query, Stats};
mod engine;
mod error;
mod label;
pub(crate) mod mmap;
pub(crate) mod query_aggregation;
pub(crate) mod query_matcher;
mod storage;
pub(crate) mod validation;
mod value;
mod wal;

pub use error::{Result, TsinkError};
pub use label::Label;
pub use storage::{
    Aggregation, DeleteSeriesResult, MetricSeries, QueryRowsPage, SeriesMatcher, SeriesPoints,
    SeriesSelection, TimestampPrecision,
};
pub use value::{HistogramBucketSpan, HistogramCount, HistogramResetHint, NativeHistogram, Value};

#[cfg(test)]
pub(crate) use storage::{
    CompactionObservabilitySnapshot, FlushObservabilitySnapshot, QueryObservabilitySnapshot,
    RetentionObservabilitySnapshot, StorageObservabilitySnapshot, WalObservabilitySnapshot,
};
pub(crate) use storage::{
    MemoryObservabilitySnapshot, QueryOptions, WriteAcknowledgement, WriteResult,
};
#[cfg(test)]
pub(crate) use wal::WalSyncMode;

use serde::{Deserialize, Serialize};
use std::fmt;

/// One timestamped sample.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataPoint {
    /// Typed payload. Each series retains a single value family.
    pub value: Value,
    /// Signed ticks in the database's [`TimestampPrecision`].
    pub timestamp: i64,
}

impl DataPoint {
    /// Pair a timestamp and value. Writes reserve `i64::MIN` and `i64::MAX` for bounds.
    pub fn new(timestamp: i64, value: impl Into<Value>) -> Self {
        Self {
            timestamp,
            value: value.into(),
        }
    }

    /// Return a float or an exactly representable integer as a float.
    pub fn value_as_f64(&self) -> Option<f64> {
        self.value.as_f64()
    }

    /// Borrow the payload of a [`Value::Bytes`] sample.
    pub fn value_as_bytes(&self) -> Option<&[u8]> {
        self.value.as_bytes()
    }

    /// Borrow the histogram when this sample contains one.
    pub fn value_as_histogram(&self) -> Option<&NativeHistogram> {
        self.value.as_histogram()
    }
}

/// Metric identity plus sample payload.
#[derive(Debug, Clone)]
pub struct Row {
    metric: String,
    labels: Vec<Label>,
    data_point: DataPoint,
}

impl Row {
    /// Prepare an unlabeled sample for [`Database::insert_batch`].
    pub fn new(metric: impl Into<String>, data_point: DataPoint) -> Self {
        Self {
            metric: metric.into(),
            labels: Vec::new(),
            data_point,
        }
    }

    /// Prepare a labeled sample. Insertion validates the names and label set.
    pub fn with_labels(
        metric: impl Into<String>,
        labels: Vec<Label>,
        data_point: DataPoint,
    ) -> Self {
        Self {
            metric: metric.into(),
            labels,
            data_point,
        }
    }

    /// Borrow the metric name supplied by the caller.
    pub fn metric(&self) -> &str {
        &self.metric
    }

    /// Borrow this row's labels in their current order.
    pub fn labels(&self) -> &[Label] {
        &self.labels
    }

    /// Borrow the timestamp and value together.
    pub fn data_point(&self) -> &DataPoint {
        &self.data_point
    }

    /// Change the metric while retaining the labels and sample.
    pub fn set_metric(&mut self, metric: impl Into<String>) {
        self.metric = metric.into();
    }

    /// Replace all labels. An empty vector selects the unlabeled series.
    pub fn set_labels(&mut self, labels: Vec<Label>) {
        self.labels = labels;
    }

    /// Reuse this series identity with a new timestamp and value.
    pub fn set_data_point(&mut self, data_point: DataPoint) {
        self.data_point = data_point;
    }
}

impl fmt::Display for DataPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DataPoint(ts: {}, val: {})", self.timestamp, self.value)
    }
}

#[cfg(test)]
mod tests {
    use super::DataPoint;

    #[test]
    fn datapoint_equality_treats_nan_values_as_equal() {
        assert_eq!(DataPoint::new(1, f64::NAN), DataPoint::new(1, f64::NAN));
    }

    #[test]
    fn datapoint_equality_keeps_standard_f64_behavior_for_non_nan_values() {
        assert_eq!(DataPoint::new(1, 0.0_f64), DataPoint::new(1, -0.0_f64));
        assert_ne!(DataPoint::new(1, 1.0_f64), DataPoint::new(1, 2.0_f64));
    }
}
