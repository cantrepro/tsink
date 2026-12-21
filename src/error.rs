use std::path::PathBuf;
use thiserror::Error;

pub type Result<T> = std::result::Result<T, TsinkError>;

#[derive(Error, Debug)]
#[non_exhaustive]
pub enum TsinkError {
    /// The directory or file uses an unknown or incompatible layout.
    #[error("Unsupported database format at {0}")]
    UnsupportedFormat(String),

    /// A pre-1.0 database must first be copied using [`crate::Database::migrate`].
    #[error("Database at {0} needs an upgrade. Use Database::migrate to create a verified copy")]
    MigrationRequired(PathBuf),

    /// Another open handle or process owns this directory.
    #[error("Database directory is already locked: {0}")]
    DatabaseLocked(PathBuf),

    /// The timestamp is one of the two reserved range endpoints.
    #[error("Timestamp {0} is reserved as a range endpoint")]
    InvalidTimestamp(i64),

    #[error("Invalid timestamp range: start {start} >= end {end}")]
    InvalidTimeRange { start: i64, end: i64 },

    #[error("Metric name is required")]
    MetricRequired,

    #[error("Invalid metric name: {0}")]
    InvalidMetricName(String),

    #[error("Invalid label: {0}")]
    InvalidLabel(String),

    #[error("Write timeout exceeded after {timeout_ms}ms with {workers} concurrent writers")]
    WriteTimeout { timeout_ms: u64, workers: usize },

    /// A batch exceeds the row count, byte or frame limit. Split it into smaller writes.
    #[error("Write batch has {actual} {unit}, limit {limit}")]
    BatchTooLarge {
        unit: &'static str,
        limit: usize,
        actual: usize,
    },

    #[error("Memory budget exceeded: budget {budget} bytes, required at least {required} bytes")]
    MemoryBudgetExceeded { budget: usize, required: usize },

    #[error(
        "Series cardinality limit exceeded: limit {limit}, current {current}, requested {requested}"
    )]
    CardinalityLimitExceeded {
        limit: usize,
        current: usize,
        requested: usize,
    },

    #[error("WAL size limit exceeded: limit {limit} bytes, required at least {required} bytes")]
    WalSizeLimitExceeded { limit: u64, required: u64 },

    #[error("Storage is shutting down")]
    StorageShuttingDown,

    /// A background thread unwound. Shutdown joined all workers and released the lock.
    #[error("{worker} worker panicked: {details}")]
    WorkerPanicked {
        worker: &'static str,
        details: String,
    },

    #[error("Storage already closed")]
    StorageClosed,

    #[error("Invalid configuration: {0}")]
    InvalidConfiguration(String),

    #[error("Data corruption detected: {0}")]
    DataCorruption(String),

    #[error("IO error at path {path:?}: {source}")]
    IoWithPath {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Memory map error at {path:?}: {details}")]
    MemoryMap { path: PathBuf, details: String },

    /// The new state was installed, but synchronizing its directory failed.
    /// Reopen or synchronize before relying on persistence. Retrying an exact
    /// sample is safe because reads collapse identical points.
    #[error("Commit installed but durability uncertain at {path:?}: {source}")]
    CommitUncertain {
        path: PathBuf,
        #[source]
        source: Box<TsinkError>,
    },

    #[error("WAL error: {operation} failed: {details}")]
    Wal { operation: String, details: String },

    #[error("Compression error: {0}")]
    Compression(String),

    #[error("Data point with timestamp {timestamp} is outside the retention window")]
    OutOfRetention { timestamp: i64 },

    #[error(
        "Late write at timestamp {timestamp} would open partition {partition_id} beyond the active-head limit {max_active_partition_heads_per_series} (active range {oldest_active_partition_id}..={newest_active_partition_id})"
    )]
    LateWritePartitionFanoutExceeded {
        timestamp: i64,
        partition_id: i64,
        max_active_partition_heads_per_series: usize,
        oldest_active_partition_id: i64,
        newest_active_partition_id: i64,
    },

    /// An integer reduction cannot be expressed in the result type.
    #[error("Integer overflow computing {aggregation:?}")]
    AggregationOverflow { aggregation: crate::Aggregation },

    #[error("Unsupported aggregation '{aggregation}' for value type '{value_type}'")]
    UnsupportedAggregation {
        aggregation: String,
        value_type: String,
    },

    #[error("Value type mismatch: expected {expected}, found {actual}")]
    ValueTypeMismatch { expected: String, actual: String },

    #[error("Codec error: {0}")]
    Codec(String),

    #[error("Other error: {0}")]
    Other(String),
}

impl TsinkError {
    pub(crate) fn decode(err: impl std::fmt::Display) -> Self {
        Self::DataCorruption(err.to_string())
    }

    pub(crate) fn encode(err: impl std::fmt::Display) -> Self {
        Self::Codec(err.to_string())
    }
}

impl From<std::string::FromUtf8Error> for TsinkError {
    fn from(err: std::string::FromUtf8Error) -> Self {
        Self::decode(err)
    }
}
