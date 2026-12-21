use std::path::PathBuf;
use thiserror::Error;

pub type Result<T> = std::result::Result<T, TsinkError>;

#[derive(Error, Debug)]
#[non_exhaustive]
pub enum TsinkError {
    /// The directory or file uses an unknown or incompatible layout.
    #[error("Unsupported database format at {0}")]
    UnsupportedFormat(String),

    /// Another open handle or process owns this directory.
    #[error("Database directory is already locked: {0}")]
    DatabaseLocked(PathBuf),

    #[error("No data points found for metric '{metric}' in range [{start}, {end})")]
    NoDataPoints {
        metric: String,
        start: i64,
        end: i64,
    },

    #[error("Invalid timestamp range: start {start} >= end {end}")]
    InvalidTimeRange { start: i64, end: i64 },

    #[error("Metric name is required")]
    MetricRequired,

    #[error("Invalid metric name: {0}")]
    InvalidMetricName(String),

    #[error("Invalid label: {0}")]
    InvalidLabel(String),

    #[error("Partition not found for timestamp {timestamp}")]
    PartitionNotFound { timestamp: i64 },

    #[error("Invalid partition ID: {id}")]
    InvalidPartition { id: String },

    #[error("Cannot insert rows into read-only partition at {path:?}")]
    ReadOnlyPartition { path: PathBuf },

    #[error("Write timeout exceeded after {timeout_ms}ms with {workers} concurrent writers")]
    WriteTimeout { timeout_ms: u64, workers: usize },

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

    #[error("Storage already closed")]
    StorageClosed,

    #[error("Invalid configuration: {0}")]
    InvalidConfiguration(String),

    #[error("Unsupported operation '{operation}': {reason}")]
    UnsupportedOperation {
        operation: &'static str,
        reason: String,
    },

    #[error("Data corruption detected: {0}")]
    DataCorruption(String),

    #[error("Insufficient disk space: required {required} bytes, available {available} bytes")]
    InsufficientDiskSpace { required: u64, available: u64 },

    #[error("IO error at path {path:?}: {source}")]
    IoWithPath {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Bincode serialization error: {0}")]
    Bincode(#[from] bincode::Error),

    #[error("UTF-8 conversion error: {0}")]
    Utf8(#[from] std::string::FromUtf8Error),

    #[error("Memory map error at {path:?}: {details}")]
    MemoryMap { path: PathBuf, details: String },

    #[error("Invalid offset {offset} exceeds maximum {max}")]
    InvalidOffset { offset: u64, max: u64 },

    #[error("WAL error: {operation} failed: {details}")]
    Wal { operation: String, details: String },

    #[error("Compression error: {0}")]
    Compression(String),

    #[error("Checksum mismatch: expected {expected:?}, got {actual:?}")]
    ChecksumMismatch { expected: Vec<u8>, actual: Vec<u8> },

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
