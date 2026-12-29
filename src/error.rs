use std::path::PathBuf;
use thiserror::Error;

/// The result of a tsink operation, carrying a [`TsinkError`] on failure.
pub type Result<T> = std::result::Result<T, TsinkError>;

/// Errors from opening, reading, writing or maintaining a database.
///
/// Match specific variants when recovery is possible and include a fallback
/// for future variants. In particular, [`Self::CommitUncertain`] means the
/// new state may already be visible.
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum TsinkError {
    /// The directory or file uses an unknown or incompatible layout.
    #[error("Unsupported database format at {0}")]
    UnsupportedFormat(String),

    /// Another open handle or process owns this directory.
    #[error("Database directory is already locked: {0}")]
    DatabaseLocked(PathBuf),

    /// The timestamp is one of the two reserved range endpoints.
    #[error("Timestamp {0} is reserved as a range endpoint")]
    InvalidTimestamp(i64),

    /// The query or selection has an empty or reversed range.
    #[error("Invalid timestamp range: start {start} >= end {end}")]
    InvalidTimeRange {
        /// Inclusive lower bound.
        start: i64,
        /// Exclusive upper bound, which must exceed `start`.
        end: i64,
    },

    /// The operation requires a nonempty metric name.
    #[error("Metric name is required")]
    MetricRequired,

    /// The metric name exceeds the storage format's byte limit.
    #[error("Invalid metric name: {0}")]
    InvalidMetricName(String),

    /// A label or matcher has an invalid key, value, length or duplicate key.
    #[error("Invalid label: {0}")]
    InvalidLabel(String),

    /// The request could not acquire the required writer permits in time.
    #[error("Write timeout exceeded after {timeout_ms}ms with {workers} concurrent writers")]
    WriteTimeout {
        /// Admission timeout, rounded down to milliseconds.
        timeout_ms: u64,
        /// Configured number of writer permits.
        workers: usize,
    },

    /// A batch exceeds the row count, byte or frame limit. Split it into smaller writes.
    #[error("Write batch has {actual} {unit}, limit {limit}")]
    BatchTooLarge {
        /// Quantity that exceeded its limit, such as rows or payload bytes.
        unit: &'static str,
        /// Maximum accepted quantity for one batch.
        limit: usize,
        /// Quantity observed when validation stopped.
        actual: usize,
    },

    /// The write would exceed the configured engine memory estimate.
    #[error("Memory budget exceeded: budget {budget} bytes, required at least {required} bytes")]
    MemoryBudgetExceeded {
        /// Configured budget in bytes.
        budget: usize,
        /// Estimated bytes needed to admit the operation.
        required: usize,
    },

    /// Concurrent read buffers would exceed the query memory budget.
    #[error(
        "Query memory budget exceeded: budget {budget} bytes, required at least {required} bytes"
    )]
    QueryMemoryBudgetExceeded {
        /// Configured read budget in bytes.
        budget: usize,
        /// Estimated total including the requested allocation.
        required: usize,
    },

    /// Creating the requested series would exceed the cardinality limit.
    #[error(
        "Series cardinality limit exceeded: limit {limit}, current {current}, requested {requested}"
    )]
    CardinalityLimitExceeded {
        /// Maximum number of series.
        limit: usize,
        /// Series already counted against the limit.
        current: usize,
        /// Additional series requested by the batch.
        requested: usize,
    },

    /// The write cannot fit in the configured write-ahead log (WAL) budget.
    #[error("WAL size limit exceeded: limit {limit} bytes, required at least {required} bytes")]
    WalSizeLimitExceeded {
        /// Maximum WAL bytes.
        limit: u64,
        /// Projected log size in bytes.
        required: u64,
    },

    /// The engine has stopped admitting this operation during shutdown or a worker failure.
    #[error("Storage is shutting down")]
    StorageShuttingDown,

    /// A background thread unwound. Shutdown joined all workers and released the lock.
    #[error("{worker} worker panicked: {details}")]
    WorkerPanicked {
        /// Name of the background task.
        worker: &'static str,
        /// Description recovered from the panic payload.
        details: String,
    },

    /// A handle has started or completed shutdown, including through another clone.
    #[error("Storage already closed")]
    StorageClosed,

    /// A configuration value, query option or operation is invalid for this database.
    #[error("Invalid configuration: {0}")]
    InvalidConfiguration(String),

    /// Stored data failed an integrity check. Preserve the directory for recovery.
    #[error("Data corruption detected: {0}")]
    DataCorruption(String),

    /// A filesystem operation failed at a known location.
    #[error("IO error at path {path:?}: {source}")]
    IoWithPath {
        /// File or directory involved in the failure.
        path: PathBuf,
        /// Original I/O error, including its platform-specific error code if present.
        #[source]
        source: std::io::Error,
    },

    /// An I/O failure without additional path information.
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    /// An immutable segment could not be mapped or loaded.
    #[error("Memory map error at {path:?}: {details}")]
    MemoryMap {
        /// Segment file the reader tried to access.
        path: PathBuf,
        /// Mapping or length validation failure.
        details: String,
    },

    /// The new state was installed, but synchronizing its directory failed.
    /// Reopen or synchronize before relying on persistence. Retrying an exact
    /// sample is safe because reads collapse identical points.
    #[error("Commit installed but durability uncertain at {path:?}: {source}")]
    CommitUncertain {
        /// Published file or directory whose persistence is uncertain.
        path: PathBuf,
        /// Failure encountered while confirming durability.
        #[source]
        source: Box<TsinkError>,
    },

    /// A write-ahead log operation could not complete.
    #[error("WAL error: {operation} failed: {details}")]
    Wal {
        /// Log operation in progress when the failure occurred.
        operation: String,
        /// Reason the operation failed.
        details: String,
    },

    /// Compression or decompression failed.
    #[error("Compression error: {0}")]
    Compression(String),

    /// An exact mask targeted a key with no live samples or permanent masks.
    #[error("Cannot mask an unknown or expired series without a permanent mask")]
    SeriesNotFound,

    /// A write targeted a permanent mask. The entire batch was rejected.
    #[error("A permanent mask covers timestamp {timestamp}")]
    RangeMasked {
        /// Rejected timestamp in the database's units.
        timestamp: i64,
    },

    /// A replacement row fell outside the requested metric, labels or time range.
    #[error("Replacement row {row} does not match the selection")]
    ReplacementOutsideSelection {
        /// Zero-based index in the replacement batch.
        row: usize,
    },

    /// A sample predates the effective retention cutoff.
    #[error("Data point with timestamp {timestamp} is outside the retention window")]
    OutOfRetention {
        /// Rejected timestamp in the database's units.
        timestamp: i64,
    },

    /// A late sample needs an older partition while all active slots are in use.
    /// Flushing can free a slot before retrying.
    #[error(
        "Late write at timestamp {timestamp} would open partition {partition_id} beyond the active-head limit {max_active_partition_heads_per_series} (active range {oldest_active_partition_id}..={newest_active_partition_id})"
    )]
    LateWritePartitionFanoutExceeded {
        /// Rejected timestamp in the database's units.
        timestamp: i64,
        /// Partition containing that timestamp.
        partition_id: i64,
        /// Number of partition buffers allowed for this series.
        max_active_partition_heads_per_series: usize,
        /// Earliest partition still accepting writes in memory.
        oldest_active_partition_id: i64,
        /// Latest partition still accepting writes in memory.
        newest_active_partition_id: i64,
    },

    /// An integer reduction cannot be expressed in the result type.
    #[error("Integer overflow computing {aggregation:?}")]
    AggregationOverflow {
        /// Reduction whose result or accumulator overflowed.
        aggregation: crate::Aggregation,
    },

    /// The reduction cannot process this value or convert it without losing precision.
    #[error("Unsupported aggregation '{aggregation}' for value type '{value_type}'")]
    UnsupportedAggregation {
        /// Requested reduction.
        aggregation: String,
        /// Incompatible input type or conversion constraint.
        value_type: String,
    },

    /// The supplied type conflicts with an existing series or operation.
    #[error("Value type mismatch: expected {expected}, found {actual}")]
    ValueTypeMismatch {
        /// Value family required by the series or operation.
        expected: String,
        /// Value family encountered.
        actual: String,
    },

    /// A timestamp or value cannot be encoded or decoded by the selected codec.
    #[error("Codec error: {0}")]
    Codec(String),

    /// A storage failure without a more specific variant.
    #[error("Other error: {0}")]
    Other(String),
}

impl TsinkError {
    pub(crate) fn decode(err: impl std::fmt::Display) -> Self {
        Self::DataCorruption(err.to_string())
    }
}

impl From<std::string::FromUtf8Error> for TsinkError {
    fn from(err: std::string::FromUtf8Error) -> Self {
        Self::decode(err)
    }
}
