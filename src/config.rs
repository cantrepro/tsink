use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::engine::storage_engine::ChunkStorage;
use crate::storage::{
    TimestampPrecision, DEFAULT_CHUNK_POINTS, DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
};
use crate::wal::WalSyncMode;
use crate::{Database, Result, TsinkError};

/// When inserts into a persistent database are acknowledged.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Durability {
    /// Synchronize each batch and its commit marker before returning success.
    #[default]
    Sync,
    /// Flush to the operating system and request synchronization on the first
    /// append after this interval. There is no timer during idle periods.
    /// A crash can lose recently acknowledged points. Call [`Database::sync`]
    /// to wait for synchronization.
    Periodic(Duration),
    /// Skip logging. Points remain vulnerable until a successful [`Database::flush`],
    /// [`Database::sync`] or [`Database::close`].
    NoWal,
}

/// Options for new database handles. Retention and resource limits are opt-in.
/// The default timestamp unit is a nanosecond.
#[derive(Debug, Clone)]
pub struct Config {
    data_path: Option<PathBuf>,
    pub(crate) retention: Option<Duration>,
    pub(crate) timestamp_precision: TimestampPrecision,
    pub(crate) chunk_points: usize,
    pub(crate) max_writers: usize,
    pub(crate) write_timeout: Duration,
    pub(crate) partition_duration: Duration,
    pub(crate) max_active_partition_heads_per_series: usize,
    pub(crate) memory_budget_bytes: usize,
    pub(crate) cardinality_limit: usize,
    durability: Durability,
    pub(crate) wal_size_limit_bytes: usize,
    pub(crate) wal_buffer_size: usize,
    pub(crate) background_fail_fast: bool,
    #[cfg(test)]
    pub(crate) current_time_override: Option<i64>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_path: None,
            retention: None,
            timestamp_precision: TimestampPrecision::Nanoseconds,
            chunk_points: DEFAULT_CHUNK_POINTS,
            max_writers: std::thread::available_parallelism().map_or(1, usize::from),
            write_timeout: Duration::from_secs(30),
            partition_duration: Duration::from_secs(3600),
            max_active_partition_heads_per_series: DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
            memory_budget_bytes: usize::MAX,
            cardinality_limit: usize::MAX,
            durability: Durability::Sync,
            wal_size_limit_bytes: usize::MAX,
            wal_buffer_size: 4096,
            background_fail_fast: true,
            #[cfg(test)]
            current_time_override: None,
        }
    }
}

impl Config {
    /// Create or open a persistent database using these settings.
    pub fn open(self, path: impl AsRef<Path>) -> Result<Database> {
        Ok(Database::from_storage(self.with_data_path(path).build()?))
    }

    /// Create an independent in-memory store. Log settings do not apply.
    pub fn in_memory(self) -> Result<Database> {
        Ok(Database::from_storage(self.build()?))
    }

    /// Set the write durability policy for a persistent database.
    #[must_use]
    pub fn with_durability(mut self, durability: Durability) -> Self {
        self.durability = durability;
        self
    }

    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub(crate) fn with_data_path(mut self, path: impl AsRef<Path>) -> Self {
        self.data_path = Some(path.as_ref().to_path_buf());
        self
    }

    #[must_use]
    pub fn with_retention(mut self, retention: Duration) -> Self {
        self.retention = Some(retention);
        self
    }

    #[must_use]
    pub fn with_timestamp_precision(mut self, precision: TimestampPrecision) -> Self {
        self.timestamp_precision = precision;
        self
    }

    #[must_use]
    pub fn with_chunk_points(mut self, points: usize) -> Self {
        self.chunk_points = points;
        self
    }

    #[must_use]
    pub fn with_max_writers(mut self, max_writers: usize) -> Self {
        self.max_writers = if max_writers == 0 {
            std::thread::available_parallelism()
                .map_or(1, usize::from)
                .max(1)
        } else {
            max_writers
        };
        self
    }

    #[must_use]
    pub fn with_write_timeout(mut self, timeout: Duration) -> Self {
        self.write_timeout = timeout;
        self
    }

    #[must_use]
    pub fn with_partition_duration(mut self, duration: Duration) -> Self {
        self.partition_duration = duration;
        self
    }

    /// Sets the maximum number of simultaneously open partition heads per series.
    ///
    /// The engine keeps a bounded set of open partition heads per series. When a write
    /// advances into a newer partition and the bound is full, the oldest open partition
    /// head is sealed to make room. When a write would open a new older partition after
    /// the bound is already full, the write is rejected instead of force-sealing another
    /// active head.
    #[must_use]
    pub fn with_max_active_partition_heads_per_series(mut self, max_heads: usize) -> Self {
        self.max_active_partition_heads_per_series = max_heads;
        self
    }

    /// Set an estimated storage budget in bytes. The default is unlimited.
    ///
    /// The budget includes active and sealed chunks, series and label indexes,
    /// visibility metadata, tombstones and the **full lengths** of all loaded
    /// segment mappings. Mapping length can greatly exceed resident memory.
    /// Allow headroom for the data retained on disk and its indexes.
    ///
    /// This controls write admission. A write may trigger a flush, wait for
    /// space or fail with [`crate::TsinkError::MemoryBudgetExceeded`]. A
    /// database larger than this budget can still open for reads. Concurrent
    /// writes can overshoot. Query results, detached iterators, temporary
    /// buffers, allocator overhead and the host application's memory are
    /// outside this estimate.
    #[must_use]
    pub fn with_memory_budget(mut self, bytes: usize) -> Self {
        self.memory_budget_bytes = bytes;
        self
    }

    /// Sets a hard upper bound for total series cardinality.
    ///
    /// New metric+label combinations are rejected once the limit is reached.
    #[must_use]
    pub fn with_cardinality_limit(mut self, series: usize) -> Self {
        self.cardinality_limit = series;
        self
    }

    /// Sets a hard upper bound for on-disk WAL bytes across all WAL segments.
    ///
    /// `usize::MAX` disables the limit.
    #[must_use]
    pub fn with_wal_size_limit(mut self, bytes: usize) -> Self {
        self.wal_size_limit_bytes = bytes;
        self
    }

    #[must_use]
    #[cfg(test)]
    pub(crate) fn with_wal_buffer_size(mut self, size: usize) -> Self {
        self.wal_buffer_size = size;
        self
    }

    /// Controls whether background durability worker failures fence service.
    ///
    /// Builders default to `true` so flush, compaction, and persisted-refresh failures stop
    /// admitting new work unless callers opt out explicitly.
    #[must_use]
    #[cfg(test)]
    pub(crate) fn with_background_fail_fast(mut self, enabled: bool) -> Self {
        self.background_fail_fast = enabled;
        self
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_current_time_override_for_tests(mut self, timestamp: i64) -> Self {
        self.current_time_override = Some(timestamp);
        self
    }

    pub(crate) fn build(self) -> Result<Arc<ChunkStorage>> {
        if self
            .data_path
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(TsinkError::InvalidConfiguration(
                "empty database path".into(),
            ));
        }
        if Instant::now().checked_add(self.write_timeout).is_none() {
            return Err(TsinkError::InvalidConfiguration(
                "write timeout exceeds the system clock range".into(),
            ));
        }
        let units = |duration: Duration| match self.timestamp_precision {
            TimestampPrecision::Nanoseconds => duration.as_nanos(),
            TimestampPrecision::Microseconds => duration.as_micros(),
            TimestampPrecision::Milliseconds => duration.as_millis(),
            TimestampPrecision::Seconds => u128::from(duration.as_secs()),
        };
        if self
            .retention
            .is_some_and(|d| !(1..=i64::MAX as u128).contains(&units(d)))
        {
            return Err(TsinkError::InvalidConfiguration(
                "retention must fit in 1..=i64::MAX timestamp units".into(),
            ));
        }
        if !(1..=u16::MAX as usize).contains(&self.chunk_points) {
            return Err(TsinkError::InvalidConfiguration(
                "chunk size must be between 1 and 65535 points".into(),
            ));
        }
        if self.max_active_partition_heads_per_series == 0 {
            return Err(TsinkError::InvalidConfiguration(
                "active partitions per series must be positive".into(),
            ));
        }
        if matches!(self.durability, Durability::Periodic(d) if d.is_zero()) {
            return Err(TsinkError::InvalidConfiguration(
                "periodic synchronization requires a positive interval".into(),
            ));
        }
        if !(1..=i64::MAX as u128).contains(&units(self.partition_duration)) {
            return Err(TsinkError::InvalidConfiguration(
                "partition duration must fit in 1..=i64::MAX timestamp units".into(),
            ));
        }
        crate::engine::build_storage(self)
    }

    #[cfg(test)]
    pub(crate) fn restore_from_snapshot(
        snapshot_path: impl AsRef<Path>,
        data_path: impl AsRef<Path>,
    ) -> Result<()> {
        crate::engine::restore_storage_from_snapshot(snapshot_path.as_ref(), data_path.as_ref())
    }

    pub(crate) fn data_path(&self) -> Option<&Path> {
        self.data_path.as_deref()
    }

    pub(crate) fn wal_enabled(&self) -> bool {
        self.durability != Durability::NoWal
    }

    pub(crate) fn wal_sync_mode(&self) -> WalSyncMode {
        match self.durability {
            Durability::Sync | Durability::NoWal => WalSyncMode::PerAppend,
            Durability::Periodic(interval) => WalSyncMode::Periodic(interval),
        }
    }
}
