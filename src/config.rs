use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::engine::storage_engine::ChunkStorage;
use crate::storage::{
    TimestampPrecision, DEFAULT_CHUNK_POINTS, DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
};
use crate::wal::{WalReplayMode, WalSyncMode};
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
    retention: Duration,
    retention_enforced: bool,
    timestamp_precision: TimestampPrecision,
    chunk_points: usize,
    max_writers: usize,
    write_timeout: Duration,
    partition_duration: Duration,
    max_active_partition_heads_per_series: usize,
    memory_limit_bytes: usize,
    cardinality_limit: usize,
    wal_enabled: bool,
    wal_size_limit_bytes: usize,
    wal_buffer_size: usize,
    wal_sync_mode: WalSyncMode,
    wal_replay_mode: WalReplayMode,
    background_fail_fast: bool,
    #[cfg(test)]
    current_time_override: Option<i64>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_path: None,
            retention: Duration::from_secs(14 * 24 * 3600),
            retention_enforced: false,
            timestamp_precision: TimestampPrecision::Nanoseconds,
            chunk_points: DEFAULT_CHUNK_POINTS,
            max_writers: std::thread::available_parallelism().map_or(1, usize::from),
            write_timeout: Duration::from_secs(30),
            partition_duration: Duration::from_secs(3600),
            max_active_partition_heads_per_series: DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
            memory_limit_bytes: usize::MAX,
            cardinality_limit: usize::MAX,
            wal_enabled: true,
            wal_size_limit_bytes: usize::MAX,
            wal_buffer_size: 4096,
            wal_sync_mode: WalSyncMode::default(),
            wal_replay_mode: WalReplayMode::Strict,
            background_fail_fast: true,
            #[cfg(test)]
            current_time_override: None,
        }
    }
}

impl Config {
    /// Create or open a persistent database using these settings.
    pub fn open(self, path: impl AsRef<Path>) -> Result<Database> {
        Ok(Database {
            inner: self.with_data_path(path).build()?,
        })
    }

    /// Create an independent in-memory store. Log settings do not apply.
    pub fn in_memory(self) -> Result<Database> {
        Ok(Database {
            inner: self.build()?,
        })
    }

    /// Set the write durability policy for a persistent database.
    #[must_use]
    pub fn with_durability(mut self, durability: Durability) -> Self {
        self.wal_enabled = durability != Durability::NoWal;
        self.wal_sync_mode = match durability {
            Durability::Sync | Durability::NoWal => WalSyncMode::PerAppend,
            Durability::Periodic(interval) => WalSyncMode::Periodic(interval),
        };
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
        self.retention = retention;
        self.retention_enforced = true;
        self
    }

    /// Enables or disables retention enforcement.
    ///
    /// Builders default to allowing historical/backfill timestamps. When enforcement is
    /// disabled, points are never rejected or filtered due to retention.
    #[must_use]
    #[cfg(test)]
    pub(crate) fn with_retention_enforced(mut self, enforced: bool) -> Self {
        self.retention_enforced = enforced;
        self
    }

    #[must_use]
    pub fn with_timestamp_precision(mut self, precision: TimestampPrecision) -> Self {
        self.timestamp_precision = precision;
        self
    }

    #[must_use]
    pub fn with_chunk_points(mut self, points: usize) -> Self {
        self.chunk_points = points.clamp(1, u16::MAX as usize);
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
        self.max_active_partition_heads_per_series = max_heads.max(1);
        self
    }

    /// Sets a global in-memory byte budget for active + sealed chunks.
    ///
    /// When exceeded, the engine applies backpressure by persisting sealed chunks to L0
    /// and evicting the oldest sealed chunks from RAM before admitting new writes.
    #[must_use]
    pub fn with_memory_limit(mut self, bytes: usize) -> Self {
        self.memory_limit_bytes = bytes;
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

    #[must_use]
    #[cfg(test)]
    pub(crate) fn with_wal_enabled(mut self, enabled: bool) -> Self {
        self.wal_enabled = enabled;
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

    #[must_use]
    #[cfg(test)]
    pub(crate) fn with_wal_sync_mode(mut self, mode: WalSyncMode) -> Self {
        self.wal_sync_mode = mode;
        self
    }

    /// Sets WAL replay policy when corruption is encountered mid-log.
    ///
    /// Builders default to [`WalReplayMode::Strict`] so durable startup never silently drops
    /// corrupted WAL history unless salvage is opted into explicitly.
    #[must_use]
    #[cfg(test)]
    pub(crate) fn with_wal_replay_mode(mut self, mode: WalReplayMode) -> Self {
        self.wal_replay_mode = mode;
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
        if self.retention_enforced && !(1..=i64::MAX as u128).contains(&units(self.retention)) {
            return Err(TsinkError::InvalidConfiguration(
                "retention must fit in 1..=i64::MAX timestamp units".into(),
            ));
        }
        if units(self.partition_duration) == 0 {
            return Err(TsinkError::InvalidConfiguration(
                "partition duration must span at least one timestamp unit".into(),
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

    pub(crate) fn chunk_points(&self) -> usize {
        self.chunk_points
    }

    pub(crate) fn data_path(&self) -> Option<&Path> {
        self.data_path.as_deref()
    }

    pub(crate) fn retention(&self) -> Duration {
        self.retention
    }

    pub(crate) fn retention_enforced(&self) -> bool {
        self.retention_enforced
    }

    pub(crate) fn timestamp_precision(&self) -> TimestampPrecision {
        self.timestamp_precision
    }

    pub(crate) fn max_writers(&self) -> usize {
        self.max_writers
    }

    pub(crate) fn write_timeout(&self) -> Duration {
        self.write_timeout
    }

    pub(crate) fn partition_duration(&self) -> Duration {
        self.partition_duration
    }

    pub(crate) fn memory_limit_bytes(&self) -> usize {
        self.memory_limit_bytes
    }

    pub(crate) fn max_active_partition_heads_per_series(&self) -> usize {
        self.max_active_partition_heads_per_series.max(1)
    }

    pub(crate) fn cardinality_limit(&self) -> usize {
        self.cardinality_limit
    }

    pub(crate) fn wal_enabled(&self) -> bool {
        self.wal_enabled
    }

    pub(crate) fn wal_size_limit_bytes(&self) -> usize {
        self.wal_size_limit_bytes
    }

    pub(crate) fn wal_buffer_size(&self) -> usize {
        self.wal_buffer_size
    }

    pub(crate) fn wal_sync_mode(&self) -> WalSyncMode {
        self.wal_sync_mode
    }

    pub(crate) fn wal_replay_mode(&self) -> WalReplayMode {
        self.wal_replay_mode
    }

    pub(crate) fn background_fail_fast(&self) -> bool {
        self.background_fail_fast
    }

    #[cfg(test)]
    pub(crate) fn current_time_override_for_tests(&self) -> Option<i64> {
        self.current_time_override
    }
}
