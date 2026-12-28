use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::engine::storage_engine::{ChunkStorage, CreationPolicy};
use crate::engine::wal::WalSyncMode;
use crate::storage::{
    TimestampPrecision, DEFAULT_CHUNK_POINTS, DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
};
use crate::{Database, Result, TsinkError};

/// When inserts into a persistent database are acknowledged.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Durability {
    /// Synchronize each batch and its commit marker before returning success.
    #[default]
    Sync,
    /// Flush to the operating system and group writes for synchronization.
    /// A timer synchronizes outstanding writes even if no further writes arrive.
    /// Scheduling and I/O can delay completion. A crash can lose writes since
    /// the last completed sync. Call [`Database::sync`] to wait explicitly.
    Periodic(Duration),
    /// Skip logging. Points remain vulnerable until a successful [`Database::flush`],
    /// [`Database::sync`] or [`Database::close`].
    NoWal,
}

/// Options for new database handles. Retention and resource limits are opt-in.
/// The default timestamp unit is a nanosecond.
///
/// ```
/// # fn main() -> tsink::Result<()> {
/// use std::time::Duration;
/// use tsink::{Config, TimestampPrecision};
/// let db = Config::new()
///     .with_timestamp_precision(TimestampPrecision::Seconds)
///     .with_retention(Duration::from_secs(86_400))
///     .with_cardinality_limit(10_000)
///     .in_memory()?;
/// db.close()
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct Config {
    data_path: Option<PathBuf>,
    pub(crate) retention: Option<Duration>,
    pub(crate) retention_future_skew: Duration,
    pub(crate) reject_late_writes: bool,
    pub(crate) timestamp_precision: TimestampPrecision,
    pub(crate) chunk_points: usize,
    pub(crate) max_writers: usize,
    pub(crate) write_timeout: Duration,
    pub(crate) partition_duration: Duration,
    pub(crate) max_active_partition_heads_per_series: usize,
    pub(crate) memory_budget_bytes: usize,
    pub(crate) query_memory_budget_bytes: usize,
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
            retention_future_skew: Duration::ZERO,
            reject_late_writes: false,
            timestamp_precision: TimestampPrecision::Nanoseconds,
            chunk_points: DEFAULT_CHUNK_POINTS,
            max_writers: std::thread::available_parallelism().map_or(1, usize::from),
            write_timeout: Duration::from_secs(30),
            partition_duration: Duration::from_secs(3600),
            max_active_partition_heads_per_series: DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
            memory_budget_bytes: usize::MAX,
            query_memory_budget_bytes: usize::MAX,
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
    /// The engine resolves relative paths and parent links once at open.
    /// Use a dedicated directory outside any existing database. A link at
    /// the database root is rejected.
    pub fn open(self, path: impl AsRef<Path>) -> Result<Database> {
        Ok(Database::from_storage(self.with_data_path(path).build()?))
    }

    /// Open an initialized database, including one with no samples.
    ///
    /// Requires the existing directory, database identity and lock file.
    /// Missing parents and empty directories are left untouched. As with
    /// [`open`](Self::open), the database is locked exclusively and writable.
    /// Recovery can replay the log, repair indexes and remove staged files.
    /// Restore a snapshot into a separate directory to inspect a backup.
    pub fn open_existing(self, path: impl AsRef<Path>) -> Result<Database> {
        let storage = self
            .with_data_path(path)
            .build_with_policy(CreationPolicy::ExistingOnly)?;
        Ok(Database::from_storage(storage))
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

    /// Start with the same settings as [`Config::default`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub(crate) fn with_data_path(mut self, path: impl AsRef<Path>) -> Self {
        self.data_path = Some(path.as_ref().to_path_buf());
        self
    }

    /// Hide points older than this duration and reject writes before the cutoff.
    /// The cutoff is inclusive and uses wall time by default. A sensor with
    /// a fast clock cannot expire other sensors' samples. Physical cleanup
    /// always uses wall time. An in-memory database runs cleanup during
    /// writes and on [flush](crate::Database::flush) or [sync](crate::Database::sync).
    /// The duration must contain at least one whole timestamp unit.
    #[must_use]
    pub fn with_retention(mut self, retention: Duration) -> Self {
        self.retention = Some(retention);
        self
    }

    /// Let visible future samples advance the retention cutoff by at most
    /// this duration. Zero (the default) uses wall time alone. Applications
    /// that need the earlier data-dependent policy can set 15 minutes.
    /// With a nonzero allowance, removing a future sample may reveal older data.
    #[must_use]
    pub fn with_retention_future_skew(mut self, allowance: Duration) -> Self {
        self.retention_future_skew = allowance;
        self
    }

    /// Choose the unit for timestamps and query intervals. Reopen a persistent
    /// database with the original unit. No automatic rescaling takes place.
    #[must_use]
    pub fn with_timestamp_precision(mut self, precision: TimestampPrecision) -> Self {
        self.timestamp_precision = precision;
        self
    }

    /// Seal a chunk after this many points, from 1 to 65,535 (default 2,048).
    /// Large variable-size values and explicit flushes can seal it earlier.
    #[must_use]
    pub fn with_chunk_points(mut self, points: usize) -> Self {
        self.chunk_points = points;
        self
    }

    /// Limit simultaneous writers. Zero chooses the default, the available
    /// parallelism reported by the operating system or one if unavailable.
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

    /// Set the admission wait for a writer permit (default 30 seconds).
    /// Filesystem work after admission can take longer.
    #[must_use]
    pub fn with_write_timeout(mut self, timeout: Duration) -> Self {
        self.write_timeout = timeout;
        self
    }

    /// Group active chunks into time partitions of this width (default one hour).
    /// Boundaries align to multiples of the width on both sides of timestamp zero.
    #[must_use]
    pub fn with_partition_duration(mut self, duration: Duration) -> Self {
        self.partition_duration = duration;
        self
    }

    /// Sets the maximum number of simultaneously open partition heads per series.
    ///
    /// The engine keeps a bounded set of open partition heads per series. When a write
    /// advances into a newer partition and the bound is full, the oldest open partition
    /// head is sealed to make room. The same rule applies to older partitions
    /// by default, allowing out-of-order backfills at bounded fanout.
    #[must_use]
    pub fn with_max_active_partition_heads_per_series(mut self, max_heads: usize) -> Self {
        self.max_active_partition_heads_per_series = max_heads;
        self
    }

    /// Reject writes that require a partition older than every open head
    /// when the head limit is full. By default the engine seals the oldest
    /// head so a historical write can proceed. This never changes WAL replay.
    /// An explicit [flush](crate::Database::flush) releases all head slots.
    #[must_use]
    pub fn with_reject_late_writes(mut self, reject: bool) -> Self {
        self.reject_late_writes = reject;
        self
    }

    /// Set an estimated storage budget in bytes. The default is unlimited.
    ///
    /// The budget includes active and sealed chunks, series and label indexes,
    /// visibility metadata and masks. Virtual segment mappings are reported
    /// separately by [`crate::Stats::mapped_bytes`]. On Windows the segment
    /// buffers are heap allocations and count toward this budget.
    ///
    /// This controls write admission. A write may trigger a flush, wait for
    /// space or fail with [`crate::TsinkError::MemoryBudgetExceeded`]. If the
    /// batch's estimated growth, including any new series keys, exceeds the
    /// budget, admission rejects it without waiting for a flush. A database
    /// larger than this budget can still open for reads. Writers reserve
    /// estimated growth before publication. Cache growth, allocator overhead,
    /// temporary buffers, concurrent maintenance and differences between
    /// estimated and actual usage can still take process memory above this
    /// setting.
    #[must_use]
    pub fn with_memory_budget(mut self, bytes: usize) -> Self {
        self.memory_budget_bytes = bytes;
        self
    }

    /// Limit estimated memory held by simultaneous point reads and iterators.
    /// Separate from the storage budget and unlimited by default. A query
    /// that would exceed the limit fails with
    /// [`crate::TsinkError::QueryMemoryBudgetExceeded`].
    ///
    /// This includes snapshots, decoded runs, exact median buffers and
    /// results during collection. Shared inputs may be counted by multiple
    /// readers. Fully masked ranges are skipped. Partially visible chunks
    /// can still require a full decode. The budget excludes virtual mappings,
    /// allocator overhead, metadata-only searches and results once returned
    /// to the caller.
    #[must_use]
    pub fn with_query_memory_budget(mut self, bytes: usize) -> Self {
        self.query_memory_budget_bytes = bytes;
        self
    }

    /// Sets a hard upper bound for total series cardinality.
    ///
    /// New metric+label combinations are rejected once the limit is reached.
    /// With a finite limit and retention, physical expiry of the final point
    /// can free the slot and its type binding. Permanent masks keep the slot.
    /// [`Database::flush`] runs pending cleanup before a retry.
    #[must_use]
    pub fn with_cardinality_limit(mut self, series: usize) -> Self {
        self.cardinality_limit = series;
        self
    }

    /// Limit the bytes of log records admitted across all active WAL segments.
    ///
    /// Includes series definitions and frame headers. A batch larger than
    /// the limit is rejected without waiting for a flush. Other batches may
    /// wait for earlier records to retire. Reserve separate disk space for
    /// the commit marker, staged files and compacted segments.
    /// The default (`usize::MAX`) disables the limit.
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
        self.build_with_policy(CreationPolicy::CreateOrOpen)
    }

    fn build_with_policy(mut self, policy: CreationPolicy) -> Result<Arc<ChunkStorage>> {
        if let Some(path) = &mut self.data_path {
            *path = crate::engine::fs_utils::absolute_root(path)?;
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
        if units(self.retention_future_skew) > i64::MAX as u128 {
            return Err(TsinkError::InvalidConfiguration(
                "retention future skew exceeds i64::MAX timestamp units".into(),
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
        crate::engine::build_storage(self, policy)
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
