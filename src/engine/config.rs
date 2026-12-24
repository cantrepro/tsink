use super::*;
#[derive(Debug, Clone)]
pub(super) struct ChunkStorageOptions {
    pub(super) timestamp_precision: TimestampPrecision,
    pub(super) retention_window: i64,
    pub(super) future_skew_window: i64,
    pub(super) retention_enforced: bool,
    pub(super) partition_window: i64,
    pub(super) reject_late_writes: bool,
    pub(super) max_active_partition_heads_per_series: usize,
    pub(super) max_writers: usize,
    pub(super) write_timeout: Duration,
    pub(super) memory_budget_bytes: u64,
    pub(super) cardinality_limit: usize,
    pub(super) wal_size_limit_bytes: u64,
    pub(super) admission_poll_interval: Duration,
    pub(super) compaction_interval: Duration,
    pub(super) background_threads_enabled: bool,
    pub(super) background_fail_fast: bool,
    #[cfg(test)]
    pub(super) current_time_override: Option<i64>,
}

#[cfg(test)]
impl Default for ChunkStorageOptions {
    fn default() -> Self {
        Self {
            background_threads_enabled: true,
            ..Self::from(&Config::default())
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct StoragePathLayout {
    pub(super) numeric_lane_path: Option<PathBuf>,
    pub(super) blob_lane_path: Option<PathBuf>,
    pub(super) series_index_path: Option<PathBuf>,
    pub(super) wal_path: Option<PathBuf>,
}

impl From<&Config> for StoragePathLayout {
    fn from(builder: &Config) -> Self {
        let path = |name: &str| builder.data_path().map(|root| root.join(name));
        Self {
            numeric_lane_path: path(NUMERIC_LANE_ROOT),
            blob_lane_path: path(BLOB_LANE_ROOT),
            series_index_path: path(SERIES_INDEX_FILE_NAME),
            wal_path: path(WAL_DIR_NAME),
        }
    }
}
impl From<&Config> for ChunkStorageOptions {
    fn from(builder: &Config) -> Self {
        let timestamp_precision = builder.timestamp_precision;
        let has_data_path = builder.data_path().is_some();
        Self {
            timestamp_precision,
            retention_window: builder.retention.map_or(i64::MAX, |d| {
                duration_to_timestamp_units(d, timestamp_precision)
            }),
            future_skew_window: duration_to_timestamp_units(
                builder.retention_future_skew,
                timestamp_precision,
            )
            .max(0),
            retention_enforced: builder.retention.is_some(),
            reject_late_writes: builder.reject_late_writes,
            partition_window: duration_to_timestamp_units(
                builder.partition_duration,
                timestamp_precision,
            )
            .max(1),
            max_active_partition_heads_per_series: builder.max_active_partition_heads_per_series,
            max_writers: builder.max_writers,
            write_timeout: builder.write_timeout,
            memory_budget_bytes: builder.memory_budget_bytes.min(u64::MAX as usize) as u64,
            cardinality_limit: builder.cardinality_limit,
            wal_size_limit_bytes: builder.wal_size_limit_bytes.min(u64::MAX as usize) as u64,
            admission_poll_interval: DEFAULT_ADMISSION_POLL_INTERVAL,
            compaction_interval: DEFAULT_COMPACTION_INTERVAL,
            background_threads_enabled: has_data_path,
            background_fail_fast: builder.background_fail_fast,
            #[cfg(test)]
            current_time_override: builder.current_time_override,
        }
    }
}
