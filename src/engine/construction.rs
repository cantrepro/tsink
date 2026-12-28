use super::*;

#[derive(Debug, Default, Clone)]
pub(super) struct PendingPersistedSegmentDiff {
    pub(super) added_roots: BTreeSet<PathBuf>,
    pub(super) removed_roots: BTreeSet<PathBuf>,
}

impl PendingPersistedSegmentDiff {
    pub(super) fn is_empty(&self) -> bool {
        self.added_roots.is_empty() && self.removed_roots.is_empty()
    }

    pub(super) fn record_changes<I, J>(&mut self, added_roots: I, removed_roots: J)
    where
        I: IntoIterator<Item = PathBuf>,
        J: IntoIterator<Item = PathBuf>,
    {
        for root in added_roots {
            self.removed_roots.remove(&root);
            self.added_roots.insert(root);
        }
        for root in removed_roots {
            self.added_roots.remove(&root);
            self.removed_roots.insert(root);
        }
    }

    /// A dirty catalog with no known diff requires a full scan. A later,
    /// successful compaction can only describe its own changes. Do not let
    /// it turn the earlier unknown change back into an incremental update.
    pub(super) fn record_compaction(&mut self, dirty: &AtomicBool, changes: Self) {
        if !dirty.load(Ordering::Acquire) || !self.is_empty() {
            self.merge(changes);
        }
        dirty.store(true, Ordering::Release);
    }

    pub(super) fn merge(&mut self, other: Self) {
        self.record_changes(other.added_roots, other.removed_roots);
    }
}

impl ChunkStorage {
    #[cfg(test)]
    pub(crate) fn new(chunk_point_cap: usize, wal: Option<FramedWal>) -> Self {
        Self::new_with_data_path_and_options(
            chunk_point_cap,
            wal,
            None,
            None,
            1,
            ChunkStorageOptions::default(),
        )
        .expect("failed to initialize chunk storage")
    }

    pub(super) fn new_with_data_path_and_options(
        chunk_point_cap: usize,
        wal: Option<FramedWal>,
        numeric_lane_path: Option<PathBuf>,
        blob_lane_path: Option<PathBuf>,
        next_segment_id: u64,
        options: ChunkStorageOptions,
    ) -> Result<Self> {
        let series_index_path = numeric_lane_path
            .as_deref()
            .or(blob_lane_path.as_deref())
            .and_then(Path::parent)
            .map(|root| root.join(SERIES_INDEX_FILE_NAME));
        let next_segment_id = Arc::new(AtomicU64::new(next_segment_id.max(1)));
        let visibility = Self::build_visibility_state();
        let tombstones = Arc::clone(&visibility.tombstones);
        let compactor = |path: &PathBuf| {
            Compactor::new_with_segment_id_allocator(
                path,
                chunk_point_cap,
                Arc::clone(&next_segment_id),
            )
            .with_tombstones(Arc::clone(&tombstones))
        };
        let catalog = Self::build_catalog_state();
        let memory = Self::build_memory_accounting_state(&options, &catalog);
        let storage = Self {
            catalog,
            chunks: Self::build_chunk_buffer_state(chunk_point_cap),
            visibility,
            persisted: PersistedStorageState {
                persisted_index: RwLock::new(PersistedIndexState::default()),
                persisted_index_dirty: Arc::new(AtomicBool::new(false)),
                pending_persisted_segment_diff: Arc::new(Mutex::new(
                    PendingPersistedSegmentDiff::default(),
                )),
                numeric_compactor: numeric_lane_path.as_ref().map(compactor),
                blob_compactor: blob_lane_path.as_ref().map(compactor),
                numeric_lane_path,
                blob_lane_path,
                series_index_path,
                next_segment_id,
                wal,
            },
            runtime: Self::build_runtime_config_state(&options),
            memory,
            coordination: CoordinationState {
                edit_recovery_required: AtomicBool::new(false),
                post_flush_maintenance_pending: AtomicBool::new(false),
                startup_metadata_reconcile_pending: AtomicBool::new(false),
                lifecycle: Arc::new(AtomicU8::new(STORAGE_OPEN)),
                background_maintenance_lock: Mutex::new(()),
                compaction_lock: Arc::new(Mutex::new(())),
                data_path_process_lock: Mutex::new(None),
            },
            background: Self::build_background_worker_supervision_state(
                options.background_fail_fast,
            ),
            observability: Arc::new(EngineMetrics::default()),
            #[cfg(test)]
            current_time_override: AtomicI64::new(
                options.current_time_override.unwrap_or(i64::MIN),
            ),
            #[cfg(test)]
            persist_test_hooks: PersistTestHooks::default(),
        };

        if storage.memory.accounting_enabled {
            storage.refresh_memory_usage();
        }

        if options.background_threads_enabled {
            storage.start_background_compaction_thread(options.compaction_interval)?;
        }
        Ok(storage)
    }

    fn build_catalog_state() -> CatalogState {
        CatalogState {
            edit_publication: RwLock::new(()),
            registry: RwLock::new(SeriesRegistry::new()),
            pending_series_ids: RwLock::new(BTreeSet::new()),
            retention_candidates: Mutex::new(BTreeSet::new()),
            delta_series_count: AtomicU64::new(0),
            write_txn_shards: std::array::from_fn(|_| Mutex::new(())),
        }
    }

    fn build_chunk_buffer_state(chunk_point_cap: usize) -> ChunkBufferState {
        ChunkBufferState {
            batch_gate: RwLock::new(()),
            active_builders: std::array::from_fn(|_| RwLock::new(HashMap::new())),
            sealed_chunks: std::array::from_fn(|_| RwLock::new(HashMap::new())),
            persisted_chunk_watermarks: RwLock::new(HashMap::new()),
            next_chunk_sequence: AtomicU64::new(1),
            last_memory_sweep: AtomicI64::new(i64::MIN),
            chunk_point_cap: chunk_point_cap.clamp(1, u16::MAX as usize),
        }
    }

    fn build_runtime_config_state(options: &ChunkStorageOptions) -> RuntimeConfigState {
        RuntimeConfigState {
            timestamp_precision: options.timestamp_precision,
            retention_window: options.retention_window.max(0),
            future_skew_window: options.future_skew_window.max(0),
            retention_enforced: options.retention_enforced,
            partition_window: options.partition_window.max(1),
            reject_late_writes: options.reject_late_writes,
            max_active_partition_heads_per_series: options
                .max_active_partition_heads_per_series
                .max(1),
            write_limiter: Semaphore::new(options.max_writers.max(1)),
            write_timeout: options.write_timeout,
            cardinality_limit: options.cardinality_limit,
            wal_size_limit_bytes: options.wal_size_limit_bytes,
            admission_poll_interval: options.admission_poll_interval,
        }
    }

    fn build_memory_accounting_state(
        options: &ChunkStorageOptions,
        catalog: &CatalogState,
    ) -> MemoryAccountingState {
        MemoryAccountingState {
            accounting_enabled: options.memory_budget_bytes != u64::MAX,
            chunk_bytes: AtomicU64::new(0),
            registry_used_bytes: catalog.registry.read().memory_counter(),
            metadata_used_bytes: AtomicU64::new(0),
            persisted_index_used_bytes: AtomicU64::new(0),
            persisted_mmap_used_bytes: AtomicU64::new(0),
            tombstone_used_bytes: AtomicU64::new(0),
            budget_bytes: AtomicU64::new(options.memory_budget_bytes),
            write_reservations: Arc::new(Mutex::new(0)),
            queries: Default::default(),
            backpressure_lock: Mutex::new(()),
            admission_backpressure_lock: Mutex::new(()),
        }
    }

    fn build_background_worker_supervision_state(
        background_fail_fast: bool,
    ) -> BackgroundWorkerSupervisorState {
        BackgroundWorkerSupervisorState {
            compaction_thread: Mutex::new(None),
            flush_thread: Mutex::new(None),
            wal_sync_thread: Mutex::new(None),
            flush_request: Mutex::new(None),
            persisted_refresh_thread: Mutex::new(None),
            fail_fast_enabled: background_fail_fast,
        }
    }
}
