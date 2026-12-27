use super::{
    Arc, AtomicU8, BackgroundWorkerSupervisorState, ChunkStorage, Duration, EngineMetrics,
    FlushRequest, Instant, Mutex, Ordering, Result, TsinkError, DEFAULT_FLUSH_INTERVAL,
    STORAGE_CLOSED, STORAGE_CLOSING, STORAGE_OPEN,
};

#[path = "runtime/supervision.rs"]
mod supervision;

use self::supervision::BackgroundThreadKind;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FlushPipelinePolicy {
    Foreground,
    BackgroundEligibleOnly,
    BackgroundBounded,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BackgroundWorkerFlow {
    Continue,
    Pause(Duration),
    Exit,
}

enum BackgroundWorkerPass<G> {
    Ready(G),
    Pause(Duration),
    Exit,
}

struct BackgroundWorkerControl<'a> {
    lifecycle: &'a AtomicU8,
    observability: &'a EngineMetrics,
    fail_fast_enabled: bool,
}

impl<'a> BackgroundWorkerControl<'a> {
    fn new(
        lifecycle: &'a AtomicU8,
        observability: &'a EngineMetrics,
        fail_fast_enabled: bool,
    ) -> Self {
        Self {
            lifecycle,
            observability,
            fail_fast_enabled,
        }
    }

    fn for_storage(storage: &'a ChunkStorage) -> Self {
        Self::new(
            &storage.coordination.lifecycle,
            storage.observability.as_ref(),
            storage.background.fail_fast_enabled,
        )
    }

    fn flow_for_state(
        lifecycle_state: u8,
        fail_fast_triggered: bool,
        pause_duration: Duration,
    ) -> BackgroundWorkerFlow {
        match lifecycle_state {
            STORAGE_OPEN => {
                if fail_fast_triggered {
                    BackgroundWorkerFlow::Exit
                } else {
                    BackgroundWorkerFlow::Continue
                }
            }
            STORAGE_CLOSED => BackgroundWorkerFlow::Exit,
            _ => BackgroundWorkerFlow::Pause(pause_duration),
        }
    }

    fn flow(&self, pause_duration: Duration) -> BackgroundWorkerFlow {
        Self::flow_for_state(
            self.lifecycle.load(Ordering::SeqCst),
            self.observability
                .health
                .fail_fast_triggered
                .load(Ordering::SeqCst),
            pause_duration,
        )
    }

    fn handle_result<T>(&self, worker: &'static str, result: Result<T>) -> BackgroundWorkerFlow {
        match result {
            Ok(_) => BackgroundWorkerFlow::Continue,
            Err(err) => {
                ChunkStorage::record_background_worker_error(
                    worker,
                    &err,
                    self.observability,
                    self.fail_fast_enabled,
                );
                if self.fail_fast_enabled {
                    BackgroundWorkerFlow::Exit
                } else {
                    BackgroundWorkerFlow::Continue
                }
            }
        }
    }
}

// Keep small logged writes in the current head across worker ticks.
// Sealed chunks and old partitions are still eligible on every tick.
const WAL_HEAD_TICKS: u32 = 20;
const WAL_HEAD_BYTES: u64 = 4 * 1024 * 1024;
const COMPACTION_BURST_PASSES: usize = 8;

struct FlushWorkerSchedule {
    interval: Duration,
    next_tick: Instant,
    next_bounded_flush_at: Instant,
}

impl FlushWorkerSchedule {
    fn new(interval: Duration) -> Self {
        let now = Instant::now();
        Self {
            interval,
            next_tick: now + interval,
            next_bounded_flush_at: now + interval * WAL_HEAD_TICKS,
        }
    }

    fn park_until_due(&self) {
        let now = Instant::now();
        if now < self.next_tick {
            std::thread::park_timeout(self.next_tick.saturating_duration_since(now));
        }
    }

    fn policy_for_storage(
        &mut self,
        now: Instant,
        storage: &ChunkStorage,
    ) -> Option<FlushPipelinePolicy> {
        let request = storage.background.take_flush_wakeup_request();
        let small_log = storage
            .persisted
            .wal
            .as_ref()
            .is_some_and(|wal| wal.total_size_bytes() < WAL_HEAD_BYTES);
        self.next_policy(now, request, small_log)
    }

    fn next_policy(
        &mut self,
        now: Instant,
        request: Option<FlushRequest>,
        small_log: bool,
    ) -> Option<FlushPipelinePolicy> {
        if now >= self.next_tick || request == Some(FlushRequest::IncludeCurrent) {
            self.next_tick = now + self.interval;
            if !small_log || request.is_some() || now >= self.next_bounded_flush_at {
                self.next_bounded_flush_at = now + self.interval * WAL_HEAD_TICKS;
                return Some(FlushPipelinePolicy::BackgroundBounded);
            }
        } else if request.is_some() {
            // First relieve pressure with sealed and non-current data.
            // Include the live head by the next tick if that was insufficient.
            self.next_bounded_flush_at = self.next_bounded_flush_at.min(self.next_tick);
        } else {
            return None;
        }
        Some(FlushPipelinePolicy::BackgroundEligibleOnly)
    }
}

impl ChunkStorage {
    fn begin_background_worker_pass<G, L>(
        control: &BackgroundWorkerControl<'_>,
        pause_duration: Duration,
        acquire_guard: L,
    ) -> BackgroundWorkerPass<G>
    where
        L: FnOnce() -> G,
    {
        match control.flow(pause_duration) {
            BackgroundWorkerFlow::Continue => {}
            BackgroundWorkerFlow::Pause(duration) => {
                return BackgroundWorkerPass::Pause(duration);
            }
            BackgroundWorkerFlow::Exit => return BackgroundWorkerPass::Exit,
        }

        let guard = acquire_guard();
        match control.flow(pause_duration) {
            BackgroundWorkerFlow::Continue => BackgroundWorkerPass::Ready(guard),
            BackgroundWorkerFlow::Pause(duration) => BackgroundWorkerPass::Pause(duration),
            BackgroundWorkerFlow::Exit => BackgroundWorkerPass::Exit,
        }
    }

    fn run_background_worker_pass<G, L, F>(
        control: &BackgroundWorkerControl<'_>,
        worker: &'static str,
        pause_duration: Duration,
        acquire_guard: L,
        run: F,
    ) -> BackgroundWorkerFlow
    where
        L: FnOnce() -> G,
        F: FnOnce() -> Result<()>,
    {
        match Self::begin_background_worker_pass(control, pause_duration, acquire_guard) {
            BackgroundWorkerPass::Ready(_guard) => control.handle_result(worker, run()),
            BackgroundWorkerPass::Pause(duration) => BackgroundWorkerFlow::Pause(duration),
            BackgroundWorkerPass::Exit => BackgroundWorkerFlow::Exit,
        }
    }

    pub(super) fn start_background_compaction_thread(
        &self,
        compaction_interval: Duration,
    ) -> Result<()> {
        self.background
            .install_thread(BackgroundThreadKind::Compaction, || {
                let lifecycle = Arc::downgrade(&self.coordination.lifecycle);
                let compaction_lock = Arc::clone(&self.coordination.compaction_lock);
                let numeric_compactor = self.persisted.numeric_compactor.clone();
                let blob_compactor = self.persisted.blob_compactor.clone();
                let persisted_index_dirty = Arc::clone(&self.persisted.persisted_index_dirty);
                let pending_persisted_segment_diff =
                    Arc::clone(&self.persisted.pending_persisted_segment_diff);
                let observability = Arc::clone(&self.observability);
                let background_fail_fast = self.background.fail_fast_enabled;
                if numeric_compactor.is_none() && blob_compactor.is_none() {
                    return Ok(None);
                }

                let handle = BackgroundThreadKind::Compaction.spawn(
                    Arc::clone(&observability),
                    move || {
                        let mut delay = compaction_interval;
                        let mut passes = 0;
                        loop {
                            if !delay.is_zero() {
                                std::thread::park_timeout(delay);
                            }

                            let Some(lifecycle) = lifecycle.upgrade() else {
                                break;
                            };

                            let control = BackgroundWorkerControl::new(
                                lifecycle.as_ref(),
                                observability.as_ref(),
                                background_fail_fast,
                            );
                            let mut progressed = false;
                            match Self::run_background_worker_pass(
                                &control,
                                "compaction",
                                compaction_interval,
                                || Self::lock_compaction_gate(compaction_lock.as_ref()),
                                || {
                                    progressed = Self::compact_and_record(
                                        numeric_compactor.as_ref(),
                                        blob_compactor.as_ref(),
                                        &observability,
                                        &pending_persisted_segment_diff,
                                        &persisted_index_dirty,
                                    )?;
                                    Ok(())
                                },
                            ) {
                                BackgroundWorkerFlow::Continue | BackgroundWorkerFlow::Pause(_) => {
                                }
                                BackgroundWorkerFlow::Exit => break,
                            }
                            // Release the gate and recheck the lifecycle between passes.
                            // Give flush and refresh workers a turn even under backlog.
                            if !progressed {
                                passes = 0;
                                delay = compaction_interval;
                            } else if passes + 1 >= COMPACTION_BURST_PASSES {
                                passes = 0;
                                delay = compaction_interval.min(DEFAULT_FLUSH_INTERVAL);
                            } else {
                                passes += 1;
                                delay = Duration::ZERO;
                            }
                        }
                    },
                )?;

                Ok(Some(handle))
            })
    }

    pub(super) fn start_periodic_wal_sync(self: &Arc<Self>) -> Result<()> {
        if !self
            .persisted
            .wal
            .as_ref()
            .is_some_and(|wal| wal.periodic())
        {
            return Ok(());
        }
        let weak = Arc::downgrade(self);
        self.background
            .install_thread(BackgroundThreadKind::WalSync, || {
                let handle = BackgroundThreadKind::WalSync.spawn(
                    Arc::clone(&self.observability),
                    move || {
                        while let Some(storage) = weak.upgrade() {
                            let control = BackgroundWorkerControl::for_storage(&storage);
                            let delay = match control.flow(DEFAULT_FLUSH_INTERVAL) {
                                BackgroundWorkerFlow::Exit => break,
                                BackgroundWorkerFlow::Pause(duration) => Some(duration),
                                BackgroundWorkerFlow::Continue => {
                                    let Some(wal) = storage.persisted.wal.as_ref() else {
                                        break;
                                    };
                                    match wal.sync_when_due() {
                                        Ok(delay) => delay,
                                        Err(error) => {
                                            if control.handle_result::<()>("wal_sync", Err(error))
                                                == BackgroundWorkerFlow::Exit
                                            {
                                                break;
                                            }
                                            Some(DEFAULT_FLUSH_INTERVAL)
                                        }
                                    }
                                }
                            };
                            drop(storage);
                            match delay {
                                // Some platforms have a shorter timer range
                                // than Duration. Long waits can be rechecked.
                                Some(d) => {
                                    std::thread::park_timeout(d.min(Duration::from_secs(86_400)))
                                }
                                None => std::thread::park(),
                            }
                        }
                    },
                )?;
                Ok(Some(handle))
            })
    }

    fn spawn_background_flush_thread(
        storage: std::sync::Weak<Self>,
        observability: Arc<EngineMetrics>,
        flush_interval: Duration,
    ) -> Result<Option<std::thread::JoinHandle<()>>> {
        let handle = BackgroundThreadKind::Flush.spawn(observability, move || {
            let mut schedule = FlushWorkerSchedule::new(flush_interval);
            loop {
                schedule.park_until_due();

                let Some(storage) = storage.upgrade() else {
                    break;
                };

                let Some(policy) = schedule.policy_for_storage(Instant::now(), &storage) else {
                    continue;
                };

                let control = BackgroundWorkerControl::for_storage(storage.as_ref());
                let flush_result = Self::run_background_worker_pass(
                    &control,
                    "flush",
                    flush_interval,
                    || storage.background_maintenance_gate(),
                    || storage.flush_pipeline_once_with_policy(policy),
                );
                match flush_result {
                    BackgroundWorkerFlow::Continue | BackgroundWorkerFlow::Pause(_) => {}
                    BackgroundWorkerFlow::Exit => break,
                }
            }
        })?;

        Ok(Some(handle))
    }

    pub(super) fn start_background_flush_thread(
        self: &Arc<Self>,
        flush_interval: Duration,
    ) -> Result<()> {
        if !self.persisted.has_lanes() {
            return Ok(());
        }

        self.background
            .install_thread(BackgroundThreadKind::Flush, || {
                Self::spawn_background_flush_thread(
                    Arc::downgrade(self),
                    Arc::clone(&self.observability),
                    flush_interval,
                )
            })
    }

    fn spawn_background_persisted_refresh_thread(
        storage: std::sync::Weak<Self>,
        observability: Arc<EngineMetrics>,
    ) -> Result<Option<std::thread::JoinHandle<()>>> {
        let handle = BackgroundThreadKind::PersistedRefresh.spawn(observability, move || loop {
            let Some(storage) = storage.upgrade() else {
                break;
            };

            let interval = DEFAULT_FLUSH_INTERVAL;
            let park_duration = 'pass: {
                let control = BackgroundWorkerControl::for_storage(storage.as_ref());
                let maintenance_pass =
                    Self::begin_background_worker_pass(&control, interval, || {
                        storage.background_maintenance_gate()
                    });
                let maintenance_guard = match maintenance_pass {
                    BackgroundWorkerPass::Ready(guard) => guard,
                    BackgroundWorkerPass::Pause(duration) => break 'pass Some(duration),
                    BackgroundWorkerPass::Exit => break 'pass None,
                };

                match control.handle_result(
                    "flush_maintenance",
                    storage.run_post_flush_maintenance_if_pending(),
                ) {
                    BackgroundWorkerFlow::Continue => {}
                    BackgroundWorkerFlow::Pause(duration) => {
                        drop(maintenance_guard);
                        break 'pass Some(duration);
                    }
                    BackgroundWorkerFlow::Exit => {
                        drop(maintenance_guard);
                        break 'pass None;
                    }
                }

                let park_duration = match control.handle_result(
                    "persisted_refresh",
                    storage.sync_persisted_segments_from_disk_if_dirty(),
                ) {
                    BackgroundWorkerFlow::Continue => Some(interval),
                    BackgroundWorkerFlow::Pause(duration) => Some(duration),
                    BackgroundWorkerFlow::Exit => None,
                };
                drop(maintenance_guard);
                park_duration
            };

            drop(storage);
            let Some(park_duration) = park_duration else {
                break;
            };
            std::thread::park_timeout(park_duration);
        })?;

        Ok(Some(handle))
    }

    pub(super) fn start_background_persisted_refresh_thread(self: &Arc<Self>) -> Result<()> {
        if !self.persisted.has_lanes() {
            return Ok(());
        }

        self.background
            .install_thread(BackgroundThreadKind::PersistedRefresh, || {
                Self::spawn_background_persisted_refresh_thread(
                    Arc::downgrade(self),
                    Arc::clone(&self.observability),
                )
            })
    }

    fn record_background_worker_error(
        worker: &'static str,
        error: &TsinkError,
        observability: &EngineMetrics,
        fail_fast_enabled: bool,
    ) {
        observability.record_background_worker_error(worker, error, fail_fast_enabled);
        tracing::error!(
            worker = worker,
            fail_fast_enabled,
            error = %error,
            "Background worker execution failed"
        );
    }

    pub(super) fn flush_pipeline_once(&self) -> Result<()> {
        self.flush_pipeline_once_with_policy(FlushPipelinePolicy::Foreground)
    }

    #[cfg(test)]
    pub(super) fn background_flush_pipeline_once(&self) -> Result<()> {
        self.flush_pipeline_once_with_policy(FlushPipelinePolicy::BackgroundBounded)
    }

    fn flush_pipeline_once_with_policy(&self, policy: FlushPipelinePolicy) -> Result<()> {
        if !self.persisted.has_lanes() {
            if let Some(retention) = self.memory_retention() {
                retention.reclaim_now()?;
            }
            // Release the same partition slots as a disk flush, including
            // empty heads left at exact chunk boundaries.
            if policy == FlushPipelinePolicy::Foreground {
                self.flush_all_active()?;
                // Writers are drained, so no empty builder can be a pending
                // lane reservation. Retention alone must preserve those.
                self.prune_empty_active_series();
            }
            return Ok(());
        }
        let sealed_through = match policy {
            FlushPipelinePolicy::Foreground => self.flush_all_active(),
            FlushPipelinePolicy::BackgroundEligibleOnly => self.flush_background_eligible_active(),
            FlushPipelinePolicy::BackgroundBounded => self.flush_background_bounded_active(),
        }?;
        if self.persist_segment_through(sealed_through)?
            && self.persisted.persisted_index.read().segments_by_root.len()
                >= crate::engine::compactor::DEFAULT_L0_TRIGGER
        {
            self.notify_compaction_thread();
        }
        self.schedule_post_flush_maintenance()?;
        if self.persisted.persisted_index_dirty.load(Ordering::Acquire) {
            self.notify_persisted_refresh_thread();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn background_worker_control_uses_shared_lifecycle_flow() {
        let pause = Duration::from_secs(3);

        assert_eq!(
            BackgroundWorkerControl::flow_for_state(STORAGE_OPEN, false, pause),
            BackgroundWorkerFlow::Continue
        );
        assert_eq!(
            BackgroundWorkerControl::flow_for_state(STORAGE_CLOSING, false, pause),
            BackgroundWorkerFlow::Pause(pause)
        );
        assert_eq!(
            BackgroundWorkerControl::flow_for_state(STORAGE_CLOSED, false, pause),
            BackgroundWorkerFlow::Exit
        );
        assert_eq!(
            BackgroundWorkerControl::flow_for_state(STORAGE_OPEN, true, pause),
            BackgroundWorkerFlow::Exit
        );
    }

    #[test]
    fn background_worker_pass_rechecks_lifecycle_after_guard_acquisition() {
        let lifecycle = AtomicU8::new(STORAGE_OPEN);
        let observability = EngineMetrics::default();
        let control = BackgroundWorkerControl::new(&lifecycle, &observability, false);

        let pass =
            ChunkStorage::begin_background_worker_pass(&control, Duration::from_secs(1), || {
                lifecycle.store(STORAGE_CLOSED, Ordering::SeqCst);
            });

        assert!(matches!(pass, BackgroundWorkerPass::Exit));
    }

    #[test]
    fn small_logged_writes_share_segments_while_unlogged_heads_flush_each_tick() -> Result<()> {
        use crate::{Config, DataPoint, Durability, Row};
        for policy in [
            Durability::Sync,
            Durability::Periodic(Duration::from_secs(60)),
            Durability::NoWal,
        ] {
            let dir = tempfile::tempdir()?;
            let storage = super::super::bootstrap::open(
                Config::new()
                    .with_data_path(dir.path())
                    .with_durability(policy),
                false,
            )?;
            // Advance only the schedule. The actual write, flush and reopen
            // paths are used without depending on scheduler timing in CI.
            let mut schedule = FlushWorkerSchedule::new(DEFAULT_FLUSH_INTERVAL);
            for tick in 1..=41 {
                storage.insert_rows(&[Row::new("sensor", DataPoint::new(tick, tick))])?;
                let mode = schedule
                    .policy_for_storage(schedule.next_tick, &storage)
                    .unwrap();
                storage.flush_pipeline_once_with_policy(mode)?;
                let expected = if policy == Durability::NoWal {
                    tick
                } else {
                    tick / 20
                };
                assert_eq!(
                    storage.stats().segments,
                    expected as usize,
                    "{policy:?}, tick {tick}"
                );
            }
            storage.flush()?;
            assert_eq!(storage.stats().wal_bytes, 0);
            storage.close()?;
            let reopened = crate::Database::open(dir.path())?;
            assert_eq!(reopened.query("sensor").collect()?.len(), 41);
            reopened.close()?;
        }
        Ok(())
    }

    #[test]
    fn flush_worker_schedule_distinguishes_explicit_and_bounded_runs() {
        let interval = Duration::from_millis(10);
        let mut schedule = FlushWorkerSchedule::new(interval);
        let now = Instant::now();

        schedule.next_tick = now + interval;
        assert_eq!(
            schedule.next_policy(now, Some(FlushRequest::Eligible), true),
            Some(FlushPipelinePolicy::BackgroundEligibleOnly)
        );
        assert_eq!(schedule.next_bounded_flush_at, now + interval);

        let bounded_at = now + interval;
        assert_eq!(
            schedule.next_policy(bounded_at, None, true),
            Some(FlushPipelinePolicy::BackgroundBounded)
        );
        assert_eq!(schedule.next_tick, bounded_at + interval);

        let before_deadline = bounded_at + Duration::from_millis(1);
        assert_eq!(schedule.next_policy(before_deadline, None, true), None);
    }
}
