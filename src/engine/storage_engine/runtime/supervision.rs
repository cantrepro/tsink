use super::*;

#[derive(Clone, Copy)]
pub(super) enum BackgroundThreadKind {
    Compaction,
    Flush,
    WalSync,
    PersistedRefresh,
}

impl BackgroundThreadKind {
    const SHUTDOWN_ORDER: [Self; 4] = [
        Self::Compaction,
        Self::Flush,
        Self::PersistedRefresh,
        Self::WalSync,
    ];

    fn panic_error(self, payload: &(dyn std::any::Any + Send)) -> TsinkError {
        let details = if let Some(message) = payload.downcast_ref::<String>() {
            message.clone()
        } else if let Some(message) = payload.downcast_ref::<&str>() {
            (*message).to_string()
        } else {
            "non-string panic payload".to_owned()
        };
        TsinkError::WorkerPanicked {
            worker: self.worker_name(),
            details,
        }
    }

    pub(super) fn spawn(
        self,
        observability: Arc<EngineMetrics>,
        run: impl FnOnce() + Send + 'static,
    ) -> std::io::Result<std::thread::JoinHandle<()>> {
        use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
        std::thread::Builder::new()
            .name(format!("tsink-{}", self.worker_name()))
            .spawn(move || {
                if let Err(payload) = catch_unwind(AssertUnwindSafe(run)) {
                    observability.record_background_worker_error(
                        self.worker_name(),
                        &self.panic_error(&*payload),
                        true,
                    );
                    // Preserve the original payload for the owner joining us.
                    resume_unwind(payload);
                }
            })
    }

    fn worker_name(self) -> &'static str {
        match self {
            Self::Compaction => "compaction",
            Self::Flush => "flush",
            Self::WalSync => "wal_sync",
            Self::PersistedRefresh => "persisted_refresh",
        }
    }
}

impl BackgroundWorkerSupervisorState {
    fn thread_slot(
        &self,
        worker: BackgroundThreadKind,
    ) -> &Mutex<Option<std::thread::JoinHandle<()>>> {
        match worker {
            BackgroundThreadKind::Compaction => &self.compaction_thread,
            BackgroundThreadKind::Flush => &self.flush_thread,
            BackgroundThreadKind::WalSync => &self.wal_sync_thread,
            BackgroundThreadKind::PersistedRefresh => &self.persisted_refresh_thread,
        }
    }

    pub(super) fn install_thread(
        &self,
        worker: BackgroundThreadKind,
        spawn: impl FnOnce() -> Result<Option<std::thread::JoinHandle<()>>>,
    ) -> Result<()> {
        let mut thread = self.thread_slot(worker).lock();
        if thread.is_some() {
            return Ok(());
        }

        *thread = spawn()?;
        Ok(())
    }

    fn has_thread(&self, worker: BackgroundThreadKind) -> bool {
        self.thread_slot(worker).lock().is_some()
    }

    fn request_flush(&self, request: FlushRequest) {
        {
            let mut pending = self.flush_request.lock();
            *pending = (*pending).max(Some(request));
        }
        self.notify_worker(BackgroundThreadKind::Flush);
    }

    pub(in super::super) fn notify_pressure(&self, request: FlushRequest) {
        self.request_flush(request);
        self.notify_worker(BackgroundThreadKind::PersistedRefresh);
    }

    fn notify_worker(&self, worker: BackgroundThreadKind) {
        let thread_slot = self.thread_slot(worker).lock();
        if let Some(thread) = thread_slot.as_ref() {
            thread.thread().unpark();
        }
    }

    fn notify_all_workers(&self) {
        self.notify_worker(BackgroundThreadKind::Compaction);
        self.notify_worker(BackgroundThreadKind::WalSync);
        self.request_flush(FlushRequest::Eligible);
        self.notify_worker(BackgroundThreadKind::PersistedRefresh);
    }

    pub(super) fn take_flush_wakeup_request(&self) -> Option<FlushRequest> {
        self.flush_request.lock().take()
    }

    fn take_thread(&self, worker: BackgroundThreadKind) -> Option<std::thread::JoinHandle<()>> {
        self.thread_slot(worker).lock().take()
    }

    fn join_all_threads(&self) -> Result<()> {
        let mut first_error = None;
        for worker in BackgroundThreadKind::SHUTDOWN_ORDER {
            let Some(handle) = self.take_thread(worker) else {
                continue;
            };
            if handle.thread().id() == std::thread::current().id() {
                continue;
            }
            // Never detach a later worker because an earlier join failed.
            if let Err(payload) = handle.join() {
                first_error.get_or_insert_with(|| worker.panic_error(&*payload));
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

impl ChunkStorage {
    pub(in super::super) fn notify_background_threads(&self) {
        self.background.notify_all_workers();
    }

    pub(in super::super) fn notify_compaction_thread(&self) {
        self.background
            .notify_worker(BackgroundThreadKind::Compaction);
    }

    pub(in super::super) fn notify_flush_thread(&self) {
        self.background.request_flush(FlushRequest::Eligible);
    }

    pub(in super::super) fn notify_persisted_refresh_thread(&self) {
        self.background
            .notify_worker(BackgroundThreadKind::PersistedRefresh);
    }

    pub(in super::super) fn join_background_threads(&self) -> Result<()> {
        self.background.join_all_threads()
    }

    pub(in super::super) fn has_persisted_refresh_thread(&self) -> bool {
        self.background
            .has_thread(BackgroundThreadKind::PersistedRefresh)
    }

    pub(in super::super) fn start_close_transition(&self) -> Result<()> {
        if self
            .coordination
            .lifecycle
            .compare_exchange(
                STORAGE_OPEN,
                STORAGE_CLOSING,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err()
        {
            return Err(TsinkError::StorageClosed);
        }

        self.notify_background_threads();
        Ok(())
    }

    pub(in super::super) fn finish_close_transition(&self, close_result: Result<()>) -> Result<()> {
        if let Err(error) = close_result {
            self.coordination
                .lifecycle
                .store(STORAGE_OPEN, Ordering::SeqCst);
            self.notify_background_threads();
            return Err(error);
        }
        self.stop_workers_and_release()
    }

    pub(in super::super) fn stop_workers_and_release(&self) -> Result<()> {
        self.coordination
            .lifecycle
            .store(STORAGE_CLOSED, Ordering::SeqCst);
        self.notify_background_threads();
        let joined = self.join_background_threads();
        if let Some(wal) = &self.persisted.wal {
            wal.close_writer();
        }
        self.release_data_path_process_lock();
        joined
    }

    pub(crate) fn shutdown_on_drop(&self) {
        use std::panic::{catch_unwind, AssertUnwindSafe};
        if self.coordination.lifecycle.load(Ordering::Acquire) == STORAGE_CLOSED {
            return;
        }
        // A panicking host callback (for example a tracing subscriber) must
        // neither trigger a second unwind nor strand workers during Drop.
        let _ = catch_unwind(AssertUnwindSafe(|| self.close()));
        if self.coordination.lifecycle.load(Ordering::Acquire) != STORAGE_CLOSED {
            let _ = catch_unwind(AssertUnwindSafe(|| self.stop_workers_and_release()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn test_background_supervisor() -> BackgroundWorkerSupervisorState {
        BackgroundWorkerSupervisorState {
            compaction_thread: Mutex::new(None),
            flush_thread: Mutex::new(None),
            wal_sync_thread: Mutex::new(None),
            flush_request: Mutex::new(None),
            persisted_refresh_thread: Mutex::new(None),
            fail_fast_enabled: false,
        }
    }

    #[test]
    fn flush_notifications_record_explicit_wakeup_requests() {
        let supervisor = test_background_supervisor();

        assert_eq!(supervisor.take_flush_wakeup_request(), None);
        supervisor.request_flush(FlushRequest::Eligible);
        assert_eq!(
            supervisor.take_flush_wakeup_request(),
            Some(FlushRequest::Eligible)
        );
        supervisor.notify_pressure(FlushRequest::IncludeCurrent);
        supervisor.request_flush(FlushRequest::Eligible);
        assert_eq!(
            supervisor.take_flush_wakeup_request(),
            Some(FlushRequest::IncludeCurrent)
        );
        assert_eq!(supervisor.take_flush_wakeup_request(), None);
    }

    #[test]
    fn background_worker_slots_install_only_once() {
        let supervisor = test_background_supervisor();
        let spawn_count = AtomicUsize::new(0);

        supervisor
            .install_thread(BackgroundThreadKind::Flush, || {
                spawn_count.fetch_add(1, Ordering::SeqCst);
                Ok(Some(std::thread::spawn(|| {})))
            })
            .unwrap();
        supervisor
            .install_thread(BackgroundThreadKind::Flush, || {
                spawn_count.fetch_add(1, Ordering::SeqCst);
                Ok(Some(std::thread::spawn(|| {})))
            })
            .unwrap();

        assert_eq!(spawn_count.load(Ordering::SeqCst), 1);
        supervisor.join_all_threads().unwrap();
    }

    #[test]
    fn join_errors_include_worker_name() {
        let supervisor = test_background_supervisor();

        supervisor
            .install_thread(BackgroundThreadKind::Compaction, || {
                Ok(Some(std::thread::spawn(|| panic!("boom"))))
            })
            .unwrap();

        let err = supervisor.join_all_threads().unwrap_err();
        assert!(matches!(
            err,
            TsinkError::WorkerPanicked {
                worker: "compaction",
                ..
            }
        ));
        assert_eq!(err.to_string(), "compaction worker panicked: boom");
    }
}
