//! One WAL transaction spans the new series definitions and the samples
//! frame. The writer guard is held through the in-memory handoff. Only
//! complete, synchronized batches advance the boundary used during recovery.

use super::segments::{create_segment, next_segment_id, publish_marker};
use super::*;

pub(in crate::engine) struct LogicalWalWrite<'a> {
    wal: &'a FramedWal,
    writer: MutexGuard<'a, Writer>,
    pending: Boundary,
    pending_suffix: Option<Boundary>,
    segment: u64,
    start_len: u64,
    len: u64,
    dirty: bool,
    persisted: bool,
    synced: bool,
    closed: bool,
}

fn invalid(reason: &str) -> TsinkError {
    TsinkError::Wal {
        operation: "logical write".into(),
        details: reason.into(),
    }
}

// A previous marker may have been renamed, but the operation waiting
// for that marker has not started. Do not report it as installed.
fn prior_sync_failure(error: TsinkError) -> TsinkError {
    match error {
        TsinkError::CommitUncertain { path, source } => TsinkError::Wal {
            operation: "sync prior writes".into(),
            details: format!(
                "Current operation was not published. Retry sync for earlier writes at {path:?}. {source}"
            ),
        },
        other => other,
    }
}

impl LogicalWalWrite<'_> {
    pub(in crate::engine) fn append_series_definition_payload(
        &mut self,
        payload: &[u8],
    ) -> Result<()> {
        self.append_frame(FRAME_TYPE_SERIES_DEF, payload)
    }

    pub(in crate::engine) fn append_samples_payload(&mut self, payload: &[u8]) -> Result<()> {
        if payload.is_empty() {
            return Err(invalid("empty samples frame"));
        }
        self.append_frame(FRAME_TYPE_SAMPLES, payload)
    }

    fn append_frame(&mut self, frame_type: u8, payload: &[u8]) -> Result<()> {
        if self.closed || self.persisted {
            return Err(invalid("write already finalized"));
        }
        if payload.len() > MAX_FRAME_PAYLOAD_BYTES {
            return Err(TsinkError::InvalidConfiguration(format!(
                "WAL frame payload too large: {} bytes",
                payload.len()
            )));
        }
        let frame = if self.segment == self.pending.last.segment {
            self.pending
                .last
                .frame
                .checked_add(1)
                .ok_or_else(|| invalid("frame sequence exhausted"))?
        } else {
            1
        };
        let mut header = [0u8; FRAME_HEADER_LEN];
        header[0..4].copy_from_slice(&FRAME_MAGIC);
        header[4] = frame_type;
        write_u64_at(&mut header, 8, frame)?;
        write_u32_at(&mut header, 16, payload.len() as u32)?;
        write_u32_at(&mut header, 20, checksum32(payload))?;
        let size = FramedWal::frame_size_bytes_for_payload_len(payload.len());
        self.pending.add(self.segment, frame, &header, size)?;
        if let Some(suffix) = &mut self.pending_suffix {
            suffix.add(self.segment, frame, &header, size)?;
        }
        self.len = self
            .len
            .checked_add(size)
            .ok_or_else(|| invalid("segment length overflow"))?;
        self.dirty = true;
        let file = self.writer.file()?;
        if let Err(err) = file.write_all(&header).and_then(|_| {
            #[cfg(test)]
            crate::engine::interruption::hit(if frame_type == FRAME_TYPE_SAMPLES {
                "wal.samples_header"
            } else {
                "wal.header"
            });
            #[cfg(test)]
            if frame_type == FRAME_TYPE_SAMPLES {
                crate::engine::interruption::Fault::WalFull.partial(file, payload)?;
            }
            file.write_all(payload)
        }) {
            return Err(self.failed(err.into()));
        }
        Ok(())
    }

    pub(in crate::engine) fn flush_pending(&mut self) -> Result<()> {
        if self.closed {
            return Err(invalid("write already finalized"));
        }
        if let Err(err) = self.writer.file()?.flush() {
            return Err(self.failed(err.into()));
        }
        Ok(())
    }

    pub(in crate::engine) fn persist_pending(&mut self) -> Result<WalHighWatermark> {
        if self.closed {
            return Err(invalid("write already finalized"));
        }
        if self.persisted {
            return Ok(self.pending.last);
        }
        if !self.dirty {
            return Err(invalid("no frames to persist"));
        }
        self.flush_pending()?;
        #[cfg(test)]
        crate::engine::interruption::hit("wal.appended");
        let should_sync = match self.wal.sync_mode {
            WalSyncMode::PerAppend => true,
            WalSyncMode::Periodic(interval) => self.writer.last_sync.elapsed() >= interval,
        };
        if should_sync {
            if let Err(err) = self.wal.sync_data(&mut self.writer) {
                return Err(self.failed(err));
            }
            self.synced = true;
            #[cfg(test)]
            crate::engine::interruption::hit("wal.synced");
        }
        self.persisted = true;
        Ok(self.pending.last)
    }

    pub(in crate::engine) fn publish(&mut self) -> Result<WalHighWatermark> {
        if self.closed || !self.persisted {
            return Err(invalid("write is not pending publication"));
        }
        let result = if self.synced {
            publish_marker(&self.wal.dir, self.pending)
        } else {
            // Updating an unsynced marker could destroy the last good marker
            // on power loss. Periodic appends join the next durable group.
            Ok(())
        };
        if let Err(err) = result {
            if !matches!(err, TsinkError::CommitUncertain { .. }) {
                return Err(self.failed(err));
            }
            return self.finish_publication(Err(err));
        }
        self.finish_publication(Ok(()))
    }

    fn finish_publication(&mut self, result: Result<()>) -> Result<WalHighWatermark> {
        self.closed = true;
        self.writer.suffix = self.pending_suffix;
        let mut p = self.wal.progress.lock();
        let was_clean = p.durable == p.published.last;
        p.published = self.pending;
        p.active_bytes = self.len;
        if self.synced {
            self.writer.synced_suffix = self.pending_suffix;
            if result.is_ok() {
                p.durable = self.pending.last;
                self.writer.last_sync = Instant::now();
            }
        }
        if was_clean && p.durable != p.published.last {
            if let Some(worker) = self.wal.sync_worker.get() {
                worker.unpark();
            }
        }
        result.map(|()| self.pending.last)
    }

    /// Simulate process death with unpublished bytes still on disk. Unlike
    /// forgetting the transaction, this releases its in-process writer lock.
    #[cfg(test)]
    pub(in crate::engine) fn abandon(mut self) {
        assert!(self.persisted && !self.closed);
        self.closed = true;
        self.writer.file.take();
    }

    #[cfg(test)]
    pub(in crate::engine) fn publish_persisted(mut self) -> Result<WalHighWatermark> {
        self.publish()
    }

    #[cfg(test)]
    pub(in crate::engine) fn commit(mut self) -> Result<WalHighWatermark> {
        self.persist_pending()?;
        self.publish()
    }

    fn rollback(&mut self) -> Result<()> {
        if self.closed || !self.dirty {
            return Ok(());
        }
        self.closed = true;
        self.writer.rollback(self.start_len)
    }

    fn failed(&mut self, err: TsinkError) -> TsinkError {
        match self.rollback() {
            Ok(()) => err,
            Err(rollback) => TsinkError::Wal {
                operation: "rollback".into(),
                details: format!("append failed: {err}, rollback failed: {rollback}"),
            },
        }
    }

    pub(in crate::engine) fn abort(mut self) -> Result<()> {
        self.rollback()
    }
}

impl Drop for LogicalWalWrite<'_> {
    fn drop(&mut self) {
        if let Err(err) = self.rollback() {
            warn!(error=%err, "WAL rollback failed, writer disabled");
        }
    }
}

impl Writer {
    pub(super) fn rollback(&mut self, start: u64) -> Result<()> {
        // Detach the buffer even on IO failure. Dropping a BufWriter with
        // pending bytes would otherwise append the rejected suffix again.
        let buffered = self.file.take().ok_or_else(|| invalid("writer disabled"))?;
        let capacity = buffered.capacity();
        let (mut file, _) = buffered.into_parts();
        #[cfg(test)]
        if crate::engine::interruption::Fault::WalTruncate.take() {
            return Err(std::io::Error::other("injected WAL truncation failure").into());
        }
        file.set_len(start)?;
        file.sync_data()?;
        // Truncation does not rewind the cursor past bytes already flushed.
        file.seek(SeekFrom::Start(start))?;
        self.file = Some(BufWriter::with_capacity(capacity, file));
        Ok(())
    }
}

impl FramedWal {
    #[cfg(test)]
    pub fn append_series_definition_payload(&self, payload: &[u8]) -> Result<()> {
        let mut write =
            self.begin_logical_write(Self::frame_size_bytes_for_payload_len(payload.len()))?;
        write.append_series_definition_payload(payload)?;
        write.commit().map(|_| ())
    }

    #[cfg(test)]
    pub fn append_samples_payload(&self, payload: &[u8]) -> Result<()> {
        let mut write =
            self.begin_logical_write(Self::frame_size_bytes_for_payload_len(payload.len()))?;
        write.append_samples_payload(payload)?;
        write.commit().map(|_| ())
    }

    #[cfg(test)]
    pub fn append_series_definition(&self, definition: &SeriesDefinitionFrame) -> Result<()> {
        self.append_series_definition_payload(&Self::encode_series_definition_frame_payload(
            definition,
        )?)
    }

    #[cfg(test)]
    pub fn append_samples(&self, batches: &[SamplesBatchFrame]) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        self.append_samples_payload(&Self::encode_samples_frame_payload(batches)?)
    }

    #[cfg(test)]
    pub(in crate::engine) fn begin_logical_write(
        &self,
        estimated_bytes: u64,
    ) -> Result<LogicalWalWrite<'_>> {
        self.begin_write(estimated_bytes, u64::MAX)
    }

    pub(in crate::engine) fn begin_write(
        &self,
        estimated_bytes: u64,
        limit: u64,
    ) -> Result<LogicalWalWrite<'_>> {
        let mut writer = self.writer.lock();
        let capacity = writer.file()?.capacity();
        let p = self.progress.lock();
        let required = p
            .published
            .bytes
            .checked_add(estimated_bytes)
            .ok_or_else(|| invalid("WAL length overflow"))?;
        if required > limit {
            return Err(TsinkError::WalSizeLimitExceeded { limit, required });
        }
        let pending = p.published;
        let mut segment = p.active.id;
        let mut len = p.active_bytes;
        drop(p);

        if len > 0 && len.saturating_add(estimated_bytes) > self.segment_max_bytes {
            // A logical write never straddles files. The previous segment
            // must be durable before a later marker may depend on it.
            self.sync_if_pending_locked(&mut writer)
                .map_err(prior_sync_failure)?;
            #[cfg(test)]
            crate::engine::interruption::hit("wal.rotate_start");
            segment = next_segment_id(segment)?;
            let (active, file) = create_segment(&self.dir, segment)?;
            #[cfg(test)]
            crate::engine::interruption::hit("wal.rotated");
            writer.file = Some(BufWriter::with_capacity(capacity, file));
            let mut p = self.progress.lock();
            p.active = active;
            p.active_bytes = 0;
            len = 0;
        }

        // Keep the first rotation even if more files fill during a flush.
        // A previous rollback may have left the new file empty.
        let mut pending_suffix = writer.suffix;
        if segment != pending.last.segment && pending_suffix.is_none() {
            pending_suffix = Some(Boundary::empty(WalHighWatermark { segment, frame: 0 }));
        }
        Ok(LogicalWalWrite {
            wal: self,
            writer,
            pending,
            pending_suffix,
            segment,
            start_len: len,
            len,
            dirty: false,
            persisted: false,
            synced: false,
            closed: false,
        })
    }

    fn sync_data(&self, writer: &mut Writer) -> Result<()> {
        #[cfg(test)]
        if let Some(hook) = self.append_sync_hook.lock().clone() {
            hook()?;
        }
        writer.file()?.get_ref().sync_data()?;
        Ok(())
    }

    fn sync_if_pending_locked(&self, writer: &mut Writer) -> Result<()> {
        let p = self.progress.lock();
        if p.durable == p.published.last {
            return Ok(());
        }
        let boundary = p.published;
        drop(p);
        self.sync_data(writer)?;
        writer.synced_suffix = writer.suffix;
        publish_marker(&self.dir, boundary)?;
        self.progress.lock().durable = boundary.last;
        writer.last_sync = Instant::now();
        Ok(())
    }

    pub(in crate::engine) fn periodic(&self) -> bool {
        matches!(self.sync_mode, WalSyncMode::Periodic(_))
    }

    pub(in crate::engine) fn sync_pending(&self) -> bool {
        let p = self.progress.lock();
        p.durable != p.published.last
    }

    // Register before checking for pending work so a clean-to-dirty
    // transition cannot miss the wakeup. The writer serializes timer
    // sync with appends, rotation and retirement.
    pub(in crate::engine) fn sync_when_due(&self) -> Result<Option<Duration>> {
        let WalSyncMode::Periodic(interval) = self.sync_mode else {
            return Ok(None);
        };
        self.sync_worker.get_or_init(std::thread::current);
        let mut writer = self.writer.lock();
        if self.sync_pending() {
            let remaining = interval.saturating_sub(writer.last_sync.elapsed());
            if !remaining.is_zero() {
                return Ok(Some(remaining));
            }
            self.sync_if_pending_locked(&mut writer)?;
        }
        Ok(None)
    }

    pub(crate) fn sync(&self) -> Result<()> {
        let mut writer = self.writer.lock();
        writer.file()?;
        self.sync_if_pending_locked(&mut writer)
    }

    pub(crate) fn sync_before_flush(&self) -> Result<()> {
        let p = self.progress.lock();
        if p.durable != p.published.last {
            drop(p);
            self.sync().map_err(prior_sync_failure)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn current_highwater(&self) -> WalHighWatermark {
        self.current_published_highwater()
    }

    #[cfg(test)]
    pub fn current_appended_highwater(&self) -> WalHighWatermark {
        self.current_published_highwater()
    }

    pub fn current_published_highwater(&self) -> WalHighWatermark {
        self.progress.lock().published.last
    }

    pub fn current_durable_highwater(&self) -> WalHighWatermark {
        self.progress.lock().durable
    }

    #[cfg(test)]
    pub(in crate::engine) fn set_append_sync_hook<F>(&self, hook: F)
    where
        F: Fn() -> Result<()> + Send + Sync + 'static,
    {
        *self.append_sync_hook.lock() = Some(Arc::new(hook));
    }

    #[cfg(test)]
    pub(in crate::engine) fn clear_append_sync_hook(&self) {
        *self.append_sync_hook.lock() = None;
    }
}
