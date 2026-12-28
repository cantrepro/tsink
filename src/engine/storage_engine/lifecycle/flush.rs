#[cfg(test)]
use super::saturating_u64_from_usize;
use super::{
    Arc, Chunk, ChunkStorage, HashMap, Ordering, Path, PathBuf, Result, SegmentWriter, SeriesId,
    SeriesRegistry, TsinkError, ValueLane, WalHighWatermark,
};
use std::sync::atomic::AtomicU64;

use parking_lot::RwLock;

#[derive(Default)]
struct FlushPersistSnapshot {
    numeric_chunks: HashMap<SeriesId, Vec<Arc<Chunk>>>,
    blob_chunks: HashMap<SeriesId, Vec<Arc<Chunk>>>,
    numeric_watermarks: HashMap<SeriesId, u64>,
    blob_watermarks: HashMap<SeriesId, u64>,
    wal_highwater: WalHighWatermark,
}

impl FlushPersistSnapshot {
    fn is_empty(&self) -> bool {
        self.numeric_chunks.is_empty() && self.blob_chunks.is_empty()
    }
}

struct StagedFlushPublish {
    published_segment_roots: Vec<PathBuf>,
    flushed_watermarks: HashMap<SeriesId, u64>,
    wal_highwater: WalHighWatermark,
}

struct VerifiedFlushPublish {
    published_segment_roots: Vec<PathBuf>,
    loaded_segments: Vec<crate::engine::segment::IndexedSegment>,
    flushed_watermarks: HashMap<SeriesId, u64>,
    wal_highwater: WalHighWatermark,
}

#[derive(Clone, Copy)]
struct FlushSnapshotContext<'a> {
    chunks: super::super::ChunkContext<'a>,
    persisted_chunk_watermarks: &'a RwLock<HashMap<SeriesId, u64>>,
    registry: &'a RwLock<SeriesRegistry>,
    next_segment_id: &'a AtomicU64,
    numeric_lane_path: Option<&'a Path>,
    blob_lane_path: Option<&'a Path>,
    wal: Option<&'a crate::engine::wal::FramedWal>,
    sealed_through: WalHighWatermark,
}

impl ChunkStorage {
    pub fn flush(&self) -> Result<()> {
        self.ensure_open()?;
        let _drain = self.drain_writers_and_maintenance()?;
        self.ensure_open()?;
        self.sync_tombstones()?;
        self.flush_pipeline_once()?;
        // Provide a deterministic retry boundary to callers with a hard
        // series limit. Ordinary disk flushes still schedule work asynchronously.
        if self.reclaims_expired_identities() && self.persisted.has_lanes() {
            self.run_post_flush_maintenance_if_pending()?;
        }
        self.reclaim_after_drain(|_| false)
    }

    pub(crate) fn sync(&self) -> Result<()> {
        let Some(wal) = &self.persisted.wal else {
            return self.flush();
        };
        self.ensure_open()?;
        let _permit = self
            .runtime
            .write_limiter
            .try_acquire_for(self.runtime.write_timeout)?;
        self.ensure_open()?;
        self.sync_tombstones()?;
        wal.sync()
    }

    fn collect_flush_persist_snapshot(
        snapshot_ctx: FlushSnapshotContext<'_>,
    ) -> Result<FlushPersistSnapshot> {
        let _batches = snapshot_ctx.chunks.batch_gate.write();
        let persisted = snapshot_ctx.persisted_chunk_watermarks.read();
        // A replay position is always a complete logical write. Deriving it
        // from the largest sealed sample could skip an older active partition
        // or land between series definitions and their samples. Newly active
        // heads cannot invalidate a complete boundary captured while sealing.
        let wal_highwater = snapshot_ctx
            .wal
            .filter(|_| {
                snapshot_ctx
                    .chunks
                    .active_builders
                    .iter()
                    .all(|shard| shard.read().values().all(|series| !series.has_points()))
            })
            .map_or(snapshot_ctx.sealed_through, |wal| {
                wal.current_published_highwater()
            });
        let mut snapshot = FlushPersistSnapshot {
            wal_highwater,
            ..Default::default()
        };

        for shard in snapshot_ctx.chunks.sealed_chunks {
            let sealed = shard.read();
            for (series_id, chunks) in sealed.iter() {
                let persisted_sequence = persisted.get(series_id).copied().unwrap_or(0);
                let mut snapshot_chunks = Vec::new();
                let mut max_sequence = persisted_sequence;
                let mut lane = None;

                for (key, chunk) in chunks {
                    if key.sequence <= persisted_sequence {
                        continue;
                    }

                    if let Some(expected_lane) = lane {
                        if expected_lane != chunk.header.lane {
                            return Err(TsinkError::DataCorruption(format!(
                                "series id {} has mixed sealed chunk lanes during flush",
                                series_id
                            )));
                        }
                    } else {
                        lane = Some(chunk.header.lane);
                    }

                    max_sequence = max_sequence.max(key.sequence);
                    snapshot_chunks.push(Arc::clone(chunk));
                }

                let Some(lane) = lane else {
                    continue;
                };

                match lane {
                    ValueLane::Numeric => {
                        snapshot.numeric_watermarks.insert(*series_id, max_sequence);
                        snapshot.numeric_chunks.insert(*series_id, snapshot_chunks);
                    }
                    ValueLane::Blob => {
                        snapshot.blob_watermarks.insert(*series_id, max_sequence);
                        snapshot.blob_chunks.insert(*series_id, snapshot_chunks);
                    }
                }
            }
        }

        Ok(snapshot)
    }

    #[cfg(test)]
    fn invoke_persist_post_publish_hook(&self, segment_roots: &[PathBuf]) {
        let hook = self.persist_test_hooks.post_publish_hook.read().clone();
        if let Some(hook) = hook {
            hook(segment_roots);
        }
    }

    #[cfg(test)]
    pub(in super::super) fn set_persist_post_publish_hook<F>(&self, hook: F)
    where
        F: Fn(&[PathBuf]) + Send + Sync + 'static,
    {
        *self.persist_test_hooks.post_publish_hook.write() = Some(Arc::new(hook));
    }

    #[cfg(test)]
    pub(in super::super) fn clear_persist_post_publish_hook(&self) {
        *self.persist_test_hooks.post_publish_hook.write() = None;
    }

    fn write_flush_segment_stage(
        snapshot_ctx: FlushSnapshotContext<'_>,
        registry: &SeriesRegistry,
        lane_path: &Path,
        chunks: HashMap<SeriesId, Vec<Arc<Chunk>>>,
        wal_highwater: WalHighWatermark,
        published_segment_roots: &mut Vec<PathBuf>,
    ) -> Result<()> {
        SegmentWriter::write_parts(registry, chunks, published_segment_roots, |last| {
            let segment_id = crate::engine::segment::allocate_id(snapshot_ctx.next_segment_id)?;
            let writer = SegmentWriter::new(lane_path, 0, segment_id)?;
            // Only the final part may advance the replay position past the batch.
            let checkpoint = if last {
                wal_highwater
            } else {
                WalHighWatermark::default()
            };
            Ok((writer, checkpoint))
        })
    }

    fn stage_flush_segment_publication(
        &self,
        snapshot_ctx: FlushSnapshotContext<'_>,
    ) -> Result<Option<StagedFlushPublish>> {
        if snapshot_ctx.numeric_lane_path.is_none() && snapshot_ctx.blob_lane_path.is_none() {
            return Ok(None);
        }

        let flush_snapshot = Self::collect_flush_persist_snapshot(snapshot_ctx)?;
        if flush_snapshot.is_empty() {
            // A previous reset could have failed after installing the segment
            // view. Retry retirement even when no new chunks have arrived.
            if flush_snapshot.wal_highwater != WalHighWatermark::default() {
                Self::retire_flush_wal_stage(snapshot_ctx, flush_snapshot.wal_highwater)?;
            }
            return Ok(None);
        }

        // A periodic batch may straddle several chunks or lanes. Persist its
        // WAL boundary before making even the first of those chunks durable.
        if let Some(wal) = snapshot_ctx.wal {
            wal.sync_before_flush()?;
        }

        let FlushPersistSnapshot {
            numeric_chunks,
            blob_chunks,
            numeric_watermarks,
            blob_watermarks,
            wal_highwater,
        } = flush_snapshot;

        if !numeric_chunks.is_empty() && snapshot_ctx.numeric_lane_path.is_none() {
            return Err(TsinkError::InvalidConfiguration(
                "cannot persist numeric chunks without numeric lane path".to_string(),
            ));
        }
        if !blob_chunks.is_empty() && snapshot_ctx.blob_lane_path.is_none() {
            return Err(TsinkError::InvalidConfiguration(
                "cannot persist blob chunks without blob lane path".to_string(),
            ));
        }

        let published_segment_roots = {
            let registry = snapshot_ctx.registry.read();
            let mut published_segment_roots = Vec::new();

            let persist_result = (|| -> Result<()> {
                if let (Some(path), false) =
                    (snapshot_ctx.numeric_lane_path, numeric_chunks.is_empty())
                {
                    Self::write_flush_segment_stage(
                        snapshot_ctx,
                        &registry,
                        path,
                        numeric_chunks,
                        wal_highwater,
                        &mut published_segment_roots,
                    )?;
                }

                if let (Some(path), false) = (snapshot_ctx.blob_lane_path, blob_chunks.is_empty()) {
                    Self::write_flush_segment_stage(
                        snapshot_ctx,
                        &registry,
                        path,
                        blob_chunks,
                        wal_highwater,
                        &mut published_segment_roots,
                    )?;
                }

                Ok(())
            })();

            if let Err(persist_err) = persist_result {
                if let Err(rollback_err) =
                    self.rollback_published_segment_roots(&published_segment_roots)
                {
                    return Err(TsinkError::Other(format!(
                        "persist failed and rollback failed: persist={persist_err}, rollback={rollback_err}"
                    )));
                }
                return Err(persist_err);
            }

            published_segment_roots
        };

        #[cfg(test)]
        self.invoke_persist_post_publish_hook(&published_segment_roots);

        let mut flushed_watermarks = numeric_watermarks;
        flushed_watermarks.extend(blob_watermarks);

        Ok(Some(StagedFlushPublish {
            published_segment_roots,
            flushed_watermarks,
            wal_highwater,
        }))
    }

    fn verify_flush_segment_publication(
        &self,
        staged: StagedFlushPublish,
    ) -> Result<VerifiedFlushPublish> {
        let mut loaded_segments = Vec::with_capacity(staged.published_segment_roots.len());
        for root in &staged.published_segment_roots {
            match crate::engine::segment::load_segment_index(root) {
                Ok(segment) => loaded_segments.push(segment),
                Err(err) => {
                    if let Err(rollback_err) =
                        self.rollback_published_segment_roots(&staged.published_segment_roots)
                    {
                        return Err(TsinkError::Other(format!(
                            "persist published unreadable segment and rollback failed: persist={err}, rollback={rollback_err}"
                        )));
                    }
                    return Err(err);
                }
            }
        }

        Ok(VerifiedFlushPublish {
            published_segment_roots: staged.published_segment_roots,
            loaded_segments,
            flushed_watermarks: staged.flushed_watermarks,
            wal_highwater: staged.wal_highwater,
        })
    }

    fn persist_flush_recovery_metadata_stage(&self, verified: &VerifiedFlushPublish) -> Result<()> {
        let published_segment_roots = &verified.published_segment_roots;
        // Do not advance the WAL before the published roots are verified
        // and the registry and inventory are durable.
        if let Err(err) = self.persist_flush_registry(&verified.loaded_segments) {
            if let Err(rollback_err) =
                self.rollback_published_segment_roots(published_segment_roots)
            {
                return Err(TsinkError::Other(format!(
                    "persist updated recovery metadata and rollback failed: persist={err}, rollback={rollback_err}"
                )));
            }
            return Err(err);
        }

        #[cfg(test)]
        crate::engine::interruption::hit("flush.registry");
        // A failed inventory sync leaves valid extra output alongside the
        // WAL. Never retire the WAL or remove a possibly recorded output.
        self.publish_segment_inventory(published_segment_roots, &[])
            .inspect_err(|_| {
                self.persisted
                    .persisted_index_dirty
                    .store(true, Ordering::Release);
            })
    }

    pub(in super::super) fn publish_segment_inventory(
        &self,
        added: &[PathBuf],
        removed: &[PathBuf],
    ) -> Result<()> {
        for lane in [
            self.persisted.numeric_lane_path.as_deref(),
            self.persisted.blob_lane_path.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            let in_lane = |roots: &[PathBuf]| {
                roots
                    .iter()
                    .filter(|path| path.starts_with(lane))
                    .cloned()
                    .collect::<Vec<_>>()
            };
            crate::engine::segment::set::publish(lane, &in_lane(added), &in_lane(removed))?;
            #[cfg(test)]
            crate::engine::interruption::hit("flush.lane");
        }
        Ok(())
    }

    fn publish_verified_flush_visibility_stage(
        &self,
        verified: VerifiedFlushPublish,
    ) -> Result<WalHighWatermark> {
        let VerifiedFlushPublish {
            published_segment_roots: _,
            loaded_segments,
            flushed_watermarks,
            wal_highwater,
        } = verified;

        // Publish the new persisted view as one visibility transition: install segment
        // indexes, refresh catalog/caches, and only then consider trimming WAL state.
        let _visibility = self.visibility_write_fence();
        // After inventory publication a reader or recovery can depend on
        // these files. Leave the WAL and sealed data intact on failure.
        self.add_persisted_segments_from_loaded(loaded_segments)
            .inspect_err(|_| {
                self.persisted
                    .persisted_index_dirty
                    .store(true, Ordering::Release);
            })?;
        self.mark_persisted_chunk_watermarks(&flushed_watermarks);
        self.evict_persisted_sealed_chunks();
        Ok(wal_highwater)
    }

    fn retire_flush_wal_stage(
        snapshot_ctx: FlushSnapshotContext<'_>,
        wal_highwater: WalHighWatermark,
    ) -> Result<()> {
        if let Some(wal) = snapshot_ctx.wal {
            wal.retire_through(wal_highwater)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(in super::super) fn persist_segment(&self) -> Result<bool> {
        self.persist_segment_through(WalHighWatermark::default())
    }

    pub(in super::super) fn persist_segment_through(
        &self,
        sealed_through: WalHighWatermark,
    ) -> Result<bool> {
        // Keep the compactor away from newly renamed roots until the
        // entire group has been verified and accepted or rolled back.
        let _compaction_guard = self.compaction_gate();
        let snapshot_ctx = FlushSnapshotContext {
            chunks: self.chunk_context(),
            persisted_chunk_watermarks: &self.chunks.persisted_chunk_watermarks,
            registry: &self.catalog.registry,
            next_segment_id: &self.persisted.next_segment_id,
            numeric_lane_path: self.persisted.numeric_lane_path.as_deref(),
            blob_lane_path: self.persisted.blob_lane_path.as_deref(),
            wal: self.persisted.wal.as_ref(),
            sealed_through,
        };
        self.apply_known_dirty_persisted_refresh_if_pending()?;
        #[cfg(test)]
        crate::engine::interruption::hit("flush.sealed");
        let Some(staged_flush) = self.stage_flush_segment_publication(snapshot_ctx)? else {
            return Ok(false);
        };
        let verified_flush = self.verify_flush_segment_publication(staged_flush)?;
        self.persist_flush_recovery_metadata_stage(&verified_flush)?;
        #[cfg(test)]
        crate::engine::interruption::hit("flush.inventory");
        #[cfg(test)]
        let segment_count = verified_flush.published_segment_roots.len();
        let wal_highwater = self.publish_verified_flush_visibility_stage(verified_flush)?;
        #[cfg(test)]
        crate::engine::interruption::hit("flush.installed");
        Self::retire_flush_wal_stage(snapshot_ctx, wal_highwater)?;
        #[cfg(test)]
        self.observability
            .flush
            .persisted_segments_total
            .fetch_add(saturating_u64_from_usize(segment_count), Ordering::Relaxed);
        Ok(true)
    }
}
