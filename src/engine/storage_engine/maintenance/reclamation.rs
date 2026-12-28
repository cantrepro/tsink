//! Expiry changes visibility before it changes ownership. Only forget an
//! identity after checking physical references with registration excluded.
//! Old cursors already own the blocks, mappings, masks and family they need.
use super::super::*;

impl ChunkStorage {
    // The unlimited 1.1 path retains type information after expiry (including
    // rejecting a different family in the same session). A finite limit
    // opts into retiring the key and its type to make that capacity reusable.
    pub(in super::super) fn reclaims_expired_identities(&self) -> bool {
        self.runtime.retention_enforced && self.runtime.cardinality_limit != usize::MAX
    }

    pub(in super::super) fn retention_prune_pending(&self) -> bool {
        self.reclaims_expired_identities() && !self.catalog.retention_candidates.lock().is_empty()
    }

    pub(in super::super) fn queue_retention_candidates(&self, ids: impl Iterator<Item = SeriesId>) {
        if self.reclaims_expired_identities() {
            self.update_candidates(|candidates| candidates.extend(ids));
        }
    }

    fn update_candidates(&self, change: impl FnOnce(&mut BTreeSet<SeriesId>)) {
        self.with_included_memory_delta(
            &self.memory.metadata_used_bytes,
            &mut *self.catalog.retention_candidates.lock(),
            Self::btree_set_series_id_memory_usage_bytes,
            change,
        );
    }

    // A worker already holds the maintenance and compaction gates. Never
    // wait for a permit here: an admitted writer can depend on this worker.
    pub(super) fn try_reclaim_disk_series(&self) -> Result<()> {
        if !self.retention_prune_pending() {
            return Ok(());
        }
        let Ok(_writers) = self.runtime.write_limiter.acquire_all(Duration::ZERO) else {
            return Ok(());
        };
        self.reclaim_unreferenced_series(|_| false)
    }

    // Foreground flush already drained writers. A previous worker pass
    // could have removed the last segment while the WAL was still needed.
    // A memory edit can also drain writers but have a private plan of its
    // own. Its resolved IDs need the same protection as any pending batch.
    pub(in super::super) fn reclaim_after_drain(
        &self,
        pending: impl Fn(&SeriesId) -> bool,
    ) -> Result<()> {
        if !self.retention_prune_pending() {
            return Ok(());
        }
        let _gate = self.persisted.has_lanes().then(|| self.compaction_gate());
        self.reclaim_unreferenced_series(pending)
    }

    // All writer permits and (on disk) the compaction gate are held.
    // Do not scan on reads, clock ticks or ordinary writes. A physical
    // removal requests a pass and failed or deferred passes remain pending.
    fn reclaim_unreferenced_series(&self, pending: impl Fn(&SeriesId) -> bool) -> Result<()> {
        if self.persisted.persisted_index_dirty.load(Ordering::Acquire)
            || self.has_known_persisted_segment_changes()
        {
            return Ok(());
        }
        if let Some(wal) = &self.persisted.wal {
            // Even a log prefix covered by a segment can be replayed if
            // retention later removes that checkpoint. Wait for a full
            // retirement before releasing any binding.
            if wal.total_size_bytes() != 0 {
                return Ok(());
            }
        }
        let freed = {
            let index = self.persisted.persisted_index.read();
            let masks = self.visibility.tombstones.read();
            self.catalog
                .retention_candidates
                .lock()
                .iter()
                .copied()
                .filter(|&id| {
                    !pending(&id)
                        && !masks.contains_key(&id)
                        && !index.chunk_refs.contains_key(&id)
                        && !self
                            .active_shard(id)
                            .read()
                            .get(&id)
                            .is_some_and(ActiveSeriesState::has_points)
                        && self
                            .sealed_shard(id)
                            .read()
                            .get(&id)
                            .is_none_or(|chunks| chunks.is_empty())
                })
                .collect::<BTreeSet<_>>()
        };
        if !freed.is_empty() {
            if let Some(path) = &self.persisted.series_index_path {
                if let Some(wal) = &self.persisted.wal {
                    // Retry the directory sync of an uncertain reset.
                    wal.retire_drained()?;
                }
                // Deltas can only add bindings. Remove the old definitions
                // durably BEFORE exposing a slot or a new ID for the same key.
                // On I/O failure the old in-memory registry is still usable.
                #[cfg(test)]
                crate::engine::interruption::hit("retention.before_checkpoint");
                self.checkpoint_registry_files(path, &freed)?;
                #[cfg(test)]
                crate::engine::interruption::hit("retention.checkpoint");
            }
            let _bindings = self.catalog.edit_publication.write();
            let _visibility = self.visibility_write_fence();
            self.bump_live_series_pruning_generation();
            self.forget_series_metadata_locked(&freed);
            self.catalog
                .registry
                .write()
                .remove_expired_series(&freed)?;
            if self.memory.accounting_enabled && self.persisted.has_lanes() {
                self.refresh_memory_usage();
            }
        }
        // Live keys will be queued again on physical removal. Keep pending
        // IDs queued in case their private edit subsequently fails admission.
        self.update_candidates(|candidates| candidates.retain(pending));
        Ok(())
    }

    // Shared by edits and expiry. The caller holds both publication locks.
    // Disk operations also recount the changed persisted index before unlock.
    pub(in super::super) fn forget_series_metadata_locked(&self, freed: &BTreeSet<SeriesId>) {
        let mut delta = MemoryDeltaBytes::default();
        for &id in freed {
            // An exact chunk boundary can leave an empty partition head.
            if let Some(state) = self.active_shard(id).write().remove(&id) {
                delta.record_removal(Self::active_state_memory_usage_bytes(&state));
            }
        }
        self.memory.account_chunks(delta);
        self.materialized_series_write_context()
            .remove_materialized_series_ids(freed.iter().copied());
        self.clear_series_visible_timestamp_cache(freed.iter().copied(), true);
        self.runtime_metadata_delta_write_context()
            .reconcile_series_ids(freed.iter().copied());
        let remove_pending = |pending: &mut BTreeSet<SeriesId>| {
            for id in freed {
                pending.remove(id);
            }
        };
        self.with_included_memory_delta(
            &self.memory.metadata_used_bytes,
            &mut *self.catalog.pending_series_ids.write(),
            Self::btree_set_series_id_memory_usage_bytes,
            remove_pending,
        );
        // An intervening edit can release a queued key before retirement.
        if self.retention_prune_pending() {
            self.update_candidates(remove_pending);
        }
        if self.persisted.has_lanes() {
            let mut watermarks = self.chunks.persisted_chunk_watermarks.write();
            for id in freed {
                watermarks.remove(id);
            }
            watermarks.shrink_to_fit();
            drop(watermarks);
            let mut index = self.persisted.persisted_index.write();
            index.chunk_refs.shrink_to_fit();
            index.chunk_timestamp_indexes.shrink_to_fit();
            index.segment_maps.shrink_to_fit();
        }
    }
}
