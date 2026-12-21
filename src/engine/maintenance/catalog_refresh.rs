//! Flush, compaction, refresh and retention serialize root changes under
//! the compaction gate. Acquire the visibility fence only to install a view.
//! The registry catalog accelerates open and is always reconstructible.
use super::super::inventory;
use super::super::*;
use crate::engine::segment::{
    is_not_found_error, runtime_refresh_disappearance_error, segment_validation_error,
    segment_validation_error_message, IndexedSegment, SegmentValidationContext,
};

impl ChunkStorage {
    pub(in crate::engine::storage_engine) fn update_visible_segment_count(&self) {
        self.observability.flush.segments_visible.store(
            self.persisted.persisted_index.read().segments_by_root.len() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    pub(in super::super) fn has_known_persisted_segment_changes(&self) -> bool {
        !self
            .persisted
            .pending_persisted_segment_diff
            .lock()
            .is_empty()
    }

    pub(in super::super) fn apply_known_dirty_persisted_refresh_if_pending(&self) -> Result<bool> {
        let diff = std::mem::take(&mut *self.persisted.pending_persisted_segment_diff.lock());
        if diff.is_empty() {
            return Ok(false);
        }
        let result = self.install_root_changes(&diff, None);
        if result.is_err() {
            *self.persisted.pending_persisted_segment_diff.lock() = diff;
            self.persisted
                .persisted_index_dirty
                .store(true, Ordering::Release);
        }
        result
    }

    fn install_root_changes(
        &self,
        diff: &PendingPersistedSegmentDiff,
        generation: Option<u64>,
    ) -> Result<bool> {
        let segments = diff
            .added_roots
            .iter()
            .map(|path| Self::load_segment_index_for_runtime_refresh(path))
            .collect::<Result<Vec<_>>>()?;
        let removed = diff.removed_roots.iter().cloned().collect::<Vec<_>>();
        {
            let _visibility = self.visibility_write_fence();
            // A concurrent delete can invalidate the visibility summaries
            // used to plan a full scan. Keep that request pending for retry.
            if generation.is_some_and(|g| g != self.visibility_state_generation()) {
                self.persisted
                    .persisted_index_dirty
                    .store(true, Ordering::Release);
                return Ok(false);
            }
            self.add_persisted_segments_from_loaded(segments)?;
            self.remove_persisted_segment_roots(&removed)?;
            self.update_visible_segment_count();
        }
        self.persist_series_registry_index()?;
        self.persisted
            .persisted_index_dirty
            .store(false, Ordering::Release);
        Ok(true)
    }

    pub(super) fn refresh_inventory_under_gate(
        &self,
        context: SegmentValidationContext,
    ) -> Result<bool> {
        let numeric = self.persisted.numeric_lane_path.as_deref();
        let blob = self.persisted.blob_lane_path.as_deref();
        for lane in [numeric, blob].into_iter().flatten() {
            // An unmarked disappearance indicates corruption.
            // Validate required roots before computing a difference by path.
            crate::engine::segment::set::recover(lane)?;
        }
        let generation = self.visibility_state_generation();
        let visible = self
            .persisted
            .persisted_index
            .read()
            .segments_by_root
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>();
        #[cfg(test)]
        {
            let hook = self
                .persist_test_hooks
                .full_inventory_scan_hook
                .read()
                .clone();
            if let Some(hook) = hook {
                hook()
            }
        }
        let current =
            inventory::build_segment_inventory_fail_on_invalid(numeric, blob, context)?.root_set();
        let diff = PendingPersistedSegmentDiff {
            added_roots: current.difference(&visible).cloned().collect(),
            removed_roots: visible.difference(&current).cloned().collect(),
        };
        self.install_root_changes(&diff, Some(generation))
    }

    pub(in super::super) fn sync_persisted_segments_from_disk_if_dirty(&self) -> Result<()> {
        if !self.persisted.persisted_index_dirty.load(Ordering::Acquire)
            && !self.has_known_persisted_segment_changes()
        {
            return Ok(());
        }
        let _compaction = self.compaction_gate();
        if !self.apply_known_dirty_persisted_refresh_if_pending()?
            && self.persisted.persisted_index_dirty.load(Ordering::Acquire)
        {
            self.refresh_inventory_under_gate(SegmentValidationContext::RuntimeRefresh)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::engine::storage_engine) fn set_full_inventory_scan_hook<F>(&self, hook: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        *self.persist_test_hooks.full_inventory_scan_hook.write() = Some(Arc::new(hook));
    }

    #[cfg(test)]
    pub(in crate::engine::storage_engine) fn clear_full_inventory_scan_hook(&self) {
        *self.persist_test_hooks.full_inventory_scan_hook.write() = None;
    }

    pub(in crate::engine::storage_engine) fn load_segment_index_for_runtime_refresh(
        root: &Path,
    ) -> Result<IndexedSegment> {
        match crate::engine::segment::load_segment_index(root) {
            Ok(segment) => Ok(segment),
            Err(err) if is_not_found_error(&err) => {
                Err(runtime_refresh_disappearance_error(root, &err))
            }
            Err(err) => {
                if let Some(details) = segment_validation_error_message(&err) {
                    Err(segment_validation_error(
                        root,
                        SegmentValidationContext::RuntimeRefresh,
                        &details,
                    ))
                } else {
                    Err(err)
                }
            }
        }
    }
}
