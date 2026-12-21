//! Retention uses the segment writer's normal staging and inventory commit.
//! Complete outputs are safe overlaps until the new inventory is durable.
use super::super::inventory::{
    RetentionPlan, SegmentInventory, SegmentInventoryEntry, SegmentLaneFamily,
};
use super::super::*;
use crate::engine::segment::{
    load_segment_index, retire_segment, IndexedSegment, SegmentValidationContext,
};

struct Rewrite {
    outputs: Vec<PathBuf>,
    inputs: Vec<PathBuf>,
    loaded: Vec<IndexedSegment>,
    expired: usize,
}

impl ChunkStorage {
    pub(in super::super) fn active_retention_cutoff(&self) -> Option<i64> {
        if !self.runtime.retention_enforced {
            return None;
        }
        self.retention_recency_reference_timestamp()
            .map(|r| r.saturating_sub(self.runtime.retention_window))
    }

    #[cfg(test)]
    pub(in super::super) fn set_post_flush_maintenance_stage_hook<F>(&self, hook: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        *self
            .persist_test_hooks
            .post_flush_maintenance_stage_hook
            .write() = Some(Arc::new(hook));
    }

    #[cfg(test)]
    pub(in super::super) fn clear_post_flush_maintenance_stage_hook(&self) {
        *self
            .persist_test_hooks
            .post_flush_maintenance_stage_hook
            .write() = None;
    }

    fn retention_enabled(&self) -> bool {
        self.runtime.retention_enforced
            && (self.persisted.numeric_lane_path.is_some()
                || self.persisted.blob_lane_path.is_some())
    }

    pub(in super::super) fn schedule_startup_maintenance(&self) {
        self.coordination
            .startup_metadata_reconcile_pending
            .store(true, Ordering::Release);
        if self.retention_enabled() {
            self.coordination
                .post_flush_maintenance_pending
                .store(true, Ordering::Release);
        }
    }

    pub(in super::super) fn schedule_post_flush_maintenance(&self) -> Result<()> {
        if self.retention_enabled() {
            self.coordination
                .post_flush_maintenance_pending
                .store(true, Ordering::Release);
            if self.has_persisted_refresh_thread() {
                self.notify_persisted_refresh_thread();
            } else {
                self.run_post_flush_maintenance_if_pending()?;
            }
        }
        Ok(())
    }

    pub(in super::super) fn run_post_flush_maintenance_if_pending(&self) -> Result<bool> {
        let pending = &self.coordination.post_flush_maintenance_pending;
        let reconcile = &self.coordination.startup_metadata_reconcile_pending;
        let sweep = pending.swap(false, Ordering::AcqRel);
        if sweep {
            self.sweep_expired_persisted_segments()
                .inspect_err(|_| pending.store(true, Ordering::Release))?;
        }
        if reconcile.swap(false, Ordering::AcqRel) {
            self.reconcile_live_metadata_indexes()
                .inspect_err(|_| reconcile.store(true, Ordering::Release))?;
            return Ok(true);
        }
        Ok(sweep)
    }

    fn retention_plan(&self, cutoff: i64) -> RetentionPlan {
        let entries = self
            .persisted
            .persisted_index
            .read()
            .segments_by_root
            .iter()
            .map(|(root, state)| SegmentInventoryEntry {
                lane: state.lane,
                root: root.clone(),
                manifest: state.manifest.clone(),
            })
            .collect();
        SegmentInventory::from_entries(entries).retention_plan(cutoff)
    }

    pub(in super::super) fn sweep_expired_persisted_segments(&self) -> Result<usize> {
        if !self.retention_enabled() {
            return Ok(0);
        }
        let _compaction = self.compaction_gate();
        self.apply_known_dirty_persisted_refresh_if_pending()?;
        let Some(cutoff) = self.active_retention_cutoff() else {
            return Ok(0);
        };
        if !self.persisted.persisted_index_dirty.load(Ordering::Acquire)
            && self.retention_plan(cutoff).is_empty()
        {
            return Ok(0);
        }
        // Only rescan the tree before destructive work or when recovering an
        // unknown change. Reconcile overlapping roots before planning removals.
        if !self.refresh_inventory_under_gate(SegmentValidationContext::Maintenance)? {
            self.coordination
                .post_flush_maintenance_pending
                .store(true, Ordering::Release);
            return Ok(0);
        }
        let plan = self.retention_plan(cutoff);
        if plan.is_empty() {
            return Ok(0);
        }
        #[cfg(test)]
        {
            let hook = self
                .persist_test_hooks
                .post_flush_maintenance_stage_hook
                .read()
                .clone();
            if let Some(hook) = hook {
                hook()
            }
        }
        let rewrite = self.prepare_rewrite(plan, cutoff)?;
        #[cfg(test)]
        crate::engine::interruption::hit("retention.staged");
        // Deleting the sample that anchored the cutoff can move it backwards.
        // A stale rewrite must leave those now-visible samples in the inputs.
        let deletion = self.visibility.delete_pending_sync.lock();
        if self
            .active_retention_cutoff()
            .is_none_or(|now| now < cutoff)
        {
            drop(deletion);
            for root in rewrite.outputs {
                retire_segment(&root)?
            }
            self.coordination
                .post_flush_maintenance_pending
                .store(true, Ordering::Release);
            return Ok(0);
        }
        // From the first inventory rename onwards a recovery may depend on an
        // output, even if syncing the directory or updating the other lane fails.
        self.persisted
            .persisted_index_dirty
            .store(true, Ordering::Release);
        self.publish_segment_inventory(&rewrite.outputs, &rewrite.inputs)?;
        #[cfg(test)]
        crate::engine::interruption::hit("retention.committed");
        {
            let _visibility = self.visibility_write_fence();
            self.add_persisted_segments_from_loaded(rewrite.loaded)?;
            self.remove_persisted_segment_roots(&rewrite.inputs)?;
            self.update_visible_segment_count();
            self.evict_persisted_sealed_chunks();
        }
        drop(deletion);
        self.persist_series_registry_index()?;
        self.reconcile_live_metadata_indexes()?;
        for root in &rewrite.inputs {
            retire_segment(root)?;

            #[cfg(test)]
            crate::engine::interruption::hit("retention.removed");
        }
        self.persisted
            .persisted_index_dirty
            .store(false, Ordering::Release);
        self.observability
            .flush
            .expired_segments_total
            .fetch_add(rewrite.expired as u64, Ordering::Relaxed);
        Ok(rewrite.expired)
    }

    fn prepare_rewrite(&self, plan: RetentionPlan, cutoff: i64) -> Result<Rewrite> {
        let mut rewrite = Rewrite {
            expired: plan.expired_actions.len(),
            inputs: plan.expired_actions.into_iter().map(|e| e.root).collect(),
            outputs: Vec::new(),
            loaded: Vec::new(),
        };
        let prepare = (|| -> Result<()> {
            for entry in plan.rewrite_actions {
                let compactor = match entry.lane {
                    SegmentLaneFamily::Numeric => self.persisted.numeric_compactor.as_ref(),
                    SegmentLaneFamily::Blob => self.persisted.blob_compactor.as_ref(),
                }
                .ok_or_else(|| {
                    TsinkError::InvalidConfiguration("missing segment lane for retention".into())
                })?;
                let segment = load_segment_index(&entry.root)?;
                if segment.manifest != entry.manifest {
                    return Err(TsinkError::DataCorruption(format!(
                        "retention input changed at {}",
                        entry.root.display()
                    )));
                }
                let outcome = compactor.stage_segment_rewrite_with_retention(&segment, cutoff)?;
                rewrite.outputs.extend(outcome.output_roots);
                rewrite.inputs.push(entry.root);
            }
            for root in &rewrite.outputs {
                rewrite.loaded.push(load_segment_index(root)?);
            }
            Ok(())
        })();
        if let Err(error) = prepare {
            for root in &rewrite.outputs {
                retire_segment(root).map_err(|cleanup| {
                    TsinkError::Other(format!(
                        "retention rewrite failed ({error}), could not remove {} ({cleanup})",
                        root.display()
                    ))
                })?;
            }
            return Err(error);
        }
        Ok(rewrite)
    }
}
