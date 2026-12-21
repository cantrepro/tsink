use super::super::inventory::{self, SegmentInventory};
#[cfg(test)]
use super::super::Arc;
use super::super::{
    AtomicBool, AtomicU64, ChunkStorage, Mutex, Ordering, Path, PathBuf,
    PendingPersistedSegmentDiff, PersistedIndexState, PersistedRefreshContext, Result, RwLock,
};
use super::*;
use crate::engine::segment::{
    is_not_found_error, runtime_refresh_disappearance_error, segment_validation_error,
    segment_validation_error_message, IndexedSegment, SegmentValidationContext,
};

struct PersistedCatalogRefreshSnapshot {
    visibility_fence: PersistedCatalogVisibilityFence,
    visible_roots: BTreeSet<PathBuf>,
    tombstones: crate::engine::tombstone::TombstoneMap,
}

#[derive(Clone, Copy)]
pub(super) struct CatalogRefreshContext<'a> {
    refresh: PersistedRefreshContext<'a>,
    persisted_index: &'a RwLock<PersistedIndexState>,
    persisted_index_dirty: &'a AtomicBool,
    pending_persisted_segment_diff: &'a Mutex<PendingPersistedSegmentDiff>,
    numeric_lane_path: Option<&'a Path>,
    blob_lane_path: Option<&'a Path>,
    visibility_state_generation: &'a AtomicU64,
    #[cfg(test)]
    persist_test_hooks: &'a super::super::PersistTestHooks,
}

impl<'a> CatalogRefreshContext<'a> {
    pub(super) fn try_claim_persisted_refresh(self) -> Option<PersistedRefreshClaim<'a>> {
        self.refresh
            .persisted_refresh_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| PersistedRefreshClaim {
                refresh: self.refresh,
            })
    }

    pub(super) fn take_known_persisted_segment_changes(self) -> PendingPersistedSegmentDiff {
        std::mem::take(&mut *self.pending_persisted_segment_diff.lock())
    }

    pub(super) fn restore_known_persisted_segment_changes(self, diff: PendingPersistedSegmentDiff) {
        if !diff.is_empty() {
            self.pending_persisted_segment_diff.lock().merge(diff);
        }
    }

    pub(super) fn has_known_persisted_segment_changes(self) -> bool {
        !self.pending_persisted_segment_diff.lock().is_empty()
    }

    pub(super) fn persisted_index_dirty(self) -> bool {
        self.persisted_index_dirty.load(Ordering::SeqCst)
    }

    pub(super) fn set_persisted_index_dirty(self, dirty: bool) {
        self.persisted_index_dirty.store(dirty, Ordering::SeqCst);
    }

    pub(super) fn runtime_refresh_segment_inventory(self) -> Result<SegmentInventory> {
        #[cfg(test)]
        self.invoke_full_inventory_scan_hook();

        inventory::build_segment_inventory_runtime_strict(
            self.numeric_lane_path,
            self.blob_lane_path,
        )
    }

    #[cfg(test)]
    fn invoke_full_inventory_scan_hook(self) {
        let hook = self
            .persist_test_hooks
            .full_inventory_scan_hook
            .read()
            .clone();
        if let Some(hook) = hook {
            hook();
        }
    }

    fn visibility_generation(self) -> u64 {
        self.visibility_state_generation.load(Ordering::Acquire)
    }

    fn capture_persisted_catalog_refresh_snapshot(self) -> Result<PersistedCatalogRefreshSnapshot> {
        let visibility_fence = PersistedCatalogVisibilityFence {
            visibility_generation: self.visibility_generation(),
        };
        let visible_roots = self
            .persisted_index
            .read()
            .segments_by_root
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>();
        let mut tombstones = crate::engine::tombstone::TombstoneMap::new();
        let mut paths = BTreeSet::new();
        if let Some(path) = self.numeric_lane_path {
            paths.insert(path.join(crate::engine::tombstone::TOMBSTONES_FILE_NAME));
        }
        if let Some(path) = self.blob_lane_path {
            paths.insert(path.join(crate::engine::tombstone::TOMBSTONES_FILE_NAME));
        }
        for path in paths {
            for (series_id, ranges) in crate::engine::tombstone::load_tombstones(&path)? {
                for range in ranges {
                    crate::engine::tombstone::merge_tombstone_range(
                        tombstones.entry(series_id).or_default(),
                        range,
                    );
                }
            }
        }
        Ok(PersistedCatalogRefreshSnapshot {
            visibility_fence,
            visible_roots,
            tombstones,
        })
    }

    fn current_persisted_segment_inventory_with_exclusions(
        self,
        numeric_exclusions: Option<&HashSet<PathBuf>>,
        blob_exclusions: Option<&HashSet<PathBuf>>,
    ) -> Result<SegmentInventory> {
        if self.numeric_lane_path.is_none() && self.blob_lane_path.is_none() {
            return Ok(SegmentInventory::default());
        }

        let entries =
            self.runtime_refresh_segment_inventory()?
                .entries()
                .iter()
                .filter(|entry| match entry.lane {
                    super::super::inventory::SegmentLaneFamily::Numeric => !numeric_exclusions
                        .is_some_and(|exclusions| exclusions.contains(&entry.root)),
                    super::super::inventory::SegmentLaneFamily::Blob => {
                        !blob_exclusions.is_some_and(|exclusions| exclusions.contains(&entry.root))
                    }
                })
                .cloned()
                .collect::<Vec<_>>();
        Ok(SegmentInventory::from_entries(entries))
    }

    fn load_inventory_catalog_refresh(
        self,
        snapshot: PersistedCatalogRefreshSnapshot,
        inventory: SegmentInventory,
    ) -> LoadedInventoryCatalogRefresh {
        LoadedInventoryCatalogRefresh {
            visibility_fence: snapshot.visibility_fence,
            visible_roots: snapshot.visible_roots,
            tombstones: snapshot.tombstones,
            inventory,
        }
    }

    pub(super) fn load_scanned_catalog_refresh_phase(
        self,
    ) -> Result<LoadedInventoryCatalogRefresh> {
        let snapshot = self.capture_persisted_catalog_refresh_snapshot()?;
        let inventory = self.current_persisted_segment_inventory_with_exclusions(None, None)?;
        Ok(self.load_inventory_catalog_refresh(snapshot, inventory))
    }
}

impl ChunkStorage {
    pub(super) fn catalog_refresh_context(&self) -> CatalogRefreshContext<'_> {
        CatalogRefreshContext {
            refresh: self.persisted_refresh_context(),
            persisted_index: &self.persisted.persisted_index,
            persisted_index_dirty: self.persisted.persisted_index_dirty.as_ref(),
            pending_persisted_segment_diff: &self.persisted.pending_persisted_segment_diff,
            numeric_lane_path: self.persisted.numeric_lane_path.as_deref(),
            blob_lane_path: self.persisted.blob_lane_path.as_deref(),
            visibility_state_generation: &self.visibility.visibility_state_generation,
            #[cfg(test)]
            persist_test_hooks: &self.persist_test_hooks,
        }
    }

    pub(in crate::engine::storage_engine) fn restore_known_persisted_segment_changes(
        &self,
        diff: PendingPersistedSegmentDiff,
    ) {
        self.catalog_refresh_context()
            .restore_known_persisted_segment_changes(diff);
    }

    pub(in crate::engine::storage_engine) fn has_known_persisted_segment_changes(&self) -> bool {
        self.catalog_refresh_context()
            .has_known_persisted_segment_changes()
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
