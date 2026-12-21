use super::*;
impl ChunkStorage {
    pub(in crate::engine::storage_engine) fn update_visible_segment_count(&self) {
        self.observability.flush.segments_visible.store(
            self.persisted.persisted_index.read().segments_by_root.len() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }
    pub(in super::super) fn apply_persisted_catalog_transition_phase(
        &self,
        transition: PersistedCatalogTransition,
        current_visibility_generation: u64,
    ) -> Result<PersistedCatalogRefreshApply> {
        if transition
            .visibility_fence
            .is_some_and(|fence| !fence.matches(current_visibility_generation))
        {
            return Ok(PersistedCatalogRefreshApply::SkippedStaleVisibleState);
        }

        self.add_persisted_segments_from_loaded(transition.loaded_segments)?;
        self.remove_persisted_segment_roots(&transition.removed_roots)?;

        self.update_visible_segment_count();
        if let Some(tombstones) = transition.tombstones {
            self.tombstone_publication_context()
                .replace_loaded_tombstones_index_locked(self, tombstones)?;
        }
        if let Some(registry_catalog_sources) = transition.registry_catalog_sources {
            self.persist_series_registry_index_with_catalog_sources(&registry_catalog_sources)?;
        }

        Ok(PersistedCatalogRefreshApply::Applied)
    }
}
