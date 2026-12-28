//! The compaction gate serializes registry files with their immutable
//! segments. Startup and the final checkpoint run with no competing pass.

use super::super::*;
use crate::engine::fs_utils::remove_path_if_exists_and_sync_parent;
use crate::engine::segment::IndexedSegment;

impl ChunkStorage {
    pub(in super::super) fn replace_registry_from_persisted_state(
        &self,
        registry: SeriesRegistry,
        delta_series_count: usize,
    ) -> Result<()> {
        if let Some(id) = self.visibility.tombstones.read().keys().copied().max() {
            registry.reserve_series_id(id)?;
        }
        self.catalog.registry.write().install(registry);
        self.catalog.delta_series_count.store(
            saturating_u64_from_usize(delta_series_count),
            Ordering::Release,
        );
        Ok(())
    }

    pub(in super::super) fn checkpoint_series_registry_index(&self) -> Result<()> {
        self.write_registry(true, &[])
    }

    pub(in super::super) fn persist_series_registry_index(&self) -> Result<()> {
        self.write_registry(false, &[])
    }

    pub(in super::super) fn persist_flush_registry(&self, added: &[IndexedSegment]) -> Result<()> {
        self.write_registry(false, added)
    }

    fn write_registry(&self, checkpoint: bool, added: &[IndexedSegment]) -> Result<()> {
        let Some(path) = &self.persisted.series_index_path else {
            return Ok(());
        };
        let pending = self
            .catalog
            .pending_series_ids
            .read()
            .iter()
            .copied()
            .collect::<Vec<_>>();
        let current = self.catalog.delta_series_count.load(Ordering::Acquire);
        let projected = current.saturating_add(saturating_u64_from_usize(pending.len()));
        let checkpoint =
            checkpoint || projected >= REGISTRY_INCREMENTAL_CHECKPOINT_MAX_SERIES as u64;

        if checkpoint {
            self.checkpoint_registry_files(path, &BTreeSet::new())?;
        } else if !pending.is_empty() {
            let delta = self
                .catalog
                .registry
                .read()
                .series_subset(pending.iter().copied())?;
            delta.persist_incremental_to_snapshot_path(path)?;
            self.catalog
                .delta_series_count
                .store(projected, Ordering::Release);
        }

        // A concurrent commit may have added another definition after our
        // snapshot. Its next flush must still include that definition.
        if !pending.is_empty() {
            self.with_included_memory_delta(
                &self.memory.metadata_used_bytes,
                &mut *self.catalog.pending_series_ids.write(),
                Self::btree_set_series_id_memory_usage_bytes,
                |ids| {
                    for id in pending {
                        ids.remove(&id);
                    }
                },
            );
        }
        self.persist_catalog(path, added)
    }

    pub(super) fn checkpoint_registry_files(
        &self,
        path: &Path,
        excluded: &BTreeSet<SeriesId>,
    ) -> Result<()> {
        let dir = SeriesRegistry::incremental_dir(path);
        SeriesRegistry::incremental_segment_paths(path)?;
        self.catalog
            .registry
            .read()
            .persist_excluding(path, excluded)?;
        #[cfg(test)]
        crate::engine::interruption::hit("registry.checkpoint");
        remove_path_if_exists_and_sync_parent(&dir)?;
        self.catalog.delta_series_count.store(0, Ordering::Release);
        Ok(())
    }
}
