//! The compaction gate serializes registry files with their immutable
//! segments. Startup and the final checkpoint run with no competing pass.

use super::super::*;
use crate::engine::fs_utils::{path_exists_no_follow, remove_path_if_exists_and_sync_parent};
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
        self.with_included_memory_delta(
            &self.memory.registry_used_bytes,
            &mut *self.catalog.registry.write(),
            SeriesRegistry::memory_usage_bytes,
            |current| *current = registry,
        );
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
            self.checkpoint_registry_files(path)?;
            self.catalog.delta_series_count.store(0, Ordering::Release);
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

    fn checkpoint_registry_files(&self, path: &Path) -> Result<()> {
        let delta = SeriesRegistry::incremental_path(path);
        let dir = SeriesRegistry::incremental_dir(path);
        SeriesRegistry::incremental_segment_paths(path)?;
        if path_exists_no_follow(&delta)? && !std::fs::symlink_metadata(&delta)?.is_file() {
            return Err(TsinkError::UnsupportedFormat(format!(
                "invalid incremental registry {}",
                delta.display()
            )));
        }
        let bytes = self.catalog.registry.read().snapshot_bytes()?;
        crate::engine::fs_utils::write_file_atomically_and_sync_parent(path, &bytes)?;
        remove_path_if_exists_and_sync_parent(&delta)?;
        remove_path_if_exists_and_sync_parent(&dir)
    }
}
