use super::*;

impl ChunkStorage {
    pub(in crate::engine::storage_engine) fn tombstone_path(&self) -> Option<PathBuf> {
        self.persisted
            .numeric_lane_path
            .as_ref()
            .or(self.persisted.blob_lane_path.as_ref())
            .map(|base| base.join(tombstone::TOMBSTONES_FILE_NAME))
    }

    pub(in crate::engine::storage_engine) fn retry_tombstone_sync(
        &self,
        pending: &mut bool,
    ) -> Result<()> {
        if *pending {
            if let Some(path) = self.tombstone_path() {
                crate::engine::fs_utils::sync_parent_dir(&path)?;
            }
            *pending = false;
        }
        Ok(())
    }

    pub(in crate::engine::storage_engine) fn sync_tombstones(&self) -> Result<()> {
        self.retry_tombstone_sync(&mut self.visibility.delete_pending_sync.lock())
    }

    /// Called once before publishing the database to workers or readers.
    pub(in crate::engine::storage_engine) fn load_tombstones_index(&self) -> Result<()> {
        let loaded = tombstone::load_index(
            self.persisted.numeric_lane_path.as_deref(),
            self.persisted.blob_lane_path.as_deref(),
            &self.catalog.registry.read(),
        )?;
        if let Some(id) = loaded.keys().copied().max() {
            self.catalog.registry.write().reserve_series_id(id)?;
        }
        self.apply_tombstones(loaded)
    }

    pub(in crate::engine::storage_engine) fn apply_tombstones(
        &self,
        updates: TombstoneMap,
    ) -> Result<()> {
        if updates.is_empty() {
            return Ok(());
        }
        let _guard = self.visibility_write_fence();
        let changed = updates.keys().copied().collect::<BTreeSet<_>>();
        let mut tombstones = self.visibility.tombstones.write();
        self.with_included_memory_delta(
            &self.memory.tombstone_used_bytes,
            &mut tombstones,
            |tombstones| Self::tombstone_map_memory_usage_bytes(tombstones),
            |tombstones| tombstones.extend(updates),
        );
        drop(tombstones);
        #[cfg(test)]
        self.invoke_tombstone_post_swap_pre_visibility_hook();
        self.bump_visibility_state_generation();
        self.refresh_series_visible_timestamp_cache_locked(changed)
    }

    pub(in crate::engine::storage_engine) fn timestamp_survives_tombstones(
        timestamp: i64,
        tombstone_ranges: Option<&[TombstoneRange]>,
    ) -> bool {
        !tombstone_ranges
            .is_some_and(|ranges| tombstone::timestamp_is_tombstoned(timestamp, ranges))
    }
}
