use super::*;
use crate::engine::tombstone::{self, TombstoneMap, TombstoneRange};

impl TombstoneRange {
    pub(super) fn from_selection(filter: &crate::query_matcher::CompiledSelection<'_>) -> Self {
        let (start, end) = filter.range.unwrap_or((i64::MIN, i64::MAX));
        Self { start, end }
    }
}

impl ChunkStorage {
    // Live writers hold a permit. Mask changes and edits require all permits.
    // Replay may contain legitimate writes committed before a durable mask.
    pub(super) fn check_masked_rows(&self, rows: &[Row]) -> Result<()> {
        if rows.is_empty() || self.visibility.tombstones.read().is_empty() {
            return Ok(());
        }
        let registry = self.catalog.registry.read();
        let masks = self.visibility.tombstones.read();
        for row in rows {
            let timestamp = row.data_point().timestamp;
            if let Some(series) = registry.resolve_existing(row.metric(), row.labels()) {
                if !Self::timestamp_survives_tombstones(
                    timestamp,
                    masks.get(&series.series_id).map(Vec::as_slice),
                ) {
                    return Err(TsinkError::RangeMasked { timestamp });
                }
            }
        }
        Ok(())
    }

    fn publish_tombstone_delete(
        &self,
        tombstone: TombstoneRange,
        matched_series_ids: &[SeriesId],
    ) -> Result<usize> {
        // Serialize the entire read-modify-write without holding the read
        // visibility fence across storage I/O.
        let mut pending = self.visibility.delete_pending_sync.lock();
        self.retry_tombstone_sync(&mut pending)?;
        let updates = {
            let current = self.visibility.tombstones.read();
            let mut updates = TombstoneMap::new();
            for id in matched_series_ids {
                let mut ranges = current.get(id).cloned().unwrap_or_default();
                tombstone::merge_tombstone_range(&mut ranges, tombstone);
                if current.get(id) != Some(&ranges) {
                    updates.insert(*id, ranges);
                }
            }
            updates
        };
        if updates.is_empty() {
            return Ok(0);
        }
        let updated_series_ids = updates.keys().copied().collect::<Vec<_>>();
        // Make the series definitions durable before referencing their IDs.
        if let Some(wal) = &self.persisted.wal {
            wal.sync_before_flush()?;
        }
        let commit = if let Some(path) = self.tombstone_path() {
            let keys = tombstone::identities(&self.catalog.registry.read(), &updates);
            tombstone::persist_tombstone_updates(&path, &updates, keys)
        } else {
            Ok(())
        };
        match commit {
            Err(TsinkError::CommitUncertain { .. }) => *pending = true,
            Err(err) => return Err(err),
            Ok(()) => {}
        }
        self.apply_tombstones(updates)?;
        drop(pending);
        commit?;
        let _ = self.live_series_ids(updated_series_ids.iter().copied(), true)?;
        self.notify_compaction_thread();
        Ok(updated_series_ids.len())
    }
    pub fn mask_series(&self, selection: &SeriesSelection) -> Result<DeleteSeriesResult> {
        self.ensure_open()?;
        let filter = selection.compile()?;
        let tombstone = TombstoneRange::from_selection(&filter);
        #[cfg(test)]
        self.invoke_tombstone_pre_publication_hook();
        // No insert may validate against the previous mask and then commit
        // after this one. A destructive edit cannot change IDs mid-selection.
        let _writers = self
            .runtime
            .write_limiter
            .acquire_all(self.runtime.write_timeout)?;
        self.ensure_open()?;
        let series_ids = self.matching_series_ids(&filter)?;
        if series_ids.is_empty() {
            return Ok(DeleteSeriesResult::default());
        }

        let matched_series = saturating_u64_from_usize(series_ids.len());
        let tombstones_applied =
            saturating_u64_from_usize(self.publish_tombstone_delete(tombstone, &series_ids)?);

        Ok(DeleteSeriesResult {
            matched_series,
            tombstones_applied,
        })
    }

    #[cfg(test)]
    pub(super) fn invoke_tombstone_pre_publication_hook(&self) {
        let hook = self
            .persist_test_hooks
            .tombstone_pre_publication_hook
            .read()
            .clone();
        if let Some(hook) = hook {
            hook();
        }
    }

    #[cfg(test)]
    pub(super) fn set_tombstone_pre_publication_hook<F>(&self, hook: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        *self
            .persist_test_hooks
            .tombstone_pre_publication_hook
            .write() = Some(Arc::new(hook));
    }

    #[cfg(test)]
    pub(super) fn clear_tombstone_pre_publication_hook(&self) {
        self.persist_test_hooks
            .tombstone_pre_publication_hook
            .write()
            .take();
    }

    #[cfg(test)]
    pub(super) fn invoke_tombstone_post_swap_pre_visibility_hook(&self) {
        let hook = self
            .persist_test_hooks
            .tombstone_post_swap_pre_visibility_hook
            .read()
            .clone();
        if let Some(hook) = hook {
            hook();
        }
    }

    #[cfg(test)]
    pub(super) fn set_tombstone_post_swap_pre_visibility_hook<F>(&self, hook: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        *self
            .persist_test_hooks
            .tombstone_post_swap_pre_visibility_hook
            .write() = Some(Arc::new(hook));
    }

    #[cfg(test)]
    pub(super) fn clear_tombstone_post_swap_pre_visibility_hook(&self) {
        *self
            .persist_test_hooks
            .tombstone_post_swap_pre_visibility_hook
            .write() = None;
    }
}
