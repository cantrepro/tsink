use super::*;
use crate::engine::tombstone::{self, TombstoneMap, TombstoneRange};

impl TombstoneRange {
    fn from_selection(selection: &SeriesSelection) -> Result<Self> {
        let (start, end) = selection
            .normalized_time_range()?
            .unwrap_or((i64::MIN, i64::MAX));
        Ok(Self { start, end })
    }
}

impl ChunkStorage {
    fn publish_tombstone_delete(
        &self,
        tombstone: TombstoneRange,
        matched_series_ids: &[SeriesId],
    ) -> Result<usize> {
        let updated_series_ids = self.with_visibility_write_stage(|| {
            // Tombstone updates are read-modify-write operations. Recompute them after
            // acquiring the visibility fence so concurrent deletes cannot overwrite one
            // another with snapshots prepared before either publication committed.
            let updated_tombstones = self.tombstone_read_context().with_tombstones(|current| {
                let mut updates = TombstoneMap::with_capacity(matched_series_ids.len());
                for series_id in matched_series_ids {
                    let mut ranges = current.get(series_id).cloned().unwrap_or_default();
                    tombstone::merge_tombstone_range(&mut ranges, tombstone);
                    if current.get(series_id) != Some(&ranges) {
                        updates.insert(*series_id, ranges);
                    }
                }
                updates
            });
            if updated_tombstones.is_empty() {
                return Ok(Vec::new());
            }

            let updated_series_ids = updated_tombstones.keys().copied().collect::<Vec<_>>();
            self.tombstone_publication_context()
                .publish_tombstone_updates_locked(
                    self,
                    self.tombstone_index_context(),
                    updated_tombstones,
                )?;
            Ok(updated_series_ids)
        })?;
        if updated_series_ids.is_empty() {
            return Ok(0);
        }

        let _ = self.live_series_ids(updated_series_ids.iter().copied(), true)?;
        self.notify_compaction_thread();
        Ok(updated_series_ids.len())
    }
    pub(super) fn delete_series_api(
        &self,
        selection: &SeriesSelection,
    ) -> Result<DeleteSeriesResult> {
        self.ensure_open()?;
        self.tombstone_index_context()
            .ensure_delete_tombstone_persistence_supported()?;
        let tombstone = TombstoneRange::from_selection(selection)?;
        let matched_series = self.select_series_impl(selection)?;
        if matched_series.is_empty() {
            return Ok(DeleteSeriesResult::default());
        }

        let series_ids = self.existing_series_ids_for_metric_series(matched_series);
        if series_ids.is_empty() {
            return Ok(DeleteSeriesResult::default());
        }

        let matched_series = saturating_u64_from_usize(series_ids.len());
        #[cfg(test)]
        self.invoke_tombstone_pre_publication_hook();
        let tombstones_applied =
            saturating_u64_from_usize(self.publish_tombstone_delete(tombstone, &series_ids)?);

        Ok(DeleteSeriesResult {
            matched_series,
            tombstones_applied,
        })
    }

    pub(super) fn apply_tombstone_filter(&self, series_id: SeriesId, points: &mut Vec<DataPoint>) {
        if points.is_empty() {
            return;
        }

        self.tombstone_read_context()
            .with_series_tombstone_ranges(series_id, |ranges| {
                let Some(ranges) = ranges else {
                    return;
                };
                if ranges.is_empty() {
                    return;
                }
                points.retain(|point| !tombstone::timestamp_is_tombstoned(point.timestamp, ranges));
            });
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
