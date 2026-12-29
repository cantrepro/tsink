use super::*;
use crate::engine::tombstone::{self, TombstoneMap, TombstoneRange};
use crate::query_matcher::CompiledSelection;
use std::ops::Range;

// Validation can precede the writer drain. Resolving the key cannot: an
// intervening delete and backfill may give the same key a different ID.
pub(super) enum EditTarget<'a> {
    Selection(CompiledSelection<'a>),
    Exact(&'a MetricSeries, TombstoneRange),
}

impl<'a> EditTarget<'a> {
    pub(super) fn exact(series: &'a MetricSeries, range: Range<i64>) -> Result<Self> {
        let Range { start, end } = range;
        ChunkStorage::validate_select_request(&series.name, series.labels(), start, end)?;
        Ok(Self::Exact(series, TombstoneRange { start, end }))
    }

    pub(super) fn range(&self) -> TombstoneRange {
        match self {
            Self::Selection(filter) => {
                let (start, end) = filter.range.unwrap_or((i64::MIN, i64::MAX));
                TombstoneRange { start, end }
            }
            Self::Exact(_, range) => *range,
        }
    }

    pub(super) fn matching_ids(
        &self,
        storage: &ChunkStorage,
        cutoff: i64,
    ) -> Result<Vec<SeriesId>> {
        match self {
            Self::Selection(filter) => storage.matching_series_ids(filter, cutoff),
            Self::Exact(key, range) => {
                let Some(id) = storage.resolve_exact_id(key) else {
                    return Ok(Vec::new());
                };
                let ids = std::iter::once(id).collect();
                Ok(storage
                    .series_postings_with_data_in_time_range(
                        ids,
                        range.start.max(cutoff),
                        range.end,
                    )?
                    .into_iter()
                    .collect())
            }
        }
    }
}

impl ChunkStorage {
    fn resolve_exact_id(&self, key: &MetricSeries) -> Option<SeriesId> {
        self.catalog
            .registry
            .read()
            .resolve_existing(&key.name, key.labels())
            .map(|series| series.series_id)
    }

    // Live writers hold a permit. Mask changes and edits require all permits.
    // Replay may contain legitimate writes committed before a durable mask.
    pub(super) fn check_masked_rows<'a>(
        &self,
        rows: impl ExactSizeIterator<Item = crate::SampleRef<'a>>,
    ) -> Result<()> {
        if rows.len() == 0 || self.visibility.tombstones.read().is_empty() {
            return Ok(());
        }
        let registry = self.catalog.registry.read();
        let masks = self.visibility.tombstones.read();
        for (metric, labels, point) in rows {
            let timestamp = point.timestamp;
            if let Some(series) = registry.resolve_existing(metric, labels) {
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
        self.mask_target(EditTarget::Selection(selection.compile()?))
    }

    pub(crate) fn mask_exact(
        &self,
        series: &MetricSeries,
        range: Range<i64>,
    ) -> Result<DeleteSeriesResult> {
        self.ensure_open()?;
        self.mask_target(EditTarget::exact(series, range)?)
    }

    pub(crate) fn masked_ranges(&self, series: &MetricSeries) -> Result<Vec<Range<i64>>> {
        self.ensure_open()?;
        crate::validation::validate_metric(&series.name)?;
        crate::validation::validate_labels(series.labels())?;
        // Discovery omits fully hidden keys. Resolve directly under the
        // same fence as mask publication. Both load and merge normalize
        // the intervals, including adjacency at the timestamp extremes.
        let _visibility = self.visibility_read_fence();
        self.ensure_open()?;
        let Some(id) = self.resolve_exact_id(series) else {
            return Ok(Vec::new());
        };
        let masks = self.visibility.tombstones.read();
        Ok(masks
            .get(&id)
            .into_iter()
            .flatten()
            .map(|r| r.start..r.end)
            .collect())
    }

    fn mask_target(&self, target: EditTarget<'_>) -> Result<DeleteSeriesResult> {
        let tombstone = target.range();
        #[cfg(test)]
        self.invoke_tombstone_pre_publication_hook();
        // No insert may validate against the previous mask and then commit
        // after this one. A destructive edit cannot change IDs mid-selection.
        let _writers = self
            .runtime
            .write_limiter
            .acquire_all(self.runtime.write_timeout)?;
        self.ensure_open()?;
        let series_ids = match target {
            EditTarget::Selection(filter) => self
                .matching_series_ids(&filter, self.active_retention_cutoff().unwrap_or(i64::MIN))?,
            EditTarget::Exact(key, _) => {
                // Exact masks target a live or already masked identity, even
                // when the requested interval contains no points.
                let id = self
                    .resolve_exact_id(key)
                    .ok_or(TsinkError::SeriesNotFound)?;
                let masked = self.visibility.tombstones.read().contains_key(&id);
                if !masked && self.live_series_ids([id], false)?.is_empty() {
                    return Err(TsinkError::SeriesNotFound);
                }
                vec![id]
            }
        };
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
