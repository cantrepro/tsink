use super::super::{
    AtomicU64, BTreeSet, ChunkStorage, HashMap, Ordering, RwLock, SeriesId,
    SeriesVisibilityRangeSummary, SeriesVisibilitySummary,
};
use super::utilities::normalized_series_ids;
use super::write_memory::with_included_memory_delta;
use super::MemoryDeltaBytes;

impl ChunkStorage {
    // Plan both hash table resizes and growth of the per-series range vectors.
    pub(in crate::engine::storage_engine) fn visibility_growth_bytes(
        summaries: &HashMap<SeriesId, SeriesVisibilitySummary>,
        additions: impl Iterator<Item = (SeriesId, usize)>,
    ) -> usize {
        let mut new_summaries = 0;
        let mut bytes = 0usize;
        for (id, count) in additions {
            let summary = summaries.get(&id);
            new_summaries += usize::from(summary.is_none());
            bytes =
                bytes.saturating_add(SeriesVisibilitySummary::range_growth_bytes(summary, count));
        }
        bytes.saturating_add(Self::hash_map_growth_bytes(summaries, new_summaries))
    }
}

#[derive(Clone, Copy)]
pub(in crate::engine::storage_engine) struct SeriesTimestampWriteContext<'a> {
    pub(in crate::engine::storage_engine) tombstones:
        &'a RwLock<HashMap<SeriesId, Vec<crate::engine::tombstone::TombstoneRange>>>,
    pub(in crate::engine::storage_engine) series_visibility_summaries:
        &'a RwLock<HashMap<SeriesId, SeriesVisibilitySummary>>,
    pub(in crate::engine::storage_engine) live_series_pruning_generation: &'a AtomicU64,
    pub(in crate::engine::storage_engine) accounting_enabled: bool,
    pub(in crate::engine::storage_engine) metadata_used_bytes: &'a AtomicU64,
}

impl SeriesTimestampWriteContext<'_> {
    // Account for the table capacity and just the range vectors being changed.
    pub(in crate::engine::storage_engine) fn with_visibility_state_memory_delta(
        self,
        mutate: impl FnOnce(&mut HashMap<SeriesId, SeriesVisibilitySummary>, &mut MemoryDeltaBytes),
    ) {
        let mut summaries = self.series_visibility_summaries.write();
        let mut delta = MemoryDeltaBytes::default();
        let before = ChunkStorage::hash_map_memory_usage_bytes(&summaries);
        mutate(&mut summaries, &mut delta);
        if self.accounting_enabled {
            delta.record_change(
                before,
                ChunkStorage::hash_map_memory_usage_bytes(&summaries),
            );
            delta.apply(self.metadata_used_bytes);
        }
        self.live_series_pruning_generation
            .fetch_add(1, Ordering::AcqRel);
    }

    fn merge_ranges_into_visibility_summary(
        summary: &mut SeriesVisibilitySummary,
        new_ranges: Vec<SeriesVisibilityRangeSummary>,
    ) {
        summary.ranges.extend(new_ranges);
        if SeriesVisibilitySummary::normalize_ranges(&mut summary.ranges) {
            // Backfill can merge retained ranges and make room for older ones.
            // Only a full rebuild can recover ranges discarded by an earlier trim.
            let first_retained = summary.ranges.first().map(|range| range.min_ts);
            summary.exhaustive_floor_inclusive = if summary.truncated_before_floor {
                summary.exhaustive_floor_inclusive.max(first_retained)
            } else {
                first_retained
            };
            summary.truncated_before_floor = true;
        } else if !summary.truncated_before_floor {
            summary.exhaustive_floor_inclusive = summary.ranges.first().map(|range| range.min_ts);
        }
    }

    pub(in crate::engine::storage_engine) fn note_series_timestamps<I>(self, series_timestamps: I)
    where
        I: IntoIterator<Item = (SeriesId, i64)>,
    {
        let tombstones = self.tombstones.read();
        let mut updates = HashMap::<SeriesId, (i64, Vec<SeriesVisibilityRangeSummary>)>::new();
        for (series_id, timestamp) in series_timestamps {
            if !ChunkStorage::timestamp_survives_tombstones(
                timestamp,
                tombstones.get(&series_id).map(Vec::as_slice),
            ) {
                continue;
            }

            let (latest, ranges) = updates
                .entry(series_id)
                .or_insert_with(|| (timestamp, Vec::new()));
            *latest = (*latest).max(timestamp);
            // Dense batches only need one interval per contiguous run.
            // Preserve gaps exactly, including for descending backfills.
            if let Some(last) = ranges.last_mut().filter(|r| {
                timestamp >= r.min_ts.saturating_sub(1) && timestamp <= r.max_ts.saturating_add(1)
            }) {
                last.min_ts = last.min_ts.min(timestamp);
                last.max_ts = last.max_ts.max(timestamp);
            } else {
                ranges.push(SeriesVisibilityRangeSummary {
                    min_ts: timestamp,
                    max_ts: timestamp,
                    exact: true,
                });
            }
        }
        drop(tombstones);
        self.with_visibility_state_memory_delta(|summaries, delta| {
            for (series_id, (timestamp, ranges)) in updates {
                let summary = summaries.entry(series_id).or_default();
                summary.latest_visible_timestamp =
                    summary.latest_visible_timestamp.max(Some(timestamp));
                let before = summary.range_bytes();
                Self::merge_ranges_into_visibility_summary(summary, ranges);
                delta.record_change(before, summary.range_bytes());
            }
        });
    }
}

#[derive(Clone, Copy)]
pub(in crate::engine::storage_engine) struct MaterializedSeriesWriteContext<'a> {
    pub(in crate::engine::storage_engine) accounting_enabled: bool,
    pub(in crate::engine::storage_engine) materialized_series: &'a RwLock<BTreeSet<SeriesId>>,
    pub(in crate::engine::storage_engine) live_series_pruning_generation: &'a AtomicU64,
    pub(in crate::engine::storage_engine) metadata_used_bytes: &'a AtomicU64,
}

impl<'a> MaterializedSeriesWriteContext<'a> {
    pub(in crate::engine::storage_engine) fn insert_materialized_series_ids<I>(
        self,
        series_ids: I,
    ) -> Vec<SeriesId>
    where
        I: IntoIterator<Item = SeriesId>,
    {
        let series_ids = normalized_series_ids(series_ids);
        if series_ids.is_empty() {
            return Vec::new();
        }

        let mut materialized_series = self.materialized_series.write();
        let inserted_series_ids = with_included_memory_delta(
            self.accounting_enabled,
            self.metadata_used_bytes,
            &mut materialized_series,
            |materialized_series| {
                ChunkStorage::btree_set_series_id_memory_usage_bytes(materialized_series)
            },
            |materialized_series| {
                let mut inserted = Vec::with_capacity(series_ids.len());
                for series_id in series_ids {
                    if materialized_series.insert(series_id) {
                        inserted.push(series_id);
                    }
                }
                inserted
            },
        );
        if !inserted_series_ids.is_empty() {
            self.live_series_pruning_generation
                .fetch_add(1, Ordering::AcqRel);
        }
        inserted_series_ids
    }

    pub(in crate::engine::storage_engine) fn remove_materialized_series_ids<I>(
        self,
        series_ids: I,
    ) -> Vec<SeriesId>
    where
        I: IntoIterator<Item = SeriesId>,
    {
        let series_ids = normalized_series_ids(series_ids);
        if series_ids.is_empty() {
            return Vec::new();
        }

        let mut materialized_series = self.materialized_series.write();
        with_included_memory_delta(
            self.accounting_enabled,
            self.metadata_used_bytes,
            &mut materialized_series,
            |materialized_series| {
                ChunkStorage::btree_set_series_id_memory_usage_bytes(materialized_series)
            },
            |materialized_series| {
                let mut removed = Vec::with_capacity(series_ids.len());
                for series_id in series_ids {
                    if materialized_series.remove(&series_id) {
                        removed.push(series_id);
                    }
                }
                removed
            },
        )
    }
}
