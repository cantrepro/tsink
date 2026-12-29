use super::*;

impl ChunkStorage {
    pub(in crate::engine::storage_engine) fn refresh_missing_visibility_summaries(
        &self,
        series_ids: impl Iterator<Item = SeriesId>,
    ) -> Result<()> {
        let missing = self.with_series_visibility_summaries(|summaries| {
            series_ids
                .filter(|id| !summaries.contains_key(id))
                .collect::<Vec<_>>()
        });
        if !missing.is_empty() {
            self.refresh_series_visible_timestamp_cache(missing)?;
        }
        Ok(())
    }

    pub(in crate::engine::storage_engine) fn partition_series_by_retention<I>(
        &self,
        series_ids: I,
        retention_cutoff: i64,
    ) -> (Vec<SeriesId>, Vec<SeriesId>)
    where
        I: IntoIterator<Item = SeriesId>,
    {
        self.with_series_visibility_summaries(|summaries| {
            let mut live = Vec::new();
            let mut dead = Vec::new();
            for series_id in series_ids {
                if summaries
                    .get(&series_id)
                    .and_then(|summary| summary.latest_visible_timestamp)
                    .is_some_and(|latest| latest >= retention_cutoff)
                {
                    live.push(series_id);
                } else {
                    dead.push(series_id);
                }
            }
            (live, dead)
        })
    }

    pub(in crate::engine::storage_engine) fn series_visibility_state_memory_usage_bytes(
        summaries: &HashMap<SeriesId, SeriesVisibilitySummary>,
    ) -> usize {
        summaries.values().fold(
            Self::hash_map_memory_usage_bytes(summaries),
            |bytes, summary| bytes.saturating_add(summary.range_bytes()),
        )
    }

    fn single_timestamp_visibility_range(
        timestamp: i64,
        tombstone_ranges: Option<&[tombstone::TombstoneRange]>,
    ) -> Option<SeriesVisibilityRangeSummary> {
        Self::timestamp_survives_tombstones(timestamp, tombstone_ranges).then_some(
            SeriesVisibilityRangeSummary {
                min_ts: timestamp,
                max_ts: timestamp,
                exact: true,
            },
        )
    }

    fn chunk_bounds_visibility_range(
        min_ts: i64,
        max_ts: i64,
        point_count: u16,
        tombstone_ranges: Option<&[tombstone::TombstoneRange]>,
    ) -> Option<SeriesVisibilityRangeSummary> {
        if point_count == 0 || min_ts > max_ts {
            return None;
        }
        if tombstone_ranges
            .is_some_and(|ranges| tombstone::interval_fully_tombstoned(min_ts, max_ts, ranges))
        {
            return None;
        }
        if point_count == 1 {
            return Self::single_timestamp_visibility_range(max_ts, tombstone_ranges);
        }
        Some(SeriesVisibilityRangeSummary {
            min_ts,
            max_ts,
            exact: false,
        })
    }

    fn rebuild_series_visibility_summary_locked(
        &self,
        series_id: SeriesId,
        persisted_index: &PersistedIndexState,
        tombstone_ranges: Option<&[tombstone::TombstoneRange]>,
    ) -> Result<SeriesVisibilitySummary> {
        let latest_visible = self.latest_visible_timestamp_for_series_locked(
            series_id,
            persisted_index,
            tombstone_ranges,
        )?;
        let mut ranges = Vec::new();
        {
            let active = self.active_shard(series_id).read();
            if let Some(state) = active.get(&series_id) {
                ranges.extend(state.points_in_partition_order().filter_map(|point| {
                    Self::single_timestamp_visibility_range(point.ts, tombstone_ranges)
                }));
            }
        }
        {
            let sealed = self.sealed_shard(series_id).read();
            if let Some(chunks) = sealed.get(&series_id) {
                for chunk in chunks.values() {
                    let range = Self::chunk_bounds_visibility_range(
                        chunk.header.min_ts,
                        chunk.header.max_ts,
                        chunk.header.point_count,
                        tombstone_ranges,
                    );
                    ranges.extend(range);
                }
            }
        }
        if let Some(chunks) = persisted_index.chunk_refs.get(&series_id) {
            for chunk_ref in chunks {
                let range = Self::chunk_bounds_visibility_range(
                    chunk_ref.min_ts,
                    chunk_ref.max_ts,
                    chunk_ref.point_count,
                    tombstone_ranges,
                );
                ranges.extend(range);
            }
        }

        let truncated_before_floor = SeriesVisibilitySummary::normalize_ranges(&mut ranges);
        Ok(SeriesVisibilitySummary {
            latest_visible_timestamp: latest_visible,
            exhaustive_floor_inclusive: ranges.first().map(|range| range.min_ts),
            truncated_before_floor,
            ranges,
        })
    }

    pub(in crate::engine::storage_engine) fn clear_series_visible_timestamp_cache<I>(
        &self,
        series_ids: I,
        shrink: bool,
    ) where
        I: IntoIterator<Item = SeriesId>,
    {
        self.series_timestamp_write_context()
            .with_visibility_state_memory_delta(|summaries, delta| {
                for series_id in series_ids {
                    if let Some(summary) = summaries.remove(&series_id) {
                        delta.record_removal(summary.range_bytes());
                    }
                }
                if shrink {
                    summaries.shrink_to_fit();
                }
            });
    }

    pub(in crate::engine::storage_engine) fn refresh_series_visible_timestamp_cache<I>(
        &self,
        series_ids: I,
    ) -> Result<()>
    where
        I: IntoIterator<Item = SeriesId>,
    {
        let _visibility_guard = self.visibility_read_fence();
        // Discovery can see a provisional registry ID before validation.
        // Rollback will never publish that ID or retire a cached summary.
        let materialized = self.visibility.materialized_series.read();
        let series_ids = series_ids
            .into_iter()
            .filter(|id| materialized.contains(id))
            .collect::<Vec<_>>();
        drop(materialized);
        self.refresh_series_visible_timestamp_cache_locked(series_ids)
    }

    pub(in crate::engine::storage_engine) fn refresh_series_visible_timestamp_cache_locked<I>(
        &self,
        series_ids: I,
    ) -> Result<()>
    where
        I: IntoIterator<Item = SeriesId>,
    {
        let mut series_ids = series_ids.into_iter().collect::<Vec<_>>();
        if series_ids.is_empty() {
            return Ok(());
        }
        series_ids.sort_unstable();
        series_ids.dedup();

        let tombstones = self.visibility.tombstones.read();
        let persisted_index = self.persisted.persisted_index.read();
        let mut updates = Vec::with_capacity(series_ids.len());

        for series_id in series_ids {
            let summary = self.rebuild_series_visibility_summary_locked(
                series_id,
                &persisted_index,
                tombstones.get(&series_id).map(Vec::as_slice),
            )?;
            updates.push((series_id, summary));
        }

        drop(persisted_index);
        drop(tombstones);

        self.series_timestamp_write_context()
            .with_visibility_state_memory_delta(|summaries, delta| {
                for (series_id, summary) in updates {
                    // Reuse an existing slot. HashMap::insert can grow a full table
                    // even when replacing an existing entry.
                    let entry = summaries.entry(series_id).or_default();
                    delta.record_change(entry.range_bytes(), summary.range_bytes());
                    *entry = summary;
                }
            });
        Ok(())
    }

    pub(in crate::engine::storage_engine) fn live_series_postings(
        &self,
        series_ids: RoaringTreemap,
        retention_cutoff: i64,
        prune_dead: bool,
    ) -> Result<RoaringTreemap> {
        if series_ids.is_empty() {
            return Ok(RoaringTreemap::new());
        }

        self.refresh_missing_visibility_summaries(series_ids.iter())?;

        let generation_before = prune_dead.then(|| self.live_series_pruning_generation());
        let (live_series_ids, dead_series_ids) =
            self.partition_series_by_retention(series_ids, retention_cutoff);
        let live_series_ids = live_series_ids.into_iter().collect();

        self.prune_dead_materialized_series_ids_if_stable(dead_series_ids, generation_before);

        Ok(live_series_ids)
    }

    pub(in crate::engine::storage_engine) fn live_series_ids<I>(
        &self,
        series_ids: I,
        prune_dead: bool,
    ) -> Result<Vec<SeriesId>>
    where
        I: IntoIterator<Item = SeriesId>,
    {
        let cutoff = self.active_retention_cutoff().unwrap_or(i64::MIN);
        Ok(self
            .live_series_postings(series_ids.into_iter().collect(), cutoff, prune_dead)?
            .iter()
            .collect())
    }
}
