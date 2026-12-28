use super::*;

impl ChunkStorage {
    pub(in crate::engine::storage_engine) fn missing_visibility_summary_series_ids<I>(
        &self,
        series_ids: I,
    ) -> Vec<SeriesId>
    where
        I: IntoIterator<Item = SeriesId>,
    {
        self.with_series_visibility_summaries(|summaries| {
            series_ids
                .into_iter()
                .filter(|series_id| !summaries.contains_key(series_id))
                .collect()
        })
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

    fn repair_max_bounded_observed_timestamp_from_cache(
        &self,
        bounded_cache: &HashMap<SeriesId, Option<i64>>,
    ) {
        let repaired = bounded_cache
            .values()
            .copied()
            .flatten()
            .max()
            .unwrap_or(i64::MIN);
        self.visibility
            .max_bounded_observed_timestamp
            .store(repaired, Ordering::Release);
    }

    pub(in crate::engine::storage_engine) fn visibility_table_bytes(
        summaries: &HashMap<SeriesId, SeriesVisibilitySummary>,
        cache: &HashMap<SeriesId, Option<i64>>,
        bounded_cache: &HashMap<SeriesId, Option<i64>>,
    ) -> usize {
        Self::hash_map_memory_usage_bytes(summaries)
            .saturating_add(Self::hash_map_memory_usage_bytes(cache))
            .saturating_add(Self::hash_map_memory_usage_bytes(bounded_cache))
    }

    pub(in crate::engine::storage_engine) fn series_visibility_state_memory_usage_bytes(
        summaries: &HashMap<SeriesId, SeriesVisibilitySummary>,
        cache: &HashMap<SeriesId, Option<i64>>,
        bounded_cache: &HashMap<SeriesId, Option<i64>>,
    ) -> usize {
        let tables = Self::visibility_table_bytes(summaries, cache, bounded_cache);
        summaries.values().fold(tables, |bytes, summary| {
            bytes.saturating_add(summary.range_bytes())
        })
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
        bounded_cutoff: i64,
        next_skew: &mut i64,
    ) -> Result<SeriesVisibilitySummary> {
        let latest_visible = self.latest_visible_timestamp_for_series_locked(
            series_id,
            persisted_index,
            tombstone_ranges,
        )?;
        let latest_bounded_visible = match latest_visible {
            Some(latest) if latest <= bounded_cutoff => Some(latest),
            Some(_) => self.latest_visible_bounded_timestamp_for_series_locked(
                series_id,
                persisted_index,
                tombstone_ranges,
                bounded_cutoff,
            )?,
            None => None,
        };

        let skewed = self.runtime.retention_enforced
            && latest_visible.is_some_and(|latest| latest > bounded_cutoff);
        let mut ranges = Vec::new();
        {
            let active = self.active_shard(series_id).read();
            if let Some(state) = active.get(&series_id) {
                ranges.extend(state.points_in_partition_order().filter_map(|point| {
                    if skewed && point.ts > bounded_cutoff {
                        *next_skew = (*next_skew).min(point.ts);
                    }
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
                    let Some(range) = range else { continue };
                    if skewed {
                        range.note_next_skew(bounded_cutoff, next_skew, || {
                            if !chunk.points.is_empty() {
                                return Ok(chunk
                                    .points
                                    .iter()
                                    .map(|p| p.ts)
                                    .find(|ts| *ts > bounded_cutoff));
                            }
                            let count = usize::from(chunk.header.point_count);
                            let payload = &chunk.encoded_payload;
                            let index = Encoder::build_timestamp_search_index_from_payload(
                                chunk.header.ts_codec,
                                count,
                                payload,
                            )?;
                            index.first_after(
                                count,
                                Encoder::timestamp_payload_from_chunk_payload(payload)?,
                                bounded_cutoff,
                            )
                        })?;
                    }
                    ranges.push(range);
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
                let Some(range) = range else { continue };
                if skewed {
                    range.note_next_skew(bounded_cutoff, next_skew, || {
                        let index = self
                            .persisted_chunk_timestamp_search_index(persisted_index, chunk_ref)?;
                        let payload =
                            persisted_chunk_payload(&persisted_index.segment_maps, chunk_ref)?;
                        index.first_after(
                            usize::from(chunk_ref.point_count),
                            Encoder::timestamp_payload_from_chunk_payload(&payload)?,
                            bounded_cutoff,
                        )
                    })?;
                }
                ranges.push(range);
            }
        }

        let truncated_before_floor = SeriesVisibilitySummary::normalize_ranges(&mut ranges);
        Ok(SeriesVisibilitySummary {
            latest_visible_timestamp: latest_visible,
            latest_bounded_visible_timestamp: latest_bounded_visible,
            exhaustive_floor_inclusive: ranges.first().map(|range| range.min_ts),
            truncated_before_floor,
            ranges,
        })
    }

    fn replace_series_visible_timestamp_cache_entries(
        &self,
        updates: Vec<(SeriesId, SeriesVisibilitySummary)>,
    ) {
        let _recency_guard = self.visibility.recency_state_lock.lock();
        let current_bounded = self
            .visibility
            .max_bounded_observed_timestamp
            .load(Ordering::Acquire);
        let mut repair_needed = false;
        let mut next_bounded = current_bounded;
        let mut summaries = self.visibility.series_visibility_summaries.write();
        let mut cache = self.visibility.series_visible_max_timestamps.write();
        let mut bounded_cache = self
            .visibility
            .series_visible_bounded_max_timestamps
            .write();
        let timestamps = self.series_timestamp_write_context();
        timestamps.with_visibility_state_memory_delta(
            &mut summaries,
            &mut cache,
            &mut bounded_cache,
            |summaries, cache, bounded_cache, delta| {
                for (series_id, summary) in updates {
                    let latest = summary.latest_visible_timestamp;
                    let latest_bounded = summary.latest_bounded_visible_timestamp;
                    let bounded = bounded_cache.entry(series_id).or_default();
                    let previous_bounded = *bounded;
                    if previous_bounded == Some(current_bounded)
                        && latest_bounded.unwrap_or(i64::MIN) < current_bounded
                    {
                        repair_needed = true;
                    }

                    // Replacing an entry in a full HashMap with insert can
                    // grow the table even when no key was added. Reuse the
                    // existing slots just as incremental ingestion does.
                    let entry = summaries.entry(series_id).or_default();
                    delta.record_change(entry.range_bytes(), summary.range_bytes());
                    *entry = summary;
                    *cache.entry(series_id).or_default() = latest;
                    *bounded = latest_bounded;
                    if let Some(latest_bounded) = latest_bounded {
                        next_bounded = next_bounded.max(latest_bounded);
                    }
                }
            },
        );

        drop(summaries);
        drop(cache);

        if repair_needed {
            self.repair_max_bounded_observed_timestamp_from_cache(&bounded_cache);
        } else if next_bounded != current_bounded {
            self.visibility
                .max_bounded_observed_timestamp
                .store(next_bounded, Ordering::Release);
        }
        self.bump_live_series_pruning_generation();
    }

    pub(in crate::engine::storage_engine) fn clear_series_visible_timestamp_cache<I>(
        &self,
        series_ids: I,
        shrink: bool,
    ) where
        I: IntoIterator<Item = SeriesId>,
    {
        let _recency_guard = self.visibility.recency_state_lock.lock();
        let current_bounded = self
            .visibility
            .max_bounded_observed_timestamp
            .load(Ordering::Acquire);
        let mut repair_needed = false;
        let mut summaries = self.visibility.series_visibility_summaries.write();
        let mut cache = self.visibility.series_visible_max_timestamps.write();
        let mut bounded_cache = self
            .visibility
            .series_visible_bounded_max_timestamps
            .write();
        let timestamps = self.series_timestamp_write_context();
        timestamps.with_visibility_state_memory_delta(
            &mut summaries,
            &mut cache,
            &mut bounded_cache,
            |summaries, cache, bounded_cache, delta| {
                for series_id in series_ids {
                    if let Some(summary) = summaries.remove(&series_id) {
                        delta.record_removal(summary.range_bytes());
                    }
                    cache.remove(&series_id);
                    if bounded_cache.remove(&series_id).flatten() == Some(current_bounded) {
                        repair_needed = true;
                    }
                }
                if shrink {
                    // A permanent removal can free a large fraction of these
                    // tables. Include the change in the same accounting delta.
                    summaries.shrink_to_fit();
                    cache.shrink_to_fit();
                    bounded_cache.shrink_to_fit();
                }
            },
        );

        drop(summaries);
        drop(cache);

        if repair_needed {
            self.repair_max_bounded_observed_timestamp_from_cache(&bounded_cache);
        }
        self.bump_live_series_pruning_generation();
    }

    pub(in crate::engine::storage_engine) fn refresh_series_visible_timestamp_cache<I>(
        &self,
        series_ids: I,
    ) -> Result<()>
    where
        I: IntoIterator<Item = SeriesId>,
    {
        let _visibility_guard = self.visibility_read_fence();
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

        let next =
            self.rebuild_visibility_at_locked(series_ids, self.current_future_skew_cutoff())?;
        if next != i64::MAX {
            self.visibility
                .next_skew_timestamp
                .fetch_min(next, Ordering::Release);
        }
        Ok(())
    }

    // The caller holds the exclusive visibility fence. Refresh only series
    // with a previously excluded timestamp or one beyond a rolled-back clock.
    pub(in crate::engine::storage_engine) fn refresh_skewed_series_locked(
        &self,
        ceiling: i64,
    ) -> Result<()> {
        let ids = self.with_series_visibility_summaries(|summaries| {
            summaries
                .iter()
                .filter_map(|(&id, summary)| {
                    let latest = summary.latest_visible_timestamp?;
                    (latest > ceiling || Some(latest) != summary.latest_bounded_visible_timestamp)
                        .then_some(id)
                })
                .collect()
        });
        let next = self.rebuild_visibility_at_locked(ids, ceiling)?;
        self.visibility
            .next_skew_timestamp
            .store(next, Ordering::Release);
        Ok(())
    }

    fn rebuild_visibility_at_locked(
        &self,
        series_ids: Vec<SeriesId>,
        bounded_cutoff: i64,
    ) -> Result<i64> {
        let tombstones = self.visibility.tombstones.read();
        let persisted_index = self.persisted.persisted_index.read();
        let mut next_skew = i64::MAX;
        let mut updates = Vec::with_capacity(series_ids.len());

        for series_id in series_ids {
            let summary = self.rebuild_series_visibility_summary_locked(
                series_id,
                &persisted_index,
                tombstones.get(&series_id).map(Vec::as_slice),
                bounded_cutoff,
                &mut next_skew,
            )?;
            updates.push((series_id, summary));
        }

        drop(persisted_index);
        drop(tombstones);

        self.replace_series_visible_timestamp_cache_entries(updates);
        Ok(next_skew)
    }

    pub(in crate::engine::storage_engine) fn live_series_postings(
        &self,
        series_ids: RoaringTreemap,
        prune_dead: bool,
    ) -> Result<RoaringTreemap> {
        if series_ids.is_empty() {
            return Ok(RoaringTreemap::new());
        }

        let missing_series_ids = self.missing_visibility_summary_series_ids(series_ids.iter());
        if !missing_series_ids.is_empty() {
            self.refresh_series_visible_timestamp_cache(missing_series_ids)?;
        }

        let generation_before = prune_dead.then(|| self.live_series_pruning_generation());
        let retention_cutoff = self.active_retention_cutoff()?.unwrap_or(i64::MIN);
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
        Ok(self
            .live_series_postings(series_ids.into_iter().collect(), prune_dead)?
            .iter()
            .collect())
    }
}

impl SeriesVisibilityRangeSummary {
    // A masked timestamp may cause an early refresh. It cannot advance the
    // reference, which is recomputed using the current deletion ranges.
    fn note_next_skew(
        &self,
        ceiling: i64,
        next: &mut i64,
        first_after: impl FnOnce() -> Result<Option<i64>>,
    ) -> Result<()> {
        if self.max_ts <= ceiling || self.min_ts >= *next {
            return Ok(());
        }
        let candidate = if self.min_ts > ceiling {
            self.min_ts
        } else {
            first_after()?.ok_or_else(|| {
                TsinkError::DataCorruption("chunk timestamps disagree with upper bound".into())
            })?
        };
        *next = (*next).min(candidate);
        Ok(())
    }
}
