use super::*;

fn update_atomic_max_timestamp(target: &AtomicI64, ts: i64) {
    let mut current = target.load(Ordering::Acquire);
    while ts > current {
        match target.compare_exchange_weak(current, ts, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => break,
            Err(actual) => current = actual,
        }
    }
}

fn normalized_series_ids<I>(series_ids: I) -> Vec<SeriesId>
where
    I: IntoIterator<Item = SeriesId>,
{
    let mut series_ids = series_ids.into_iter().collect::<Vec<_>>();
    series_ids.sort_unstable();
    series_ids.dedup();
    series_ids
}

#[derive(Clone, Copy)]
pub(in crate::engine::storage_engine) struct ClockContext<'a> {
    pub(in crate::engine::storage_engine) timestamp_precision: TimestampPrecision,
    pub(in crate::engine::storage_engine) future_skew_window: i64,
    #[cfg(test)]
    pub(in crate::engine::storage_engine) current_time_override: &'a AtomicI64,
    #[cfg(not(test))]
    pub(in crate::engine::storage_engine) marker: std::marker::PhantomData<&'a ()>,
}

impl<'a> ClockContext<'a> {
    pub(in crate::engine::storage_engine) fn current_timestamp_units(self) -> i64 {
        #[cfg(test)]
        {
            let override_timestamp = self.current_time_override.load(Ordering::Acquire);
            if override_timestamp != i64::MIN {
                return override_timestamp;
            }
        }

        current_unix_timestamp_units(self.timestamp_precision)
    }

    pub(in crate::engine::storage_engine) fn current_future_skew_cutoff(self) -> i64 {
        self.current_timestamp_units()
            .saturating_add(self.future_skew_window)
    }
}

#[derive(Clone, Copy)]
pub(in crate::engine::storage_engine) struct MaterializedSeriesReadContext<'a> {
    pub(in crate::engine::storage_engine) materialized_series: &'a RwLock<BTreeSet<SeriesId>>,
}

impl<'a> MaterializedSeriesReadContext<'a> {
    pub(in crate::engine::storage_engine) fn with_materialized_series<R>(
        self,
        f: impl FnOnce(&BTreeSet<SeriesId>) -> R,
    ) -> R {
        let materialized_series = self.materialized_series.read();
        f(&materialized_series)
    }
}

#[derive(Clone, Copy)]
pub(in crate::engine::storage_engine) struct VisibilityCacheReadContext<'a> {
    pub(in crate::engine::storage_engine) series_visibility_summaries:
        &'a RwLock<HashMap<SeriesId, SeriesVisibilitySummary>>,
    pub(in crate::engine::storage_engine) series_visible_max_timestamps:
        &'a RwLock<HashMap<SeriesId, Option<i64>>>,
    pub(in crate::engine::storage_engine) series_visible_bounded_max_timestamps:
        &'a RwLock<HashMap<SeriesId, Option<i64>>>,
}

impl<'a> VisibilityCacheReadContext<'a> {
    // Plan hash table resizes as well as the per-series range vectors.
    // A rebuild (edits) also records a bounded maximum for future-only series.
    pub(in crate::engine::storage_engine) fn growth_bytes(
        self,
        additions: impl Iterator<Item = (SeriesId, usize, bool)>,
    ) -> usize {
        self.with_visibility_cache_state(|summaries, latest, bounded| {
            let mut new_summaries = 0;
            let mut new_latest = 0;
            let mut new_bounded = 0;
            let mut bytes = 0usize;
            for (id, count, needs_bounded) in additions {
                let summary = summaries.get(&id);
                new_summaries += usize::from(summary.is_none());
                new_latest += usize::from(!latest.contains_key(&id));
                new_bounded += usize::from(needs_bounded && !bounded.contains_key(&id));
                bytes = bytes
                    .saturating_add(SeriesVisibilitySummary::range_growth_bytes(summary, count));
            }
            bytes
                .saturating_add(ChunkStorage::hash_map_growth_bytes(
                    summaries,
                    new_summaries,
                ))
                .saturating_add(ChunkStorage::hash_map_growth_bytes(latest, new_latest))
                .saturating_add(ChunkStorage::hash_map_growth_bytes(bounded, new_bounded))
        })
    }

    pub(in crate::engine::storage_engine) fn with_visibility_cache_state<R>(
        self,
        f: impl FnOnce(
            &HashMap<SeriesId, SeriesVisibilitySummary>,
            &HashMap<SeriesId, Option<i64>>,
            &HashMap<SeriesId, Option<i64>>,
        ) -> R,
    ) -> R {
        let summaries = self.series_visibility_summaries.read();
        let visible_cache = self.series_visible_max_timestamps.read();
        let bounded_visible_cache = self.series_visible_bounded_max_timestamps.read();
        f(&summaries, &visible_cache, &bounded_visible_cache)
    }
}

#[derive(Clone, Copy)]
pub(in crate::engine::storage_engine) struct SeriesTimestampWriteContext<'a> {
    pub(in crate::engine::storage_engine) clock: ClockContext<'a>,
    #[cfg(test)]
    pub(in crate::engine::storage_engine) retention_metrics:
        &'a super::super::test_metrics::RetentionCounters,
    pub(in crate::engine::storage_engine) tombstones:
        &'a RwLock<HashMap<SeriesId, Vec<crate::engine::tombstone::TombstoneRange>>>,
    pub(in crate::engine::storage_engine) series_visibility_summaries:
        &'a RwLock<HashMap<SeriesId, SeriesVisibilitySummary>>,
    pub(in crate::engine::storage_engine) series_visible_max_timestamps:
        &'a RwLock<HashMap<SeriesId, Option<i64>>>,
    pub(in crate::engine::storage_engine) series_visible_bounded_max_timestamps:
        &'a RwLock<HashMap<SeriesId, Option<i64>>>,
    pub(in crate::engine::storage_engine) recency_state_lock: &'a Mutex<()>,
    pub(in crate::engine::storage_engine) max_observed_timestamp: &'a AtomicI64,
    pub(in crate::engine::storage_engine) max_bounded_observed_timestamp: &'a AtomicI64,
    pub(in crate::engine::storage_engine) next_skew_timestamp: &'a AtomicI64,
    pub(in crate::engine::storage_engine) live_series_pruning_generation: &'a AtomicU64,
    pub(in crate::engine::storage_engine) accounting_enabled: bool,
    pub(in crate::engine::storage_engine) metadata_used_bytes: &'a AtomicU64,
}

impl<'a> SeriesTimestampWriteContext<'a> {
    // The tables can resize, but only the entries being changed can resize
    // their range vectors. Track both in one adjustment under the cache locks.
    pub(in crate::engine::storage_engine) fn with_visibility_state_memory_delta<R>(
        self,
        summaries: &mut HashMap<SeriesId, SeriesVisibilitySummary>,
        cache: &mut HashMap<SeriesId, Option<i64>>,
        bounded_cache: &mut HashMap<SeriesId, Option<i64>>,
        mutate: impl FnOnce(
            &mut HashMap<SeriesId, SeriesVisibilitySummary>,
            &mut HashMap<SeriesId, Option<i64>>,
            &mut HashMap<SeriesId, Option<i64>>,
            &mut MemoryDeltaBytes,
        ) -> R,
    ) -> R {
        let mut delta = MemoryDeltaBytes::default();
        if !self.accounting_enabled {
            return mutate(summaries, cache, bounded_cache, &mut delta);
        }

        let before = ChunkStorage::visibility_table_bytes(summaries, cache, bounded_cache);
        let result = mutate(summaries, cache, bounded_cache, &mut delta);
        let after = ChunkStorage::visibility_table_bytes(summaries, cache, bounded_cache);
        delta.record_change(before, after);
        delta.apply(self.metadata_used_bytes);
        result
    }

    fn merge_ranges_into_visibility_summary(
        summary: &mut SeriesVisibilitySummary,
        new_ranges: Vec<SeriesVisibilityRangeSummary>,
    ) {
        if new_ranges.is_empty() {
            return;
        }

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

    fn merge_series_visible_timestamp_cache_updates(
        self,
        visible_timestamps: HashMap<SeriesId, i64>,
        bounded_timestamps: HashMap<SeriesId, i64>,
        summary_ranges: HashMap<SeriesId, Vec<SeriesVisibilityRangeSummary>>,
    ) {
        let _recency_guard = self.recency_state_lock.lock();
        let mut summaries = self.series_visibility_summaries.write();
        let mut cache = self.series_visible_max_timestamps.write();
        let mut bounded_cache = self.series_visible_bounded_max_timestamps.write();
        let bounded_max = self.with_visibility_state_memory_delta(
            &mut summaries,
            &mut cache,
            &mut bounded_cache,
            |summaries, cache, bounded_cache, delta| {
                for (series_id, timestamp) in visible_timestamps {
                    let summary = summaries.entry(series_id).or_default();
                    summary.latest_visible_timestamp = Some(
                        summary
                            .latest_visible_timestamp
                            .map_or(timestamp, |current| current.max(timestamp)),
                    );
                    let entry = cache.entry(series_id).or_insert(Some(timestamp));
                    match entry {
                        Some(current) => *current = (*current).max(timestamp),
                        None => *entry = Some(timestamp),
                    }
                }

                let mut bounded_max = i64::MIN;
                for (series_id, timestamp) in bounded_timestamps {
                    bounded_max = bounded_max.max(timestamp);
                    let summary = summaries.entry(series_id).or_default();
                    summary.latest_bounded_visible_timestamp = Some(
                        summary
                            .latest_bounded_visible_timestamp
                            .map_or(timestamp, |current| current.max(timestamp)),
                    );
                    let entry = bounded_cache.entry(series_id).or_insert(Some(timestamp));
                    match entry {
                        Some(current) => *current = (*current).max(timestamp),
                        None => *entry = Some(timestamp),
                    }
                }
                for (series_id, ranges) in summary_ranges {
                    let summary = summaries.entry(series_id).or_default();
                    let before = summary.range_bytes();
                    Self::merge_ranges_into_visibility_summary(summary, ranges);
                    delta.record_change(before, summary.range_bytes());
                }
                bounded_max
            },
        );

        if bounded_max != i64::MIN {
            update_atomic_max_timestamp(self.max_bounded_observed_timestamp, bounded_max);
        }
        self.live_series_pruning_generation
            .fetch_add(1, Ordering::AcqRel);
    }

    pub(in crate::engine::storage_engine) fn record_ingested_timestamp(self, ts: i64) {
        update_atomic_max_timestamp(self.max_observed_timestamp, ts);
        #[cfg(test)]
        if ts > self.clock.current_future_skew_cutoff() {
            self.retention_metrics
                .future_skew_points_total
                .fetch_add(1, Ordering::Relaxed);
            update_atomic_max_timestamp(&self.retention_metrics.future_skew_max_timestamp, ts);
        }
    }

    pub(in crate::engine::storage_engine) fn note_series_timestamps<I>(self, series_timestamps: I)
    where
        I: IntoIterator<Item = (SeriesId, i64)>,
    {
        let tombstones = self.tombstones.read();
        let mut visible_timestamps = HashMap::<SeriesId, i64>::new();
        let mut bounded_timestamps = HashMap::<SeriesId, i64>::new();
        let mut summary_ranges = HashMap::<SeriesId, Vec<SeriesVisibilityRangeSummary>>::new();
        let bounded_cutoff = self.clock.current_future_skew_cutoff();
        let mut next_skew = i64::MAX;

        for (series_id, timestamp) in series_timestamps {
            if !ChunkStorage::timestamp_survives_tombstones(
                timestamp,
                tombstones.get(&series_id).map(Vec::as_slice),
            ) {
                continue;
            }

            let entry = visible_timestamps.entry(series_id).or_insert(timestamp);
            *entry = (*entry).max(timestamp);
            // Dense batches only need one interval per contiguous run.
            // Preserve gaps exactly, including for descending backfills.
            let ranges = summary_ranges.entry(series_id).or_default();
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
            if timestamp <= bounded_cutoff {
                let entry = bounded_timestamps.entry(series_id).or_insert(timestamp);
                *entry = (*entry).max(timestamp);
            } else {
                next_skew = next_skew.min(timestamp);
            }
        }

        drop(tombstones);
        if next_skew != i64::MAX {
            self.next_skew_timestamp
                .fetch_min(next_skew, Ordering::Release);
        }
        self.merge_series_visible_timestamp_cache_updates(
            visible_timestamps,
            bounded_timestamps,
            summary_ranges,
        );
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
