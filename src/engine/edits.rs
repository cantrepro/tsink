//! Point-in-time corrections. A writer drain defines the order relative to
//! inserts and masks. Readers can keep using the old immutable chunks until
//! the replacement is installed under a single visibility fence.

use super::*;
use crate::engine::compactor::encode_compacted_chunk;
use crate::engine::encoder::{variable_bytes, ROLL_VARIABLE_BYTES};
use crate::engine::tombstone::{self, TombstoneMap, TombstoneRange};
use crate::query_matcher::CompiledSelection;

#[path = "edits/disk.rs"]
mod disk;
#[path = "edits/memory.rs"]
mod memory;

struct Edit {
    remove: TombstoneMap,
    // Keep new definitions private until the entire edit is valid.
    definitions: SeriesRegistry,
    additions: HashMap<SeriesId, Vec<Chunk>>,
    created: usize,
}

fn overlaps(ranges: &[TombstoneRange], min: i64, max: i64) -> bool {
    let index = ranges.partition_point(|range| range.end <= min);
    ranges.get(index).is_some_and(|range| range.start <= max)
}

impl ChunkStorage {
    /// A selection replaces a whole range. Without one, each (series,
    /// timestamp) in the input replaces just that instant.
    pub fn edit_rows(
        &self,
        selection: Option<&SeriesSelection>,
        rows: &[Row],
    ) -> Result<DeleteSeriesResult> {
        self.ensure_open()?;
        crate::validation::validate_batch(rows)?;
        if selection.is_none() && rows.is_empty() {
            return Ok(DeleteSeriesResult::default());
        }
        let filter = selection.map(SeriesSelection::compile).transpose()?;
        if let Some(filter) = &filter {
            let range = TombstoneRange::from_selection(filter);
            for (row, item) in rows.iter().enumerate() {
                if !(range.start..range.end).contains(&item.data_point().timestamp)
                    || !filter.matches_key(item.metric(), item.labels())
                {
                    return Err(TsinkError::ReplacementOutsideSelection { row });
                }
            }
        }
        let _drain = self.drain_writers_and_maintenance()?;
        self.ensure_open()?;
        self.sync_tombstones()?;
        self.sync_persisted_segments_from_disk_if_dirty()?;
        self.check_masked_rows(rows)?;
        let edit = self.plan_edit(filter.as_ref(), rows)?;
        let matched = saturating_u64_from_usize(edit.remove.len());
        if matched == 0 && edit.additions.is_empty() {
            return Ok(DeleteSeriesResult::default());
        }

        if edit.created != 0 && self.runtime.cardinality_limit != usize::MAX {
            // Reject an impossible request before flushing any pending data.
            // A partial removal might release fewer slots, so check again
            // once the surviving chunks are known.
            self.check_edit_cardinality(&edit, self.removal_candidates(&edit).len())?;
        }
        if self.persisted.has_lanes() {
            let sealed_through = self.flush_all_active()?;
            self.prune_empty_active_series();
            self.edit_disk(sealed_through, edit)?;
        } else {
            self.edit_memory(edit)?;
        }
        Ok(DeleteSeriesResult {
            matched_series: matched,
            tombstones_applied: matched,
        })
    }

    fn plan_edit(&self, selection: Option<&CompiledSelection<'_>>, rows: &[Row]) -> Result<Edit> {
        let mut remove = TombstoneMap::new();
        if let Some(filter) = selection {
            let range = TombstoneRange::from_selection(filter);
            for id in self.matching_series_ids(filter)? {
                remove.insert(id, vec![range]);
            }
        }

        let definitions = SeriesRegistry::new();
        let registry = self.catalog.registry.read();
        let mut next = registry.next_series_id_value();
        let mut created = 0;
        let mut by_id = HashMap::<SeriesId, Vec<ChunkPoint>>::new();
        for row in rows {
            let metric = row.metric();
            let labels = row.labels();
            let point = row.data_point();
            let id = if let Some(key) = definitions.resolve_existing(metric, labels) {
                key.series_id
            } else {
                let id = if let Some(key) = registry.resolve_existing(metric, labels) {
                    key.series_id
                } else {
                    let id = next;
                    next = next.checked_add(1).ok_or_else(|| {
                        TsinkError::InvalidConfiguration("series id space exhausted".into())
                    })?;
                    created += 1;
                    id
                };
                definitions.register_series_with_id(id, metric, labels)?;
                if let Some(family) = registry.series_value_family(id) {
                    definitions.record_series_value_family(id, family)?;
                }
                id
            };
            let family = SeriesValueFamily::from_value(&point.value, lane_for_value(&point.value))?;
            definitions.assign_series_value_family_if_missing(id, family)?;
            by_id.entry(id).or_default().push(ChunkPoint {
                ts: point.timestamp,
                value: point.value.clone(),
            });
        }
        drop(registry);

        if let Some(retention) = self.retention().filter(|_| !rows.is_empty()) {
            let cutoff = retention.admission_cutoff(
                by_id
                    .iter()
                    .flat_map(|(&id, points)| points.iter().map(move |p| (id, p.ts))),
            )?;
            for row in rows {
                let timestamp = row.data_point().timestamp;
                if timestamp < cutoff {
                    return Err(TsinkError::OutOfRetention { timestamp });
                }
            }
        }

        let mut additions = HashMap::with_capacity(by_id.len());
        for (id, mut points) in by_id {
            if selection.is_none() {
                // Stable sort preserves reverse input order at equal timestamps.
                points.reverse();
                points.sort_by_key(|p| p.ts);
                points.dedup_by_key(|p| p.ts);
                let ranges = remove.entry(id).or_default();
                for p in &points {
                    // validate_batch reserves MAX as an exclusive endpoint.
                    tombstone::merge_tombstone_range(
                        ranges,
                        TombstoneRange {
                            start: p.ts,
                            end: p.ts + 1,
                        },
                    );
                }
            } else {
                points.sort_unstable_by(crate::engine::merge::compare);
                points.dedup_by(|a, b| crate::engine::merge::compare(a, b).is_eq());
            }
            additions.insert(id, self.encode_replacement_chunks(id, points)?);
        }
        Ok(Edit {
            remove,
            definitions,
            additions,
            created,
        })
    }

    fn encode_replacement_chunks(
        &self,
        id: SeriesId,
        points: Vec<ChunkPoint>,
    ) -> Result<Vec<Chunk>> {
        let lane = lane_for_value(&points[0].value);
        let mut chunks = Vec::new();
        let mut pending = Vec::new();
        let mut bytes = 0usize;
        for point in points {
            bytes = bytes.saturating_add(variable_bytes(&point.value));
            pending.push(point);
            if pending.len() >= self.chunks.chunk_point_cap || bytes >= ROLL_VARIABLE_BYTES {
                chunks.push(
                    encode_compacted_chunk(id, lane, std::mem::take(&mut pending))?
                        .into_sealed_storage(),
                );
                bytes = 0;
            }
        }
        if !pending.is_empty() {
            chunks.push(encode_compacted_chunk(id, lane, pending)?.into_sealed_storage());
        }
        Ok(chunks)
    }

    // A permanent mask still needs the identity to match future attempts.
    fn removal_candidates(&self, edit: &Edit) -> BTreeSet<SeriesId> {
        let masks = self.visibility.tombstones.read();
        edit.remove
            .keys()
            .copied()
            .filter(|id| !edit.additions.contains_key(id) && !masks.contains_key(id))
            .collect()
    }

    fn check_edit_cardinality(&self, edit: &Edit, freed: usize) -> Result<()> {
        let registry = self.catalog.registry.read();
        let current = registry.series_count().saturating_sub(freed);
        let limit = self.runtime.cardinality_limit;
        if edit.created != 0 && current.saturating_add(edit.created) > limit {
            return Err(TsinkError::CardinalityLimitExceeded {
                limit,
                current,
                requested: edit.created,
            });
        }
        Ok(())
    }

    fn check_edit_capacity(
        &self,
        edit: &Edit,
        freed: &BTreeSet<SeriesId>,
        reclaimed: usize,
        index_growth: usize,
    ) -> Result<()> {
        self.check_edit_cardinality(edit, freed.len())?;
        if self.memory.accounting_enabled && !edit.additions.is_empty() {
            let registry = self.catalog.registry.read();
            let new_keys = edit
                .additions
                .keys()
                .filter_map(|&id| {
                    (registry.get_by_id(id).is_none())
                        .then(|| edit.definitions.decode_series_key(id))
                        .flatten()
                })
                .collect::<Vec<_>>();
            let mut growth = registry.estimate_new_series_memory_growth_bytes(&new_keys)?;
            drop(registry);
            growth = growth
                .saturating_add(new_keys.len().saturating_mul(
                    SeriesRegistry::value_family_entry_bytes() + 2 * size_of::<SeriesId>(),
                ))
                .saturating_add(
                    self.visibility_cache_read_context().growth_bytes(
                        edit.additions
                            .iter()
                            .map(|(&id, chunks)| (id, chunks.len(), true)),
                    ),
                )
                .saturating_add(index_growth);
            for chunk in edit.additions.values().flatten() {
                growth = growth.saturating_add(Self::chunk_memory_usage_bytes(chunk));
            }
            if let Some((budget, required)) =
                self.memory.shortfall(growth.saturating_sub(reclaimed))
            {
                return Err(TsinkError::MemoryBudgetExceeded { budget, required });
            }
        }
        Ok(())
    }

    // No writer can still hold a resolution for an old ID. The registry
    // retains its high-water mark, so a later insert always gets a fresh ID.
    fn finish_edit_locked(&self, edit: &Edit, freed: &BTreeSet<SeriesId>) -> Result<()> {
        self.bump_live_series_pruning_generation();
        self.prune_unpopulated_series_locked(edit.remove.keys().copied().collect());
        if !freed.is_empty() {
            self.catalog
                .pending_series_ids
                .write()
                .retain(|id| !freed.contains(id));
            {
                let mut watermarks = self.chunks.persisted_chunk_watermarks.write();
                watermarks.retain(|id, _| !freed.contains(id));
                watermarks.shrink_to_fit();
            }
            // Leave room for backfill even after a high-cardinality delete.
            // Removing entries alone keeps the previous hash tables allocated.
            self.visibility
                .series_visibility_summaries
                .write()
                .shrink_to_fit();
            self.visibility
                .series_visible_max_timestamps
                .write()
                .shrink_to_fit();
            self.visibility
                .series_visible_bounded_max_timestamps
                .write()
                .shrink_to_fit();
            if self.persisted.has_lanes() {
                let mut index = self.persisted.persisted_index.write();
                index.chunk_refs.shrink_to_fit();
                index.chunk_timestamp_indexes.shrink_to_fit();
                index.segment_maps.shrink_to_fit();
            }
            let mut registry = self.catalog.registry.write();
            let keep = registry
                .all_series_ids()
                .into_iter()
                .filter(|id| !freed.contains(id))
                .collect();
            registry.retain_series_ids(&keep)?;
        }
        if self.memory.accounting_enabled {
            self.refresh_memory_usage();
        }
        Ok(())
    }
}
