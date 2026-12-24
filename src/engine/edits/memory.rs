use super::*;

struct StagedMemoryEdit {
    freed: BTreeSet<SeriesId>,
    changes: HashMap<SeriesId, SealedChunkSeriesMap>,
}

impl ChunkStorage {
    fn stage_chunk(&self, next: &mut SealedChunkSeriesMap, chunk: Chunk) {
        let seq = self
            .chunks
            .next_chunk_sequence
            .fetch_add(1, Ordering::SeqCst);
        next.insert(SealedChunkKey::from_chunk(&chunk, seq), Arc::new(chunk));
    }

    // Build only the surviving points of the selected active heads. The
    // original builders stay in place until validation and admission succeed.
    fn stage_active_survivors(
        &self,
        id: SeriesId,
        ranges: &[TombstoneRange],
        next: &mut SealedChunkSeriesMap,
    ) -> Result<usize> {
        let active = self.active_shard(id).read();
        let Some(state) = active.get(&id) else {
            return Ok(0);
        };
        let mut reclaimed = Self::active_state_memory_usage_bytes(state);
        for head in state.partition_heads.values() {
            let mut points = head
                .builder
                .iter_points()
                .filter(|p| !tombstone::timestamp_is_tombstoned(p.ts, ranges))
                .cloned()
                .collect::<Vec<_>>();
            if points.is_empty() {
                continue;
            }
            points.sort_unstable_by(crate::engine::merge::compare);
            let chunk = encode_compacted_chunk(id, state.lane, points)?.into_sealed_storage();
            reclaimed = reclaimed.saturating_sub(Self::chunk_memory_usage_bytes(&chunk));
            self.stage_chunk(next, chunk);
        }
        Ok(reclaimed)
    }

    fn stage_memory_edit(&self, edit: &Edit) -> Result<StagedMemoryEdit> {
        let mut freed = self.removal_candidates(edit);
        let mut changes = HashMap::<SeriesId, SealedChunkSeriesMap>::new();
        let mut reclaimed = 0usize;
        for (&id, ranges) in &edit.remove {
            let mut next = SealedChunkSeriesMap::new();
            reclaimed =
                reclaimed.saturating_add(self.stage_active_survivors(id, ranges, &mut next)?);
            let sealed = self.sealed_shard(id).read();
            if let Some(chunks) = sealed.get(&id) {
                for (&key, chunk) in chunks {
                    let h = &chunk.header;
                    if !overlaps(ranges, h.min_ts, h.max_ts) {
                        next.insert(key, Arc::clone(chunk));
                        continue;
                    }
                    reclaimed = reclaimed.saturating_add(Self::chunk_memory_usage_bytes(chunk));
                    if tombstone::interval_fully_tombstoned(h.min_ts, h.max_ts, ranges) {
                        continue;
                    }
                    let mut points = chunk.decode_points()?;
                    points.retain(|p| !tombstone::timestamp_is_tombstoned(p.ts, ranges));
                    if !points.is_empty() {
                        let kept =
                            encode_compacted_chunk(id, h.lane, points)?.into_sealed_storage();
                        reclaimed = reclaimed.saturating_sub(Self::chunk_memory_usage_bytes(&kept));
                        next.insert(
                            SealedChunkKey::from_chunk(&kept, key.sequence),
                            Arc::new(kept),
                        );
                    }
                }
            }
            if !next.is_empty() {
                freed.remove(&id);
            }
            changes.insert(id, next);
        }

        let delta_growth = if self.memory.accounting_enabled && !edit.additions.is_empty() {
            let index = self.persisted.persisted_index.read();
            let current = &index.runtime_metadata_delta_series_ids;
            let mut after = current.clone();
            after.extend(edit.additions.keys().copied());
            Self::bitmap_memory_usage_bytes(&after)
                .saturating_sub(Self::bitmap_memory_usage_bytes(current))
        } else {
            0
        };
        self.check_edit_capacity(edit, &freed, reclaimed, delta_growth)?;
        Ok(StagedMemoryEdit { freed, changes })
    }

    pub(super) fn edit_memory(&self, mut edit: Edit) -> Result<()> {
        let retention = self
            .memory_retention()
            .filter(|_| !edit.additions.is_empty());
        if let Some(retention) = retention {
            retention.reclaim_if_due()?;
        }
        let StagedMemoryEdit { freed, mut changes } =
            match (self.stage_memory_edit(&edit), retention) {
                (Err(TsinkError::MemoryBudgetExceeded { .. }), Some(retention)) => {
                    // Admission pressure can trigger an earlier sweep. Stage again
                    // from the trimmed heads so we never reinstall expired points.
                    retention.reclaim_now()?;
                    self.stage_memory_edit(&edit)?
                }
                (result, _) => result?,
            };
        let mut max_added = None::<i64>;
        for (id, chunks) in edit.additions.drain() {
            let next = changes.entry(id).or_insert_with(|| {
                self.sealed_shard(id)
                    .read()
                    .get(&id)
                    .cloned()
                    .unwrap_or_default()
            });
            for chunk in chunks {
                max_added = Some(max_added.unwrap_or(i64::MIN).max(chunk.header.max_ts));
                self.stage_chunk(next, chunk);
            }
        }

        let _bindings = self.catalog.edit_publication.write();
        let _visibility = self.visibility_write_fence();
        self.catalog.registry.read().merge_from(&edit.definitions)?;
        for &id in edit.remove.keys() {
            self.active_shard(id).write().remove(&id);
        }
        let mut affected = Vec::with_capacity(changes.len());
        for (id, next) in changes {
            affected.push(id);
            let mut shard = self.sealed_shard(id).write();
            if next.is_empty() {
                shard.remove(&id);
            } else {
                shard.insert(id, next);
            }
        }
        self.refresh_series_visible_timestamp_cache_locked(affected)?;
        let inserted = self
            .materialized_series_write_context()
            .insert_materialized_series_ids(edit.definitions.all_series_ids());
        self.runtime_metadata_delta_write_context()
            .reconcile_series_ids(inserted);
        if let Some(timestamp) = max_added {
            self.update_max_observed_timestamp(timestamp);
        }
        self.bump_visibility_state_generation();
        self.finish_edit_locked(&edit, &freed)
    }
}
