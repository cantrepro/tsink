use super::*;

#[derive(Default)]
pub(super) struct PersistedSeriesSourceSnapshot {
    pub(super) chunks: Vec<PersistedChunkRef>,
    pub(super) segment_maps: HashMap<usize, Arc<PlatformMmap>>,
}

#[derive(Default)]
pub(super) struct InMemorySeriesSourceSnapshot {
    sealed_chunks: Vec<Arc<Chunk>>,
    active_points: ActiveSeriesSnapshot,
}

impl InMemorySeriesSourceSnapshot {
    #[cfg(test)]
    pub(super) fn active_point_count(&self) -> usize {
        self.active_points.point_count()
    }
}

pub(super) struct SeriesReadSnapshot {
    pub(super) series_id: SeriesId,
    pub(super) family: Option<SeriesValueFamily>,
    pub(super) persisted: PersistedSeriesSourceSnapshot,
    pub(super) sealed_chunks: Vec<Arc<Chunk>>,
    pub(super) active_points: ActiveSeriesSnapshot,
    pub(super) tombstones: Vec<tombstone::TombstoneRange>,
    pub(super) cutoff: Option<i64>,
    #[cfg(test)]
    pub(super) decode_hook: Option<Arc<IngestCommitHook>>,
}

impl ChunkStorage {
    fn snapshot_persisted_series_sources(
        &self,
        series_id: SeriesId,
        start: i64,
        end: i64,
    ) -> Result<PersistedSeriesSourceSnapshot> {
        let mut snapshot = PersistedSeriesSourceSnapshot::default();
        let mut segment_slots = BTreeSet::<usize>::new();
        let persisted_index = self.persisted.persisted_index.read();

        if let Some(chunks) = persisted_index.chunk_refs.get(&series_id) {
            let end_idx = chunks.partition_point(|chunk| chunk.min_ts < end);
            for chunk_ref in &chunks[..end_idx] {
                if chunk_ref.max_ts < start {
                    continue;
                }
                segment_slots.insert(chunk_ref.segment_slot);
                snapshot.chunks.push(*chunk_ref);
            }
        }

        snapshot.segment_maps.reserve(segment_slots.len());
        for slot in &segment_slots {
            let Some(segment_map) = persisted_index.segment_maps.get(slot) else {
                return Err(TsinkError::DataCorruption(format!(
                    "missing mapped segment slot {}",
                    slot
                )));
            };
            snapshot.segment_maps.insert(*slot, Arc::clone(segment_map));
        }

        Ok(snapshot)
    }

    pub(super) fn snapshot_in_memory_series_sources(
        &self,
        series_id: SeriesId,
        start: i64,
        end: i64,
    ) -> InMemorySeriesSourceSnapshot {
        #[cfg(test)]
        self.observability
            .query
            .merge_path_shard_snapshots_total
            .fetch_add(1, Ordering::Relaxed);
        let active = self.active_shard(series_id).read();
        let sealed = self.sealed_shard(series_id).read();

        let mut snapshot = InMemorySeriesSourceSnapshot::default();
        if let Some(chunks) = sealed.get(&series_id) {
            let end_bound = SealedChunkKey::upper_bound_for_min_ts(end);
            snapshot.sealed_chunks.extend(
                chunks
                    .range(..end_bound)
                    .filter(|(_, chunk)| chunk.header.max_ts >= start)
                    .map(|(_, chunk)| Arc::clone(chunk)),
            );
        }
        if let Some(state) = active.get(&series_id) {
            snapshot.active_points =
                state.snapshot_in_range(start, end, self.runtime.partition_window);
        }

        snapshot
    }

    pub(super) fn snapshot_series_read_sources(
        &self,
        series_id: SeriesId,
        start: i64,
        end: i64,
    ) -> Result<SeriesReadSnapshot> {
        let visibility_guard = self.visibility_read_fence();
        let persisted = self.snapshot_persisted_series_sources(series_id, start, end)?;
        let in_memory = self.snapshot_in_memory_series_sources(series_id, start, end);
        let tombstones = self
            .visibility
            .tombstones
            .read()
            .get(&series_id)
            .cloned()
            .unwrap_or_default();
        let cutoff = self.active_retention_cutoff();
        drop(visibility_guard);
        let InMemorySeriesSourceSnapshot {
            sealed_chunks,
            active_points,
        } = in_memory;

        Ok(SeriesReadSnapshot {
            series_id,
            // Family is immutable for a series. Fetch it outside the
            // visibility lock, and only for reads with disk inputs.
            family: if persisted.chunks.is_empty() {
                None
            } else {
                self.catalog.registry.read().series_value_family(series_id)
            },
            persisted,
            sealed_chunks,
            active_points,
            tombstones,
            cutoff,
            #[cfg(test)]
            decode_hook: self
                .persist_test_hooks
                .query_persisted_chunk_decode_hook
                .read()
                .clone(),
        })
    }
}
