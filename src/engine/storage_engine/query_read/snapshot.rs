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
    pub(super) charge: ReadCharge,
    pub(super) series_id: SeriesId,
    pub(super) family: Option<SeriesValueFamily>,
    pub(super) persisted: PersistedSeriesSourceSnapshot,
    pub(super) sealed_chunks: Vec<Arc<Chunk>>,
    pub(super) active_points: ActiveSeriesSnapshot,
    pub(super) range: ReadRange,
    #[cfg(test)]
    pub(super) decode_hook: Option<Arc<IngestCommitHook>>,
}

impl SeriesReadSnapshot {
    pub(super) fn is_empty(&self) -> bool {
        self.persisted.chunks.is_empty()
            && self.sealed_chunks.is_empty()
            && self.active_points.is_empty()
    }
}

impl ChunkStorage {
    fn snapshot_read_range(
        &self,
        series_id: SeriesId,
        start: i64,
        end: i64,
        charge: &mut ReadCharge,
    ) -> Result<ReadRange> {
        let mut range = ReadRange::new(start, end);
        if start >= end {
            return Ok(range);
        }
        let masks = self.visibility.tombstones.read();
        let Some(ranges) = masks.get(&series_id) else {
            return Ok(range);
        };
        // Masks are sorted and merged. Trim covered edges before charging
        // for the interior intervals that must live as long as the cursor.
        let mut left = ranges.partition_point(|mask| mask.end <= start);
        let mut right = ranges.partition_point(|mask| mask.start < end);
        if left < right && ranges[left].start <= start {
            range.start = ranges[left].end.min(end);
            left += 1;
        }
        if left < right && ranges[right - 1].end >= end {
            right -= 1;
            range.end = ranges[right].start;
        }
        let interior = &ranges[left..right];
        charge.add(std::mem::size_of_val(interior))?;
        range.tombstones = interior.to_vec();
        Ok(range)
    }

    fn snapshot_persisted_series_sources(
        &self,
        series_id: SeriesId,
        range: &ReadRange,
        charge: &mut ReadCharge,
    ) -> Result<PersistedSeriesSourceSnapshot> {
        let mut snapshot = PersistedSeriesSourceSnapshot::default();
        let mut segment_slots = BTreeSet::<usize>::new();
        let persisted_index = self.persisted.persisted_index.read();

        if let Some(chunks) = persisted_index.chunk_refs.get(&series_id) {
            let end_idx = chunks.partition_point(|chunk| chunk.min_ts < range.end);
            for chunk_ref in &chunks[..end_idx] {
                if !range.overlaps(chunk_ref.min_ts, chunk_ref.max_ts) {
                    continue;
                }
                // Account for owned descriptors. Mapped file pages only
                // enter the read budget when decoded into heap buffers.
                charge.add(size_of::<PersistedChunkRef>())?;
                if segment_slots.insert(chunk_ref.segment_slot) {
                    charge.add(size_of::<(usize, Arc<PlatformMmap>)>())?;
                }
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
        range: &ReadRange,
        charge: &mut ReadCharge,
    ) -> Result<InMemorySeriesSourceSnapshot> {
        #[cfg(test)]
        self.observability
            .query
            .merge_path_shard_snapshots_total
            .fetch_add(1, Ordering::Relaxed);
        let active = self.active_shard(series_id).read();
        let sealed = self.sealed_shard(series_id).read();

        let mut snapshot = InMemorySeriesSourceSnapshot::default();
        if let Some(chunks) = sealed.get(&series_id) {
            let end_bound = SealedChunkKey::upper_bound_for_min_ts(range.end);
            for chunk in chunks
                .range(..end_bound)
                .filter(|(key, _)| range.overlaps(key.min_ts, key.max_ts))
                .map(|(_, chunk)| chunk)
            {
                if charge.enabled() {
                    charge.add(Self::chunk_memory_usage_bytes(chunk))?;
                }
                snapshot.sealed_chunks.push(Arc::clone(chunk));
            }
        }
        if let Some(state) = active.get(&series_id) {
            if charge.enabled() {
                // Include shared frozen blocks as well as copied tails. Both
                // can outlive the active series after a flush or deletion.
                let bytes = state
                    .points_in_partition_order()
                    .filter(|point| range.contains(point.ts))
                    .fold(0usize, |bytes, point| {
                        bytes
                            .saturating_add(size_of::<ChunkPoint>())
                            .saturating_add(point.value.heap_bytes())
                    });
                charge.add(bytes)?;
            }
            snapshot.active_points = state.snapshot_in_range(range, self.runtime.partition_window);
        }

        Ok(snapshot)
    }

    #[cfg(test)]
    pub(super) fn snapshot_series_read_sources(
        &self,
        series_id: SeriesId,
        start: i64,
        end: i64,
    ) -> Result<SeriesReadSnapshot> {
        let (_visibility, cutoff) = self.visibility_with_retention()?;
        self.snapshot_series_locked(series_id, start, end, cutoff)
    }

    // A multi-series read holds one visibility fence and uses one cutoff
    // through identity resolution and capture of all of its sources.
    pub(super) fn snapshot_series_locked(
        &self,
        series_id: SeriesId,
        start: i64,
        end: i64,
        cutoff: Option<i64>,
    ) -> Result<SeriesReadSnapshot> {
        let mut charge = self.memory.queries.charge();
        let start = cutoff.map_or(start, |ts| ts.max(start));
        let range = self.snapshot_read_range(series_id, start, end, &mut charge)?;
        let (persisted, in_memory) = if range.start >= range.end {
            (Default::default(), Default::default())
        } else {
            (
                self.snapshot_persisted_series_sources(series_id, &range, &mut charge)?,
                self.snapshot_in_memory_series_sources(series_id, &range, &mut charge)?,
            )
        };
        let InMemorySeriesSourceSnapshot {
            sealed_chunks,
            active_points,
        } = in_memory;

        Ok(SeriesReadSnapshot {
            charge,
            series_id,
            // Capture the family before a deletion can release this identity.
            family: if persisted.chunks.is_empty() {
                None
            } else {
                self.catalog.registry.read().series_value_family(series_id)
            },
            persisted,
            sealed_chunks,
            active_points,
            range,
            #[cfg(test)]
            decode_hook: self
                .persist_test_hooks
                .query_persisted_chunk_decode_hook
                .read()
                .clone(),
        })
    }
}
