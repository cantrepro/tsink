//! An in-memory database has no maintenance threads. Writers periodically
//! reclaim old data, and a flush or admission shortfall can run a pass sooner.
use super::super::*;

#[derive(Clone, Copy)]
pub(in super::super) struct MemoryRetention<'a>(&'a ChunkStorage);

impl ChunkStorage {
    pub(in super::super) fn memory_retention(&self) -> Option<MemoryRetention<'_>> {
        (self.runtime.retention_enforced && !self.persisted.has_lanes())
            .then_some(MemoryRetention(self))
    }
}

impl MemoryRetention<'_> {
    pub(in super::super) fn reclaim_if_due(self) -> Result<()> {
        // Bound ordinary sweep frequency while keeping cleanup proportional
        // to the configured window, including sub-second retention.
        self.reclaim((self.0.runtime.retention_window / 8).max(1))
    }

    pub(in super::super) fn reclaim_now(self) -> Result<()> {
        self.reclaim(1)
    }

    fn reclaim(self, interval: i64) -> Result<()> {
        let storage = self.0;
        let last = &storage.chunks.last_memory_sweep;
        let due = |now: i64| {
            let previous = last.load(Ordering::Acquire);
            previous == i64::MIN || now < previous || now.saturating_sub(previous) >= interval
        };
        if !due(storage.current_timestamp_units()) {
            return Ok(());
        }

        // Use the same lock order as batch publication. A prepared write must
        // never reinstall a private copy of a head after we have trimmed it.
        let _batches = storage.chunks.batch_gate.write();
        let now = storage.current_timestamp_units();
        if !due(now) {
            return Ok(());
        }
        let cutoff = storage.retention_cutoff_at(now);
        // Stage only boundary chunks. Fully expired chunks can be dropped
        // directly, even if an idle database has accumulated a large backlog.
        let mut replacements = BTreeMap::new();
        let bound = SealedChunkKey::upper_bound_for_min_ts(cutoff);
        for shard in &storage.chunks.sealed_chunks {
            for (&id, chunks) in shard.read().iter() {
                for (key, chunk) in chunks.range(..bound) {
                    if key.max_ts >= cutoff {
                        let kept = Self::trim_chunk(chunk, cutoff)?;
                        let new_key = SealedChunkKey::from_chunk(&kept, key.sequence);
                        replacements
                            .entry(id)
                            .or_insert_with(Vec::new)
                            .push((new_key, Arc::new(kept)));
                    }
                }
            }
        }

        // All fallible decoding and encoding has finished. Existing iterators
        // keep their original chunk Arcs and frozen active blocks.
        let _visibility = storage.visibility_write_fence();
        if storage.current_timestamp_units() < now {
            return Ok(());
        }
        let mut affected = BTreeSet::new();
        let mut delta = MemoryDeltaBytes::default();
        let account = storage.memory.accounting_enabled;
        for shard in &storage.chunks.active_builders {
            shard.write().retain(|&id, state| {
                if state.is_empty() {
                    // A writer may have reserved a lane before taking the batch gate.
                    return true;
                }
                let before = if account {
                    ChunkStorage::active_state_memory_usage_bytes(state)
                } else {
                    0
                };
                if state.expire_before(cutoff) {
                    affected.insert(id);
                }
                let keep = !state.is_empty();
                if account {
                    let after = if keep {
                        ChunkStorage::active_state_memory_usage_bytes(state)
                    } else {
                        0
                    };
                    delta.record_change(before, after);
                }
                keep
            });
        }
        for shard in &storage.chunks.sealed_chunks {
            shard.write().retain(|&id, chunks| {
                if chunks
                    .first_key_value()
                    .is_none_or(|(key, _)| *key >= bound)
                {
                    return true;
                }
                let mut live = chunks.split_off(&bound);
                let trimmed = replacements.remove(&id).unwrap_or_default();
                if account {
                    for chunk in chunks.values() {
                        delta.record_removal(ChunkStorage::chunk_memory_usage_bytes(chunk));
                    }
                    for (_, chunk) in &trimmed {
                        delta.record_addition(ChunkStorage::chunk_memory_usage_bytes(chunk));
                    }
                }
                live.extend(trimmed);
                *chunks = live;
                affected.insert(id);
                !chunks.is_empty()
            });
        }
        storage.memory.account_chunks(delta);
        if !affected.is_empty() {
            storage.bump_visibility_state_generation();
            storage.refresh_series_visible_timestamp_cache_locked(affected.iter().copied())?;
            // A pressure sweep can run after a writer resolved an ID.
            // Defer the binding change to a separate, drained phase.
            storage.queue_retention_candidates(affected.iter().copied());
            storage.prune_unpopulated_series_locked(affected.into_iter().collect());
        }
        last.store(now, Ordering::Release);
        Ok(())
    }

    fn trim_chunk(chunk: &Chunk, cutoff: i64) -> Result<Chunk> {
        let points = chunk.decode_points()?;
        let start = points.partition_point(|p| p.ts < cutoff);
        let kept = &points[start..];
        let first = kept.first().ok_or_else(|| {
            TsinkError::DataCorruption("sealed chunk upper bound disagrees with its points".into())
        })?;
        let encoded = Encoder::encode_chunk_points(kept, chunk.header.lane)?;
        let mut header = chunk.header.clone();
        header.min_ts = first.ts;
        header.point_count = kept.len() as u16;
        header.ts_codec = encoded.ts_codec;
        header.value_codec = encoded.value_codec;
        Ok(Chunk {
            header,
            points: Vec::new(),
            encoded_payload: encoded.payload,
        })
    }
}
