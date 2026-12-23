//! In-memory write-buffer ownership lives here: active-head draining, finalized
//! chunk publication into sealed buffers, and the memory accounting that keeps
//! those transitions visible to the rest of the engine.

use super::MemoryDeltaBytes;
use super::*;

#[derive(Clone, Copy)]
enum ActiveFlushPolicy {
    All,
    BackgroundEligible,
    BackgroundBounded,
}

impl ChunkStorage {
    fn append_finalized_chunks_to_sealed_locked<I>(
        &self,
        sealed: &mut HashMap<SeriesId, SealedChunkSeriesMap>,
        finalized: I,
        account_memory: bool,
        memory_delta: &mut MemoryDeltaBytes,
    ) where
        I: IntoIterator<Item = (SeriesId, Chunk)>,
    {
        for (series_id, chunk) in finalized {
            let chunk = chunk.into_sealed_storage();
            let chunk_bytes = if account_memory {
                Self::chunk_memory_usage_bytes(&chunk)
            } else {
                0
            };
            let sequence = self
                .chunks
                .next_chunk_sequence
                .fetch_add(1, Ordering::SeqCst);
            let key = SealedChunkKey::from_chunk(&chunk, sequence);
            let replaced = sealed
                .entry(series_id)
                .or_default()
                .insert(key, Arc::new(chunk));
            if account_memory {
                memory_delta.record_replacement(chunk_bytes, replaced.as_ref(), |chunk| {
                    Self::chunk_memory_usage_bytes(chunk)
                });
            }
        }
    }

    #[cfg(test)]
    pub(super) fn append_finalized_chunks_to_sealed_shard<I>(&self, shard_idx: usize, finalized: I)
    where
        I: IntoIterator<Item = (SeriesId, Chunk)>,
    {
        let account_memory = self.memory.accounting_enabled;
        let mut sealed = self.chunks.sealed_chunks[shard_idx].write();
        let mut memory_delta = MemoryDeltaBytes::default();
        self.append_finalized_chunks_to_sealed_locked(
            &mut sealed,
            finalized,
            account_memory,
            &mut memory_delta,
        );
        drop(sealed);
        if account_memory {
            self.memory.account_chunks(memory_delta);
        }
    }

    #[cfg(test)]
    pub(super) fn append_sealed_chunk(&self, series_id: SeriesId, chunk: Chunk) {
        let shard_idx = Self::series_shard_idx(series_id);
        self.append_finalized_chunks_to_sealed_shard(
            shard_idx,
            std::iter::once((series_id, chunk)),
        );
        let _ = self.refresh_series_visible_timestamp_cache_locked(std::iter::once(series_id));
        let inserted_series_ids = self.mark_materialized_series_ids(std::iter::once(series_id));
        if !inserted_series_ids.is_empty() {
            self.runtime_metadata_delta_write_context()
                .reconcile_series_ids(inserted_series_ids.iter().copied());
        }
    }

    pub(super) fn flush_all_active(&self) -> Result<WalHighWatermark> {
        self.flush_active_with_policy(ActiveFlushPolicy::All)
    }

    pub(super) fn flush_background_eligible_active(&self) -> Result<WalHighWatermark> {
        self.flush_active_with_policy(ActiveFlushPolicy::BackgroundEligible)
    }

    pub(super) fn flush_background_bounded_active(&self) -> Result<WalHighWatermark> {
        self.flush_active_with_policy(ActiveFlushPolicy::BackgroundBounded)
    }

    fn flush_active_with_policy(&self, policy: ActiveFlushPolicy) -> Result<WalHighWatermark> {
        let _batches = self.chunks.batch_gate.write();
        let account_memory = self.memory.accounting_enabled;
        for (shard_idx, shard) in self.chunks.active_builders.iter().enumerate() {
            let mut active = shard.write();
            for (series_id, state) in active.iter_mut() {
                loop {
                    let state_bytes_before = if account_memory {
                        Self::active_state_memory_usage_bytes(state)
                    } else {
                        0
                    };
                    let result = match policy {
                        ActiveFlushPolicy::All => state.flush_partial(),
                        ActiveFlushPolicy::BackgroundEligible => {
                            state.flush_background_eligible_partial()
                        }
                        ActiveFlushPolicy::BackgroundBounded => {
                            state.flush_background_eligible_partial().and_then(|chunk| {
                                if chunk.is_some() {
                                    Ok(chunk)
                                } else {
                                    state.flush_current_partial()
                                }
                            })
                        }
                    };
                    // An empty head left by an exact chunk boundary
                    // can disappear even when there is no chunk to emit.
                    let mut delta = MemoryDeltaBytes::default();
                    if account_memory {
                        delta.record_change(
                            state_bytes_before,
                            Self::active_state_memory_usage_bytes(state),
                        );
                    }
                    let chunk = match result {
                        Ok(Some(chunk)) => chunk,
                        other => {
                            self.memory.account_chunks(delta);
                            other?;
                            break;
                        }
                    };

                    let mut sealed = self.chunks.sealed_chunks[shard_idx].write();
                    self.append_finalized_chunks_to_sealed_locked(
                        &mut sealed,
                        std::iter::once((*series_id, chunk)),
                        account_memory,
                        &mut delta,
                    );
                    self.memory.account_chunks(delta);
                }
            }
        }

        // Publication and installation of a batch both hold the shared gate.
        // Record the last fully sealed batch before writers refill the heads.
        Ok(match (&self.persisted.wal, policy) {
            (Some(wal), ActiveFlushPolicy::All | ActiveFlushPolicy::BackgroundBounded) => {
                wal.current_published_highwater()
            }
            _ => WalHighWatermark::default(),
        })
    }
}
