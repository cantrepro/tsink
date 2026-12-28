//! Visibility publication, tombstones, and visibility caches.
//!
//! This parent stays as the visibility owner entry point while detailed cache
//! and tombstone logic lives under `src/engine/storage_engine/visibility/`.

use parking_lot::{RwLockReadGuard, RwLockWriteGuard};
use roaring::RoaringTreemap;

use super::{
    persisted_chunk_payload, Arc, AtomicI64, AtomicU64, BTreeSet, Chunk, ChunkPoint, ChunkStorage,
    Encoder, HashMap, MemoryDeltaBytes, Mutex, Ordering, PathBuf, PersistedChunkRef,
    PersistedIndexState, Result, RwLock, SeriesId, SeriesVisibilityRangeSummary,
    SeriesVisibilitySummary, TsinkError, VisibilityState,
};
use crate::engine::tombstone::{self, TombstoneMap, TombstoneRange};

mod cache;
mod fence;
mod retention;
mod tombstones;

pub(super) use retention::Retention;

impl ChunkStorage {
    pub(super) fn latest_visible_timestamp_for_series_locked(
        &self,
        series_id: SeriesId,
        persisted_index: &PersistedIndexState,
        tombstone_ranges: Option<&[tombstone::TombstoneRange]>,
    ) -> Result<Option<i64>> {
        self.latest_visible_timestamp_for_series_locked_with_ceiling(
            series_id,
            persisted_index,
            tombstone_ranges,
            i64::MAX,
        )
    }

    pub(super) fn latest_visible_bounded_timestamp_for_series_locked(
        &self,
        series_id: SeriesId,
        persisted_index: &PersistedIndexState,
        tombstone_ranges: Option<&[tombstone::TombstoneRange]>,
        ceiling_inclusive: i64,
    ) -> Result<Option<i64>> {
        self.latest_visible_timestamp_for_series_locked_with_ceiling(
            series_id,
            persisted_index,
            tombstone_ranges,
            ceiling_inclusive,
        )
    }

    fn latest_visible_timestamp_for_series_locked_with_ceiling(
        &self,
        series_id: SeriesId,
        persisted_index: &PersistedIndexState,
        tombstone_ranges: Option<&[tombstone::TombstoneRange]>,
        ceiling_inclusive: i64,
    ) -> Result<Option<i64>> {
        let mut latest = i64::MIN;

        {
            let active = self.active_shard(series_id).read();
            let sealed = self.sealed_shard(series_id).read();
            if let Some(state) = active.get(&series_id) {
                if let Some(active_latest) = Self::latest_visible_timestamp_in_points(
                    state.points_in_partition_order(),
                    tombstone_ranges,
                    latest,
                    ceiling_inclusive,
                ) {
                    latest = latest.max(active_latest);
                }
            }
            if let Some(chunks) = sealed.get(&series_id) {
                for chunk in chunks.values() {
                    if let Some(chunk_latest) = Self::latest_visible_timestamp_in_chunk(
                        chunk,
                        tombstone_ranges,
                        latest,
                        ceiling_inclusive,
                    )? {
                        latest = latest.max(chunk_latest);
                    }
                }
            }
        }

        if let Some(chunks) = persisted_index.chunk_refs.get(&series_id) {
            for chunk_ref in chunks {
                if let Some(chunk_latest) = self.latest_visible_timestamp_in_persisted_chunk(
                    persisted_index,
                    chunk_ref,
                    tombstone_ranges,
                    latest,
                    ceiling_inclusive,
                )? {
                    latest = latest.max(chunk_latest);
                }
            }
        }

        Ok((latest != i64::MIN).then_some(latest))
    }

    fn latest_visible_timestamp_in_points<'a, I>(
        points: I,
        tombstone_ranges: Option<&[tombstone::TombstoneRange]>,
        floor_exclusive: i64,
        ceiling_inclusive: i64,
    ) -> Option<i64>
    where
        I: IntoIterator<Item = &'a ChunkPoint>,
    {
        points
            .into_iter()
            .filter_map(|point| {
                (point.ts > floor_exclusive
                    && point.ts <= ceiling_inclusive
                    && Self::timestamp_survives_tombstones(point.ts, tombstone_ranges))
                .then_some(point.ts)
            })
            .max()
    }

    fn latest_visible_timestamp_in_decoded_chunk_points(
        chunk: &Chunk,
        tombstone_ranges: Option<&[tombstone::TombstoneRange]>,
        floor_exclusive: i64,
        ceiling_inclusive: i64,
    ) -> Result<Option<i64>> {
        let decoded = chunk.decode_points()?;
        Ok(Self::latest_visible_timestamp_in_points(
            decoded.iter(),
            tombstone_ranges,
            floor_exclusive,
            ceiling_inclusive,
        ))
    }

    pub(super) fn latest_visible_timestamp_in_chunk(
        chunk: &Chunk,
        tombstone_ranges: Option<&[tombstone::TombstoneRange]>,
        floor_exclusive: i64,
        ceiling_inclusive: i64,
    ) -> Result<Option<i64>> {
        if chunk.header.max_ts <= floor_exclusive || chunk.header.min_ts > ceiling_inclusive {
            return Ok(None);
        }

        let Some(tombstone_ranges) = tombstone_ranges else {
            if chunk.header.max_ts <= ceiling_inclusive {
                return Ok(Some(chunk.header.max_ts));
            }
            return Self::latest_visible_timestamp_in_decoded_chunk_points(
                chunk,
                None,
                floor_exclusive,
                ceiling_inclusive,
            );
        };
        if tombstone::interval_fully_tombstoned(
            chunk.header.min_ts,
            chunk.header.max_ts,
            tombstone_ranges,
        ) {
            return Ok(None);
        }
        if chunk.header.max_ts <= ceiling_inclusive
            && !tombstone::timestamp_is_tombstoned(chunk.header.max_ts, tombstone_ranges)
        {
            return Ok(Some(chunk.header.max_ts));
        }

        Self::latest_visible_timestamp_in_decoded_chunk_points(
            chunk,
            Some(tombstone_ranges),
            floor_exclusive,
            ceiling_inclusive,
        )
    }

    pub(super) fn persisted_chunk_timestamp_search_index<'a>(
        &self,
        persisted_index: &'a PersistedIndexState,
        chunk_ref: &PersistedChunkRef,
    ) -> Result<&'a crate::engine::encoder::TimestampSearchIndex> {
        let timestamp_search_index = persisted_index
            .chunk_timestamp_indexes
            .get(&chunk_ref.sequence)
            .ok_or_else(|| {
                TsinkError::DataCorruption(format!(
                    "missing timestamp search index for persisted chunk sequence {}",
                    chunk_ref.sequence
                ))
            })?;
        if let Some(timestamp_search_index) = timestamp_search_index.get() {
            return Ok(timestamp_search_index);
        }

        let payload = persisted_chunk_payload(&persisted_index.segment_maps, chunk_ref)?;
        let built = Encoder::build_timestamp_search_index_from_payload(
            chunk_ref.ts_codec,
            chunk_ref.point_count as usize,
            payload.as_ref(),
        )?;
        Ok(timestamp_search_index.get_or_init(|| {
            if self.memory.accounting_enabled {
                MemoryDeltaBytes::from_totals(built.memory_usage_bytes(), 0)
                    .apply(&self.memory.persisted_index_used_bytes);
            }
            built
        }))
    }

    fn latest_visible_timestamp_in_persisted_chunk_payload(
        &self,
        chunk_ref: &PersistedChunkRef,
        payload: &[u8],
        timestamp_search_index: &crate::engine::encoder::TimestampSearchIndex,
        tombstone_ranges: Option<&[tombstone::TombstoneRange]>,
        floor_exclusive: i64,
        ceiling_inclusive: i64,
    ) -> Result<Option<i64>> {
        let ts_payload = Encoder::timestamp_payload_from_chunk_payload(payload)?;
        let Some(mut block_idx) = timestamp_search_index
            .candidate_block_for_ceiling(chunk_ref.point_count as usize, ceiling_inclusive)
        else {
            return Ok(None);
        };

        loop {
            let timestamps = timestamp_search_index.decode_block(
                chunk_ref.point_count as usize,
                ts_payload,
                block_idx,
            )?;
            let block_floor_reached = timestamps
                .first()
                .copied()
                .is_some_and(|timestamp| timestamp <= floor_exclusive);

            for timestamp in timestamps.into_iter().rev() {
                if timestamp > ceiling_inclusive {
                    continue;
                }
                if timestamp <= floor_exclusive {
                    return Ok(None);
                }
                if Self::timestamp_survives_tombstones(timestamp, tombstone_ranges) {
                    return Ok(Some(timestamp));
                }
            }

            if block_floor_reached || block_idx == 0 {
                return Ok(None);
            }
            block_idx = block_idx.saturating_sub(1);
        }
    }

    pub(super) fn latest_visible_timestamp_in_persisted_chunk(
        &self,
        persisted_index: &PersistedIndexState,
        chunk_ref: &PersistedChunkRef,
        tombstone_ranges: Option<&[tombstone::TombstoneRange]>,
        floor_exclusive: i64,
        ceiling_inclusive: i64,
    ) -> Result<Option<i64>> {
        if chunk_ref.max_ts <= floor_exclusive || chunk_ref.min_ts > ceiling_inclusive {
            return Ok(None);
        }
        if chunk_ref.min_ts == chunk_ref.max_ts {
            // Single-timestamp chunks have no deferred search index.
            let deleted = tombstone_ranges
                .is_some_and(|ranges| tombstone::timestamp_is_tombstoned(chunk_ref.max_ts, ranges));
            return Ok((!deleted).then_some(chunk_ref.max_ts));
        }

        let Some(tombstone_ranges) = tombstone_ranges else {
            if chunk_ref.max_ts <= ceiling_inclusive {
                return Ok(Some(chunk_ref.max_ts));
            }
            let timestamp_search_index =
                self.persisted_chunk_timestamp_search_index(persisted_index, chunk_ref)?;
            let payload = persisted_chunk_payload(&persisted_index.segment_maps, chunk_ref)?;
            return self.latest_visible_timestamp_in_persisted_chunk_payload(
                chunk_ref,
                payload.as_ref(),
                timestamp_search_index,
                None,
                floor_exclusive,
                ceiling_inclusive,
            );
        };
        if tombstone::interval_fully_tombstoned(
            chunk_ref.min_ts,
            chunk_ref.max_ts,
            tombstone_ranges,
        ) {
            return Ok(None);
        }
        if chunk_ref.max_ts <= ceiling_inclusive
            && !tombstone::timestamp_is_tombstoned(chunk_ref.max_ts, tombstone_ranges)
        {
            return Ok(Some(chunk_ref.max_ts));
        }

        let payload = persisted_chunk_payload(&persisted_index.segment_maps, chunk_ref)?;
        let timestamp_search_index =
            self.persisted_chunk_timestamp_search_index(persisted_index, chunk_ref)?;
        self.latest_visible_timestamp_in_persisted_chunk_payload(
            chunk_ref,
            payload.as_ref(),
            timestamp_search_index,
            Some(tombstone_ranges),
            floor_exclusive,
            ceiling_inclusive,
        )
    }
}
