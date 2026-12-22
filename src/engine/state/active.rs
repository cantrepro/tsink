use super::super::*;
#[cfg(test)]
use super::snapshot::record_active_series_snapshot_point_count;
use super::snapshot::{ActivePartitionSnapshot, ActiveSeriesSnapshot};

#[derive(Clone)]
pub(in crate::engine::storage_engine) struct ActiveSeriesState {
    pub(in crate::engine::storage_engine) series_id: SeriesId,
    pub(in crate::engine::storage_engine) lane: ValueLane,
    pub(in crate::engine::storage_engine) point_cap: usize,
    // A B-tree node has room for several entries, but most series use one
    // partition. Keep unused slots pointer-sized instead of reserving builders.
    pub(in crate::engine::storage_engine) partition_heads: BTreeMap<i64, Box<ActivePartitionHead>>,
    pub(in crate::engine::storage_engine) current_partition_id: Option<i64>,
}

#[derive(Clone)]
pub(in crate::engine::storage_engine) struct ActivePartitionHead {
    pub(in crate::engine::storage_engine) builder: ChunkBuilder,
    pub(in crate::engine::storage_engine) builder_value_heap_bytes: usize,
}

pub(in crate::engine::storage_engine) fn partition_to_evict<T>(
    partition_heads: &BTreeMap<i64, T>,
    next_partition: i64,
    ts: i64,
    max_partition_heads: usize,
    replay: bool,
) -> Result<Option<i64>> {
    if partition_heads.len() < max_partition_heads.max(1)
        || partition_heads.contains_key(&next_partition)
    {
        return Ok(None);
    }
    let Some((&oldest_active_partition_id, _)) = partition_heads.first_key_value() else {
        return Ok(None);
    };

    // Once the fanout limit is full, keep a sliding window of the newest active
    // partitions. Existing heads remain writable, and mildly late partitions can
    // displace the oldest active head. Only writes older than the current active
    // window are rejected.
    // Recovery replays already admitted writes, possibly with a new
    // partition duration or a smaller head limit.
    if !replay && next_partition < oldest_active_partition_id {
        let newest_active_partition_id = partition_heads
            .keys()
            .next_back()
            .copied()
            .unwrap_or(oldest_active_partition_id);
        return Err(TsinkError::LateWritePartitionFanoutExceeded {
            timestamp: ts,
            partition_id: next_partition,
            max_active_partition_heads_per_series: max_partition_heads,
            oldest_active_partition_id,
            newest_active_partition_id,
        });
    }

    Ok(Some(oldest_active_partition_id))
}

impl ActivePartitionHead {
    // Owned allocation and the key and pointer in the series' partition map.
    pub(in crate::engine::storage_engine) const ENTRY_BYTES: usize =
        std::mem::size_of::<Self>() + std::mem::size_of::<(i64, Box<Self>)>();

    fn new(series_id: SeriesId, lane: ValueLane, point_cap: usize) -> Self {
        Self {
            builder: ChunkBuilder::new(series_id, lane, point_cap),
            builder_value_heap_bytes: 0,
        }
    }

    fn snapshot_in_range(&self, start: i64, end: i64) -> ActivePartitionSnapshot {
        ActivePartitionSnapshot::from_points(self.builder.snapshot_in_range(start, end))
    }

    fn replace_builder(&mut self, series_id: SeriesId, lane: ValueLane, point_cap: usize) -> Self {
        let builder = std::mem::replace(
            &mut self.builder,
            ChunkBuilder::new(series_id, lane, point_cap),
        );
        let builder_value_heap_bytes = std::mem::take(&mut self.builder_value_heap_bytes);
        Self {
            builder,
            builder_value_heap_bytes,
        }
    }
}

impl ActiveSeriesState {
    pub(in crate::engine::storage_engine) fn new(
        series_id: SeriesId,
        lane: ValueLane,
        point_cap: usize,
    ) -> Self {
        Self {
            series_id,
            lane,
            point_cap,
            partition_heads: BTreeMap::new(),
            current_partition_id: None,
        }
    }

    pub(in crate::engine::storage_engine) fn append_point(
        &mut self,
        ts: i64,
        value: Value,
        partition_window: i64,
        max_heads: usize,
        replay: bool,
    ) -> Result<Option<Chunk>> {
        let id = super::super::partition_id_for_timestamp(ts, partition_window);
        let evicted = match partition_to_evict(&self.partition_heads, id, ts, max_heads, replay)? {
            Some(oldest) => self.finalize_partition_head(oldest)?,
            None => None,
        };
        self.current_partition_id = Some(id);
        let head = self.partition_heads.entry(id).or_insert_with(|| {
            Box::new(ActivePartitionHead::new(
                self.series_id,
                self.lane,
                self.point_cap,
            ))
        });
        head.builder_value_heap_bytes = head
            .builder_value_heap_bytes
            .saturating_add(super::super::value_heap_bytes(&value));
        head.builder.append(ts, value);
        Ok(evicted)
    }

    pub(in crate::engine::storage_engine) fn rotate_full_if_needed(
        &mut self,
    ) -> Result<Option<Chunk>> {
        let Some(partition_id) = self.current_partition_id else {
            return Ok(None);
        };
        if !self
            .partition_heads
            .get(&partition_id)
            .is_some_and(|head| head.builder.is_full())
        {
            return Ok(None);
        }
        self.finalize_full_partition_chunk(partition_id)
    }

    pub(in crate::engine::storage_engine) fn expire_before(&mut self, cutoff: i64) -> bool {
        let mut changed = false;
        self.partition_heads.retain(|_, head| {
            if head.builder.expire_before(cutoff) {
                changed = true;
                head.builder_value_heap_bytes = head
                    .builder
                    .iter_points()
                    .map(|point| value_heap_bytes(&point.value))
                    .sum();
            }
            !head.builder.is_empty()
        });
        if self
            .current_partition_id
            .is_some_and(|id| !self.partition_heads.contains_key(&id))
        {
            self.current_partition_id = self.partition_heads.keys().next_back().copied();
        }
        changed
    }

    pub(in crate::engine::storage_engine) fn flush_partial(&mut self) -> Result<Option<Chunk>> {
        while let Some(partition_id) = self.partition_heads.keys().next().copied() {
            if let Some(chunk) = self.finalize_partition_head(partition_id)? {
                return Ok(Some(chunk));
            }
        }
        Ok(None)
    }

    pub(in crate::engine::storage_engine) fn flush_background_eligible_partial(
        &mut self,
    ) -> Result<Option<Chunk>> {
        // Background-eligible flushes keep the current head open so callers like admission
        // pressure relief can persist older work without fragmenting the live head.
        while let Some(partition_id) = self
            .partition_heads
            .keys()
            .copied()
            .find(|partition_id| Some(*partition_id) != self.current_partition_id)
        {
            if let Some(chunk) = self.finalize_partition_head(partition_id)? {
                return Ok(Some(chunk));
            }
        }
        Ok(None)
    }

    pub(in crate::engine::storage_engine) fn has_points(&self) -> bool {
        self.partition_heads
            .values()
            .any(|head| !head.builder.is_empty())
    }

    pub(in crate::engine::storage_engine) fn flush_current_partial(
        &mut self,
    ) -> Result<Option<Chunk>> {
        let Some(partition_id) = self.current_partition_id else {
            return Ok(None);
        };
        let Some(head) = self.partition_heads.get(&partition_id) else {
            return Ok(None);
        };
        if head.builder.is_empty() {
            return Ok(None);
        }
        self.finalize_partition_head(partition_id)
    }

    pub(in crate::engine::storage_engine) fn is_empty(&self) -> bool {
        self.partition_heads.is_empty()
    }

    #[cfg(test)]
    pub(in crate::engine::storage_engine) fn point_count(&self) -> usize {
        self.partition_heads
            .values()
            .map(|head| head.builder.len())
            .sum()
    }

    pub(in crate::engine::storage_engine) fn partition_head_count(&self) -> usize {
        self.partition_heads.len()
    }

    pub(in crate::engine::storage_engine) fn contains_partition_head(
        &self,
        partition_id: i64,
    ) -> bool {
        self.partition_heads.contains_key(&partition_id)
    }

    pub(in crate::engine::storage_engine) fn snapshot_in_range(
        &self,
        start: i64,
        end: i64,
        partition_window: i64,
    ) -> ActiveSeriesSnapshot {
        if end <= start {
            return ActiveSeriesSnapshot::default();
        }

        let partition_window = partition_window.max(1);
        let start_partition = super::super::partition_id_for_timestamp(start, partition_window);
        let end_partition =
            super::super::partition_id_for_timestamp(end.saturating_sub(1), partition_window);

        let snapshot = ActiveSeriesSnapshot::from_partition_heads(
            self.partition_heads
                .range(start_partition..=end_partition)
                .filter_map(|(_, head)| {
                    let snapshot = head.snapshot_in_range(start, end);
                    (!snapshot.is_empty()).then_some(snapshot)
                })
                .collect(),
        );

        #[cfg(test)]
        record_active_series_snapshot_point_count(snapshot.point_count());

        snapshot
    }

    pub(in crate::engine::storage_engine) fn points_in_partition_order(
        &self,
    ) -> impl Iterator<Item = &ChunkPoint> + '_ {
        self.partition_heads
            .values()
            .flat_map(|head| head.builder.iter_points())
    }

    fn finalize_partition_head(&mut self, partition_id: i64) -> Result<Option<Chunk>> {
        let Some(head) = self.partition_heads.get(&partition_id) else {
            return Ok(None);
        };
        // A failed encoder must leave the original head available to retry.
        let chunk = self.finalize_head_chunk(head.as_ref().clone())?;
        self.partition_heads.remove(&partition_id);
        if self.current_partition_id == Some(partition_id) {
            self.current_partition_id = self.partition_heads.keys().next_back().copied();
        }

        Ok(chunk)
    }

    fn finalize_full_partition_chunk(&mut self, partition_id: i64) -> Result<Option<Chunk>> {
        let Some(head) = self.partition_heads.get_mut(&partition_id) else {
            return Ok(None);
        };
        let sealed_head = head.replace_builder(self.series_id, self.lane, self.point_cap);
        self.finalize_head_chunk(sealed_head)
    }

    fn finalize_head_chunk(&self, head: ActivePartitionHead) -> Result<Option<Chunk>> {
        if head.builder.is_empty() {
            return Ok(None);
        }

        let points_are_sorted = head.builder.is_sorted_by_ts();
        let mut chunk = head
            .builder
            .finalize(
                chunk::TimestampCodecId::DeltaVarint,
                chunk::ValueCodecId::ConstantRle,
            )
            .ok_or_else(|| {
                TsinkError::InvalidConfiguration("failed to finalize chunk".to_string())
            })?;

        if !points_are_sorted {
            // Preserve a monotonic timestamp stream per chunk for better timestamp codec density.
            chunk.points.sort_by_key(|point| point.ts);
        }

        let encoded = Encoder::encode_chunk_points(&chunk.points, self.lane)?;
        chunk.header.ts_codec = encoded.ts_codec;
        chunk.header.value_codec = encoded.value_codec;
        chunk.header.value_family = Some(Encoder::infer_series_value_family(
            &chunk.points,
            self.lane,
        )?);
        chunk.encoded_payload = encoded.payload;

        Ok(Some(chunk))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::Value;

    #[test]
    fn active_series_snapshot_in_range_skips_irrelevant_partitions() {
        let mut state = ActiveSeriesState::new(1, ValueLane::Numeric, 8);
        for ts in [1, 2, 12, 17, 22] {
            state
                .append_point(ts, Value::I64(ts), 10, 8, false)
                .unwrap();
        }

        let points = state
            .snapshot_in_range(10, 20, 10)
            .into_points_in_partition_order()
            .into_iter()
            .map(|point| point.ts)
            .collect::<Vec<_>>();
        assert_eq!(points, vec![12, 17]);
    }
}
