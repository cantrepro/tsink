use std::collections::{BTreeMap, BTreeSet};

use super::super::super::{
    ActiveSeriesState, Chunk, ChunkStorage, MemoryAccountingState, MemoryDeltaBytes, Result,
    SeriesId, SeriesRegistry, SeriesResolution, SeriesValueFamily, TsinkError, ValueLane,
    WriteApplyPublicationContext, WriteApplyShardMutationContext, WriteCommitContext,
    WriteSeriesValidationContext, IN_MEMORY_SHARD_COUNT,
};
use super::super::lane_name;
use super::phases::{PendingPoint, PreparedShard, PreparedWalWrite, StagedWalWrite};

fn collect_pending_series_lanes(points: &[PendingPoint]) -> Result<BTreeMap<SeriesId, ValueLane>> {
    let mut series_lanes = BTreeMap::new();

    for point in points {
        if let Some(existing_lane) = series_lanes.get(&point.series_id) {
            if *existing_lane != point.lane {
                return Err(TsinkError::ValueTypeMismatch {
                    expected: lane_name(*existing_lane).to_string(),
                    actual: lane_name(point.lane).to_string(),
                });
            }
        } else {
            series_lanes.insert(point.series_id, point.lane);
        }
    }

    Ok(series_lanes)
}

impl PendingPoint {
    pub(super) fn group_indexes_by_series(
        points: &[PendingPoint],
    ) -> Result<BTreeMap<SeriesId, (ValueLane, Vec<usize>)>> {
        let mut grouped: BTreeMap<SeriesId, (ValueLane, Vec<usize>)> = BTreeMap::new();

        for (idx, point) in points.iter().enumerate() {
            let entry = grouped
                .entry(point.series_id)
                .or_insert_with(|| (point.lane, Vec::new()));

            if entry.0 != point.lane {
                return Err(TsinkError::ValueTypeMismatch {
                    expected: lane_name(entry.0).to_string(),
                    actual: lane_name(point.lane).to_string(),
                });
            }

            entry.1.push(idx);
        }

        Ok(grouped)
    }
}

impl<'a> WriteSeriesValidationContext<'a> {
    pub(super) fn validate_lane(self, series_id: SeriesId, lane: ValueLane) -> Result<()> {
        if let Some(active_lane) = self.active_lane(series_id) {
            if active_lane != lane {
                return Err(TsinkError::ValueTypeMismatch {
                    expected: lane_name(active_lane).to_string(),
                    actual: lane_name(lane).to_string(),
                });
            }
        }

        if let Some(sealed_lane) = self.sealed_lane(series_id) {
            if sealed_lane != lane {
                return Err(TsinkError::ValueTypeMismatch {
                    expected: lane_name(sealed_lane).to_string(),
                    actual: lane_name(lane).to_string(),
                });
            }
        }

        if let Some(persisted_lane) = self.persisted_lane(series_id) {
            if persisted_lane != lane {
                return Err(TsinkError::ValueTypeMismatch {
                    expected: lane_name(persisted_lane).to_string(),
                    actual: lane_name(lane).to_string(),
                });
            }
        }

        Ok(())
    }

    pub(super) fn validate_families(
        self,
        points: &[PendingPoint],
        grouped: &BTreeMap<SeriesId, (ValueLane, Vec<usize>)>,
    ) -> Result<BTreeMap<SeriesId, SeriesValueFamily>> {
        let mut pending_series_families = BTreeMap::new();
        self.with_registry(|registry| -> Result<()> {
            for (series_id, (lane, indexes)) in grouped {
                let Some((&first_idx, remaining)) = indexes.split_first() else {
                    continue;
                };

                let first_point = &points[first_idx];
                let first_family = SeriesValueFamily::from_value(&first_point.value, *lane)?;

                if registry.get_by_id(*series_id).is_none() {
                    return Err(TsinkError::DataCorruption(format!(
                        "series id {} missing from registry during family validation",
                        series_id
                    )));
                }
                let registered_family = registry.series_value_family(*series_id);

                for idx in remaining {
                    let point = &points[*idx];
                    let family = SeriesValueFamily::from_value(&point.value, *lane)?;
                    if family != first_family {
                        return Err(TsinkError::ValueTypeMismatch {
                            expected: first_family.name().to_string(),
                            actual: point.value.kind().to_string(),
                        });
                    }
                }

                if let Some(existing_family) = registered_family {
                    if existing_family != first_family {
                        return Err(TsinkError::ValueTypeMismatch {
                            expected: existing_family.name().to_string(),
                            actual: first_point.value.kind().to_string(),
                        });
                    }
                    continue;
                }

                self.with_active_series(*series_id, |state| -> Result<()> {
                    if let Some(state) = state {
                        for existing_point in state.points_in_partition_order() {
                            let existing_family =
                                SeriesValueFamily::from_value(&existing_point.value, *lane)?;
                            if existing_family != first_family {
                                return Err(TsinkError::ValueTypeMismatch {
                                    expected: existing_family.name().to_string(),
                                    actual: first_point.value.kind().to_string(),
                                });
                            }
                        }
                    }
                    Ok(())
                })?;

                pending_series_families.insert(*series_id, first_family);
            }
            Ok(())
        })?;

        Ok(pending_series_families)
    }

    fn active_lane(self, series_id: SeriesId) -> Option<ValueLane> {
        self.chunks
            .active_shard(series_id)
            .read()
            .get(&series_id)
            .map(|state| state.lane)
    }

    fn sealed_lane(self, series_id: SeriesId) -> Option<ValueLane> {
        self.chunks
            .sealed_shard(series_id)
            .read()
            .get(&series_id)
            .and_then(|chunks| chunks.last_key_value().map(|(_, chunk)| chunk))
            .map(|chunk| chunk.header.lane)
    }

    fn persisted_lane(self, series_id: SeriesId) -> Option<ValueLane> {
        self.persisted_index
            .read()
            .chunk_refs
            .get(&series_id)
            .and_then(|chunks| chunks.last())
            .map(|chunk_ref| chunk_ref.lane)
    }

    fn with_active_series<R>(
        self,
        series_id: SeriesId,
        f: impl FnOnce(Option<&ActiveSeriesState>) -> R,
    ) -> R {
        let active = self.chunks.active_shard(series_id).read();
        f(active.get(&series_id))
    }

    pub(super) fn with_registry<R>(self, f: impl FnOnce(&SeriesRegistry) -> R) -> R {
        let registry = self.registry.read();
        f(&registry)
    }

    pub(super) fn rollback_created_series(self, created_series: &[SeriesResolution]) {
        if created_series.is_empty() {
            return;
        }

        self.registry
            .write()
            .rollback_created_series(created_series);
    }

    pub(super) fn reserve_series_value_families(
        self,
        pending_series_families: &BTreeMap<SeriesId, SeriesValueFamily>,
    ) -> Result<Vec<SeriesId>> {
        if pending_series_families.is_empty() {
            return Ok(Vec::new());
        }

        self.with_registry(|registry| -> Result<Vec<SeriesId>> {
            let mut assigned = Vec::new();
            for (series_id, family) in pending_series_families {
                match registry.assign_series_value_family_if_missing(*series_id, *family) {
                    Ok(true) => assigned.push(*series_id),
                    Ok(false) => {}
                    Err(err) => {
                        for assigned_series_id in &assigned {
                            registry.clear_series_value_family(*assigned_series_id);
                        }
                        return Err(err);
                    }
                }
            }
            Ok(assigned)
        })
    }

    pub(super) fn rollback_series_value_family_reservations(self, series_ids: &[SeriesId]) {
        if series_ids.is_empty() {
            return;
        }

        self.with_registry(|registry| {
            for series_id in series_ids {
                registry.clear_series_value_family(*series_id);
            }
        });
    }
}

impl MemoryAccountingState {
    fn active_state_bytes(&self, state: &ActiveSeriesState) -> usize {
        if self.accounting_enabled {
            ChunkStorage::active_state_memory_usage_bytes(state)
        } else {
            0
        }
    }
}

impl<'a> WriteApplyPublicationContext<'a> {
    fn publish_materialized_series_ids(self, materialized_series_ids: BTreeSet<SeriesId>) {
        let inserted_series_ids = self
            .materialized_series
            .insert_materialized_series_ids(materialized_series_ids);
        if inserted_series_ids.is_empty() {
            return;
        }

        self.runtime_metadata_delta
            .reconcile_series_ids(inserted_series_ids.iter().copied());
    }

    fn publish_finalized_chunks(self, shard_idx: usize, finalized: Vec<(SeriesId, Chunk)>) {
        if finalized.is_empty() {
            return;
        }

        self.sealed_chunks
            .append_finalized_chunks_to_sealed_shard(shard_idx, finalized);
    }

    pub(super) fn mark_series_pending<I>(self, series_ids: I)
    where
        I: IntoIterator<Item = SeriesId>,
    {
        self.registry_bookkeeping.mark_series_pending(series_ids);
    }
}

impl<'a> WriteApplyShardMutationContext<'a> {
    pub(super) fn reserve_series_lanes(
        self,
        memory: &'a MemoryAccountingState,
        points: &[PendingPoint],
    ) -> Result<Vec<SeriesId>> {
        let series_lanes = collect_pending_series_lanes(points)?;
        let mut lanes_by_shard = BTreeMap::<usize, Vec<(SeriesId, ValueLane)>>::new();
        for (series_id, lane) in series_lanes {
            lanes_by_shard
                .entry(ChunkStorage::series_shard_idx(series_id))
                .or_default()
                .push((series_id, lane));
        }

        let mut shard_guards = Vec::with_capacity(lanes_by_shard.len());
        for (shard_idx, entries) in lanes_by_shard {
            shard_guards.push((entries, self.chunks.active_builders[shard_idx].write()));
        }

        for (entries, active) in &shard_guards {
            for (series_id, lane) in entries {
                if let Some(state) = active.get(series_id) {
                    if state.lane != *lane {
                        return Err(TsinkError::ValueTypeMismatch {
                            expected: lane_name(state.lane).to_string(),
                            actual: lane_name(*lane).to_string(),
                        });
                    }
                }
            }
        }

        let mut reserved = Vec::new();
        for (entries, active) in &mut shard_guards {
            let mut shard_delta = MemoryDeltaBytes::default();
            for (series_id, lane) in entries {
                if active.contains_key(series_id) {
                    continue;
                }
                let state = ActiveSeriesState::new(*series_id, *lane, self.chunk_point_cap);
                shard_delta.record_addition(memory.active_state_bytes(&state));
                active.insert(*series_id, state);
                reserved.push(*series_id);
            }
            memory.account_chunks(shard_delta);
        }

        Ok(reserved)
    }

    pub(super) fn rollback_empty_series_lane_reservations(
        self,
        memory: &'a MemoryAccountingState,
        series_ids: &[SeriesId],
    ) {
        if series_ids.is_empty() {
            return;
        }

        let mut ids_by_shard = BTreeMap::<usize, Vec<SeriesId>>::new();
        for &series_id in series_ids {
            ids_by_shard
                .entry(ChunkStorage::series_shard_idx(series_id))
                .or_default()
                .push(series_id);
        }

        for (shard_idx, shard_series_ids) in ids_by_shard {
            let mut active = self.chunks.active_builders[shard_idx].write();
            let mut shard_delta = MemoryDeltaBytes::default();
            for series_id in shard_series_ids {
                let should_remove = active
                    .get(&series_id)
                    .is_some_and(ActiveSeriesState::is_empty);
                if should_remove {
                    if let Some(removed) = active.remove(&series_id) {
                        shard_delta.record_removal(memory.active_state_bytes(&removed));
                    }
                }
            }
            memory.account_chunks(shard_delta);
        }
    }

    // Finish all fallible rotations and encodes on private copies. Frozen
    // blocks are Arc-backed. No reader, flush or failed marker write can
    // expose a prefix of this batch. The caller holds the batch gate.
    pub(super) fn prepare_changes(
        self,
        points: Vec<PendingPoint>,
        replay: bool,
    ) -> Result<Vec<PreparedShard>> {
        let mut by_shard: [Vec<PendingPoint>; IN_MEMORY_SHARD_COUNT] =
            std::array::from_fn(|_| Vec::new());
        for point in points {
            by_shard[ChunkStorage::series_shard_idx(point.series_id)].push(point);
        }
        let mut changes = Vec::new();
        for (index, points) in by_shard.into_iter().enumerate() {
            if points.is_empty() {
                continue;
            }
            let active = self.chunks.active_builders[index].read();
            let mut states = BTreeMap::new();
            let mut finalized = Vec::new();
            let mut timestamps = Vec::with_capacity(points.len());
            for point in points {
                let id = point.series_id;
                let state = states.entry(id).or_insert_with(|| {
                    active.get(&id).cloned().unwrap_or_else(|| {
                        ActiveSeriesState::new(id, point.lane, self.chunk_point_cap)
                    })
                });
                if state.lane != point.lane {
                    return Err(TsinkError::ValueTypeMismatch {
                        expected: lane_name(state.lane).to_string(),
                        actual: lane_name(point.lane).to_string(),
                    });
                }
                if let Some(chunk) = state.append_point(
                    point.ts,
                    point.value,
                    self.partition_window,
                    self.max_active_partition_heads_per_series,
                    replay || !self.reject_late_writes,
                )? {
                    finalized.push((id, chunk.into_sealed_storage()));
                }
                timestamps.push((id, point.ts));
                if let Some(chunk) = state.rotate_full_if_needed()? {
                    finalized.push((id, chunk.into_sealed_storage()));
                }
            }
            changes.push(PreparedShard {
                index,
                states,
                finalized,
                timestamps,
            });
        }
        Ok(changes)
    }

    // Sealing many small partitions can cost more than the per-point
    // estimate. Check the actual builders and encoded chunks while they
    // are still private and the WAL entry can still be rolled back.
    pub(super) fn buffer_growth(self, changes: &[PreparedShard]) -> usize {
        let mut before = 0usize;
        let mut after = 0usize;
        for shard in changes {
            let active = self.chunks.active_builders[shard.index].read();
            for (id, state) in &shard.states {
                if let Some(old) = active.get(id) {
                    before =
                        before.saturating_add(ChunkStorage::active_state_memory_usage_bytes(old));
                }
                after = after.saturating_add(ChunkStorage::active_state_memory_usage_bytes(state));
            }
            for (_, chunk) in &shard.finalized {
                after = after.saturating_add(ChunkStorage::chunk_memory_usage_bytes(chunk));
            }
        }
        after.saturating_sub(before)
    }

    pub(super) fn install_changes(
        self,
        memory: &'a MemoryAccountingState,
        publication: WriteApplyPublicationContext<'a>,
        changes: Vec<PreparedShard>,
    ) {
        let _visibility = self.chunks.visibility.write();
        let mut ids = BTreeSet::new();
        for PreparedShard {
            index,
            states,
            finalized,
            timestamps,
        } in changes
        {
            let mut delta = MemoryDeltaBytes::default();
            {
                let mut active = self.chunks.active_builders[index].write();
                for (id, state) in states {
                    let after = memory.active_state_bytes(&state);
                    let before = active
                        .insert(id, state)
                        .as_ref()
                        .map_or(0, |state| memory.active_state_bytes(state));
                    delta.record_change(before, after);
                    ids.insert(id);
                }
                publication.publish_finalized_chunks(index, finalized);
            }
            memory.account_chunks(delta);
            for (_, ts) in &timestamps {
                self.timestamps.record_ingested_timestamp(*ts);
            }
            self.timestamps.note_series_timestamps(timestamps);
        }
        publication.publish_materialized_series_ids(ids);
    }
}

impl<'a> WriteCommitContext<'a> {
    fn synchronize_series_lanes_before_wal_stage(&self, points: &[PendingPoint]) -> Result<()> {
        let series_lanes = collect_pending_series_lanes(points)?;
        if series_lanes.is_empty() {
            return Ok(());
        }

        let mut lanes_by_shard = BTreeMap::<usize, Vec<(SeriesId, ValueLane)>>::new();
        for (series_id, lane) in series_lanes {
            lanes_by_shard
                .entry(ChunkStorage::series_shard_idx(series_id))
                .or_default()
                .push((series_id, lane));
        }

        let mut shard_guards = Vec::with_capacity(lanes_by_shard.len());
        for (shard_idx, entries) in lanes_by_shard {
            shard_guards.push((entries, self.active_builders[shard_idx].write()));
        }

        for (entries, active) in &shard_guards {
            for (series_id, lane) in entries {
                if let Some(state) = active.get(series_id) {
                    if state.lane != *lane {
                        return Err(TsinkError::ValueTypeMismatch {
                            expected: lane_name(state.lane).to_string(),
                            actual: lane_name(*lane).to_string(),
                        });
                    }
                }
            }
        }

        Ok(())
    }

    pub(super) fn stage_wal_write(
        &self,
        points: &[PendingPoint],
        prepared_wal: Option<&PreparedWalWrite>,
    ) -> Result<Option<StagedWalWrite<'a>>> {
        let Some(prepared_wal) = prepared_wal else {
            return Ok(None);
        };
        let Some(wal) = self.wal else {
            return Ok(None);
        };

        self.synchronize_series_lanes_before_wal_stage(points)?;

        let mut wal_write =
            wal.begin_write(prepared_wal.encoded_bytes, self.wal_size_limit_bytes)?;
        for payload in &prepared_wal.encoded_series_definition_payloads {
            wal_write.append_series_definition_payload(payload)?;
        }
        #[cfg(test)]
        if !prepared_wal.encoded_series_definition_payloads.is_empty() {
            wal_write.flush_pending()?;
            if let Some(hook) = self
                .test_hooks
                .post_series_definitions_append_hook
                .read()
                .clone()
            {
                hook();
            }
        }

        if let Some(payload) = prepared_wal.encoded_samples_payload.as_deref() {
            wal_write.append_samples_payload(payload)?;
        }
        let committed_highwater = wal_write.persist_pending()?;
        Ok(Some(StagedWalWrite {
            wal_write,
            committed_highwater,
        }))
    }
}
