use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::time::Instant;

use super::super::super::{
    partition_id_for_timestamp, state, value_heap_bytes, ActiveSeriesState, ChunkPoint,
    ChunkStorage, FlushRequest, FramedWal, MemoryAccountingState, Result, SeriesDefinitionFrame,
    SeriesId, SeriesRegistry, SeriesResolution, SeriesValueFamily, SeriesVisibilitySummary,
    TsinkError, ValueLane, WriteAdmissionControlContext, WritePrepareContext,
    WritePrepareVisibilityContext, WritePrepareWalContext, STORAGE_OPEN,
};
use super::apply::WriteApplier;
use super::phases::{
    PendingPoint, PrepareResolvedWriteError, PreparedWalWrite, PreparedWrite, ResolvedWrite,
};
use super::resolve::WriteResolver;

impl<'a> WritePrepareVisibilityContext<'a> {
    fn validate_points_against_retention(self, points: &[PendingPoint]) -> Result<()> {
        if !self.retention_enforced || points.is_empty() {
            return Ok(());
        }

        let wall_clock = self.clock.current_timestamp_units();
        let skew_cutoff = wall_clock.saturating_add(self.future_skew_window);
        let mut effective_reference = wall_clock;
        let current_bounded = self.max_bounded_observed_timestamp.load(Ordering::Acquire);
        if current_bounded != i64::MIN {
            effective_reference = effective_reference.max(current_bounded);
        }
        // Use the same visible timestamps as publication and replay. A write
        // hidden by a prior deletion cannot advance the cutoff for its peers.
        let tombstones = self.tombstones.read();
        for point in points {
            if point.ts > effective_reference
                && point.ts <= skew_cutoff
                && ChunkStorage::timestamp_survives_tombstones(
                    point.ts,
                    tombstones.get(&point.series_id).map(Vec::as_slice),
                )
            {
                effective_reference = point.ts;
            }
        }
        drop(tombstones);

        let cutoff = effective_reference.saturating_sub(self.retention_window);
        for point in points {
            if point.ts < cutoff {
                return Err(TsinkError::OutOfRetention {
                    timestamp: point.ts,
                });
            }
        }
        Ok(())
    }

    fn estimate_metadata_growth_bytes(
        self,
        points: &[PendingPoint],
        grouped: &BTreeMap<SeriesId, (ValueLane, Vec<usize>)>,
        created_series: &[SeriesResolution],
    ) -> usize {
        let registry_pending = self.pending_series_ids.read();
        let bounded_cutoff = self.clock.current_future_skew_cutoff();

        let mut metadata_bytes =
            self.materialized_series
                .with_materialized_series(|materialized_series| {
                    self.visibility_cache.with_visibility_cache_state(
                        |visibility_summaries, visible_cache, bounded_visible_cache| {
                            let mut metadata_bytes = 0usize;
                            for (series_id, (_, indexes)) in grouped {
                                if !materialized_series.contains(series_id) {
                                    metadata_bytes = metadata_bytes
                                        .saturating_add(std::mem::size_of::<SeriesId>());
                                }
                                if !visible_cache.contains_key(series_id) {
                                    metadata_bytes = metadata_bytes.saturating_add(
                                        std::mem::size_of::<(SeriesId, Option<i64>)>(),
                                    );
                                }
                                if !visibility_summaries.contains_key(series_id) {
                                    metadata_bytes = metadata_bytes.saturating_add(
                                        std::mem::size_of::<(SeriesId, SeriesVisibilitySummary)>(),
                                    );
                                }
                                let needs_bounded_entry =
                                    indexes.iter().any(|idx| points[*idx].ts <= bounded_cutoff);
                                if needs_bounded_entry
                                    && !bounded_visible_cache.contains_key(series_id)
                                {
                                    metadata_bytes = metadata_bytes.saturating_add(
                                        std::mem::size_of::<(SeriesId, Option<i64>)>(),
                                    );
                                }
                            }
                            metadata_bytes
                        },
                    )
                });
        for series in created_series {
            if !registry_pending.contains(&series.series_id) {
                metadata_bytes = metadata_bytes.saturating_add(std::mem::size_of::<SeriesId>());
            }
        }

        metadata_bytes
    }
}

impl<'a> WritePrepareWalContext<'a> {
    fn size_shortfall(self, estimated_growth_bytes: u64) -> Option<(u64, u64)> {
        let limit = self.wal_size_limit_bytes;
        if limit == u64::MAX || estimated_growth_bytes == 0 {
            return None;
        }

        let current = self.wal?.total_size_bytes();
        let required = current.saturating_add(estimated_growth_bytes);
        (required > limit).then_some((limit, required))
    }

    fn prepare_wal_write(
        self,
        registry: &parking_lot::RwLock<SeriesRegistry>,
        points: &[PendingPoint],
        grouped: &BTreeMap<SeriesId, (ValueLane, Vec<usize>)>,
    ) -> Result<Option<PreparedWalWrite>> {
        let Some(_wal) = self.wal else {
            return Ok(None);
        };

        let mut encoded_series_definition_payloads = Vec::with_capacity(grouped.len());
        let mut encoded_bytes = 0u64;
        // A later retention pass may retire the final segment for any of
        // these series before the log is replayed. Make each logical batch
        // independent of older segments, registry checkpoints and log files.
        let registry = registry.read();
        for &series_id in grouped.keys() {
            let key = registry.decode_series_key(series_id).ok_or_else(|| {
                TsinkError::DataCorruption(format!(
                    "missing series {series_id} during WAL preparation"
                ))
            })?;
            let payload =
                FramedWal::encode_series_definition_frame_payload(&SeriesDefinitionFrame {
                    series_id,
                    metric: key.metric,
                    labels: key.labels,
                })?;
            encoded_bytes = encoded_bytes
                .saturating_add(FramedWal::frame_size_bytes_for_payload_len(payload.len()));
            encoded_series_definition_payloads.push(payload);
        }

        drop(registry);
        let mut encoded_samples_payload = None;
        if !grouped.is_empty() {
            let batches = WriteApplier::encode_wal_batches(points, grouped)?;
            let payload = FramedWal::encode_samples_frame_payload(&batches)?;
            encoded_bytes = encoded_bytes
                .saturating_add(FramedWal::frame_size_bytes_for_payload_len(payload.len()));
            encoded_samples_payload = Some(payload);
        }

        // A flush can retire earlier records, but this batch must fit even
        // in an empty log. Do not hold a permit waiting for impossible relief.
        if encoded_bytes > self.wal_size_limit_bytes {
            return Err(TsinkError::WalSizeLimitExceeded {
                limit: self.wal_size_limit_bytes,
                required: encoded_bytes,
            });
        }
        Ok(Some(PreparedWalWrite {
            encoded_series_definition_payloads,
            encoded_samples_payload,
            encoded_bytes,
        }))
    }
}

impl<'a> WriteAdmissionControlContext<'a> {
    fn ensure_accepting_writes(self) -> Result<()> {
        if self
            .observability
            .health
            .fail_fast_triggered
            .load(Ordering::SeqCst)
        {
            return Err(TsinkError::StorageShuttingDown);
        }
        if self.lifecycle.load(Ordering::SeqCst) != STORAGE_OPEN {
            return Err(TsinkError::StorageClosed);
        }
        Ok(())
    }

    fn request_admission_pressure_relief(self, request: FlushRequest) -> bool {
        let Some(_backpressure_guard) = self.admission_backpressure_lock.try_lock() else {
            return false;
        };

        #[cfg(test)]
        self.observability
            .flush
            .admission_pressure_relief_requests_total
            .fetch_add(1, Ordering::Relaxed);
        self.workers.notify_pressure(request);
        true
    }

    fn delay_for_admission_backpressure(self, deadline: Instant) {
        let delay = self
            .admission_poll_interval
            .min(deadline.saturating_duration_since(Instant::now()));
        if delay.is_zero() {
            return;
        }

        #[cfg(test)]
        self.observability
            .flush
            .admission_backpressure_delays_total
            .fetch_add(1, Ordering::Relaxed);
        std::thread::sleep(delay);
    }

    fn enforce_admission_controls(
        self,
        memory_budget: &'a MemoryAccountingState,
        wal: WritePrepareWalContext<'a>,
        estimated_memory_growth_bytes: usize,
        estimated_wal_growth_bytes: u64,
    ) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(self.write_timeout)
            .ok_or_else(|| {
                TsinkError::InvalidConfiguration(
                    "write timeout exceeds the system clock range".into(),
                )
            })?;
        let mut relief_requested = None;

        loop {
            // A writer owns a limiter permit while it waits here. Shutdown pauses the workers
            // that could relieve pressure before draining those permits, so continuing to poll
            // after the lifecycle transition would hold close() hostage until the write timeout.
            self.ensure_accepting_writes()?;

            if let Some((budget, required)) = memory_budget.shortfall(estimated_memory_growth_bytes)
            {
                // Eviction and flushing can only free space occupied by earlier writes.
                if estimated_memory_growth_bytes > budget {
                    return Err(TsinkError::MemoryBudgetExceeded { budget, required });
                }
                if let Some(retention) = self.memory_retention {
                    retention.reclaim_now()?;
                } else {
                    self.budget.evict_persisted_sealed_chunks_to_budget(budget);
                }

                if let Some((post_budget, post_required)) =
                    memory_budget.shortfall(estimated_memory_growth_bytes)
                {
                    if Instant::now() >= deadline {
                        return Err(TsinkError::MemoryBudgetExceeded {
                            budget: post_budget,
                            required: post_required,
                        });
                    }
                    if relief_requested.is_none()
                        && self.request_admission_pressure_relief(FlushRequest::Eligible)
                    {
                        relief_requested = Some(FlushRequest::Eligible);
                    }
                    self.delay_for_admission_backpressure(deadline);
                    continue;
                }
            }

            if let Some((limit, required)) = wal.size_shortfall(estimated_wal_growth_bytes) {
                if Instant::now() >= deadline {
                    return Err(TsinkError::WalSizeLimitExceeded { limit, required });
                }
                if relief_requested != Some(FlushRequest::IncludeCurrent)
                    && self.request_admission_pressure_relief(FlushRequest::IncludeCurrent)
                {
                    relief_requested = Some(FlushRequest::IncludeCurrent);
                }
                self.delay_for_admission_backpressure(deadline);
                continue;
            }

            #[cfg(test)]
            if relief_requested.is_some() {
                self.observability
                    .flush
                    .admission_pressure_relief_observed_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            return Ok(());
        }
    }
}

impl<'a> WritePrepareContext<'a> {
    fn planned_additional_partition_heads(
        self,
        series_id: SeriesId,
        pending_partitions: &BTreeSet<i64>,
    ) -> (usize, usize) {
        let active = self.series_validation.chunks.active_shard(series_id).read();
        if let Some(state) = active.get(&series_id) {
            let additional_partitions = pending_partitions
                .iter()
                .filter(|partition_id| !state.contains_partition_head(**partition_id))
                .count();
            let bounded_partition_heads = state
                .partition_head_count()
                .saturating_add(additional_partitions)
                .min(self.config.max_active_partition_heads_per_series);
            (
                0,
                bounded_partition_heads.saturating_sub(state.partition_head_count()),
            )
        } else {
            (
                1,
                pending_partitions
                    .len()
                    .min(self.config.max_active_partition_heads_per_series),
            )
        }
    }
}

pub(super) struct WritePreparer<'a> {
    engine: WritePrepareContext<'a>,
}

impl<'a> WritePreparer<'a> {
    pub(super) fn new(engine: WritePrepareContext<'a>) -> Self {
        Self { engine }
    }

    pub(super) fn prepare_resolved_write_or_rollback(
        &self,
        resolver: &WriteResolver<'a>,
        resolved: ResolvedWrite,
    ) -> Result<PreparedWrite> {
        match self.prepare_resolved_write(resolved) {
            Ok(prepared) => Ok(prepared),
            Err(err) => {
                let (resolved, err) = *err;
                resolver.rollback_resolved_write(resolved);
                Err(err)
            }
        }
    }

    pub(super) fn prepare_resolved_write(
        &self,
        resolved: ResolvedWrite,
    ) -> std::result::Result<PreparedWrite, PrepareResolvedWriteError> {
        for point in &resolved.pending_points {
            if let Err(err) = WriteApplier::validate_series_lane_compatible(
                self.engine.series_validation,
                point.series_id,
                point.lane,
            ) {
                return Err(Box::new((resolved, err)));
            }
        }

        let grouped_points =
            match WriteApplier::group_pending_point_indexes_by_series(&resolved.pending_points) {
                Ok(grouped_points) => grouped_points,
                Err(err) => return Err(Box::new((resolved, err))),
            };
        let pending_series_families = match WriteApplier::validate_pending_point_families(
            self.engine.series_validation,
            &resolved.pending_points,
            &grouped_points,
        ) {
            Ok(pending_series_families) => pending_series_families,
            Err(err) => return Err(Box::new((resolved, err))),
        };
        if let Err(err) = self
            .engine
            .visibility
            .validate_points_against_retention(&resolved.pending_points)
        {
            return Err(Box::new((resolved, err)));
        }
        if let Err(err) =
            self.validate_pending_partition_heads(&resolved.pending_points, &grouped_points)
        {
            return Err(Box::new((resolved, err)));
        }
        let prepared_wal = match self.engine.wal.prepare_wal_write(
            self.engine.series_validation.registry,
            &resolved.pending_points,
            &grouped_points,
        ) {
            Ok(prepared_wal) => prepared_wal,
            Err(err) => return Err(Box::new((resolved, err))),
        };
        let estimated_memory_growth = self.estimate_write_memory_growth_bytes(
            &resolved.pending_points,
            &grouped_points,
            &resolved.created_series,
            &pending_series_families,
        );
        let estimated_wal_growth = prepared_wal
            .as_ref()
            .map(|prepared| prepared.encoded_bytes)
            .unwrap_or(0);
        if let Err(err) = self.engine.admission.enforce_admission_controls(
            self.engine.memory_budget,
            self.engine.wal,
            estimated_memory_growth,
            estimated_wal_growth,
        ) {
            return Err(Box::new((resolved, err)));
        }

        Ok(PreparedWrite {
            resolved,
            prepared_wal,
            pending_series_families,
        })
    }

    fn validate_pending_partition_heads(
        &self,
        points: &[PendingPoint],
        grouped: &BTreeMap<SeriesId, (ValueLane, Vec<usize>)>,
    ) -> Result<()> {
        for (series_id, (_, indexes)) in grouped {
            // Full builders roll within their existing partition. Only
            // partition membership can affect admission of a later row.
            let mut heads: BTreeMap<i64, ()> = self
                .engine
                .series_validation
                .chunks
                .active_shard(*series_id)
                .read()
                .get(series_id)
                .map(|s| s.partition_heads.keys().map(|id| (*id, ())).collect())
                .unwrap_or_default();
            for idx in indexes {
                let ts = points[*idx].ts;
                let id = partition_id_for_timestamp(ts, self.engine.config.partition_window);
                if let Some(oldest) = state::partition_to_evict(
                    &heads,
                    id,
                    ts,
                    self.engine.config.max_active_partition_heads_per_series,
                    false,
                )? {
                    heads.remove(&oldest);
                }
                heads.insert(id, ());
            }
        }

        Ok(())
    }

    fn estimate_write_memory_growth_bytes(
        &self,
        points: &[PendingPoint],
        grouped: &BTreeMap<SeriesId, (ValueLane, Vec<usize>)>,
        created_series: &[SeriesResolution],
        pending_series_families: &BTreeMap<SeriesId, SeriesValueFamily>,
    ) -> usize {
        if self.engine.memory_budget.budget() == usize::MAX {
            return 0;
        }
        let per_point_bytes = std::mem::size_of::<ChunkPoint>();
        let point_storage_bytes = points.len().saturating_mul(per_point_bytes);
        let heap_bytes = points.iter().fold(0usize, |acc, point| {
            acc.saturating_add(value_heap_bytes(&point.value))
        });

        // Incoming points are already charged above. Only the tail block can
        // have spare slots, even for a series with a very large chunk limit.
        let per_new_partition_head = state::ActivePartitionHead::ENTRY_BYTES.saturating_add(
            self.engine
                .config
                .chunk_point_cap
                .min(crate::engine::chunk::ACTIVE_POINT_SNAPSHOT_BLOCK_POINTS)
                .saturating_mul(std::mem::size_of::<ChunkPoint>()),
        );
        let mut new_active_series = 0usize;
        let mut new_partition_heads = 0usize;
        for (series_id, (_, indexes)) in grouped {
            let mut pending_partitions = BTreeSet::new();
            for idx in indexes {
                pending_partitions.insert(partition_id_for_timestamp(
                    points[*idx].ts,
                    self.engine.config.partition_window,
                ));
            }

            let (additional_active_series, additional_partition_heads) = self
                .engine
                .planned_additional_partition_heads(*series_id, &pending_partitions);
            new_active_series = new_active_series.saturating_add(additional_active_series);
            new_partition_heads = new_partition_heads.saturating_add(additional_partition_heads);
        }

        let active_state_bytes =
            new_active_series.saturating_mul(std::mem::size_of::<ActiveSeriesState>());
        let partition_head_bytes = new_partition_heads.saturating_mul(per_new_partition_head);
        let value_family_bytes = pending_series_families
            .len()
            .saturating_mul(SeriesRegistry::value_family_entry_bytes());

        let metadata_bytes =
            self.engine
                .visibility
                .estimate_metadata_growth_bytes(points, grouped, created_series);

        point_storage_bytes
            .saturating_add(heap_bytes)
            .saturating_add(active_state_bytes)
            .saturating_add(partition_head_bytes)
            .saturating_add(value_family_bytes)
            .saturating_add(metadata_bytes)
    }
}
