use super::*;

impl ChunkStorage {
    pub(super) fn sort_persisted_chunk_refs(chunks: &mut [PersistedChunkRef]) {
        chunks.sort_by_key(|chunk| {
            // Preserve segment/chunk load order ahead of chunk size so overlap dedupe prefers
            // newer persisted generations after crash recovery or interrupted compaction.
            (
                chunk.min_ts,
                chunk.max_ts,
                chunk.sequence,
                chunk.chunk_offset,
                chunk.point_count,
            )
        });
    }

    fn collect_persisted_series_for_segments(
        segments: &[IndexedSegment],
    ) -> Result<Vec<PersistedSeries>> {
        let mut series_by_id = BTreeMap::<SeriesId, PersistedSeries>::new();
        for segment in segments {
            crate::engine::segment::merge_persisted_series(&mut series_by_id, &segment.series)?;
        }
        Ok(series_by_id.into_values().collect())
    }

    fn validate_persisted_series_against_registry(
        registry: &SeriesRegistry,
        series: &[PersistedSeries],
    ) -> Result<()> {
        for series in series {
            if let Some(existing) = registry.decode_series_key(series.series_id) {
                if existing.metric != series.metric || existing.labels != series.labels {
                    return Err(TsinkError::DataCorruption(format!(
                        "series id {} already exists with a different series definition",
                        series.series_id
                    )));
                }
            }

            if let Some(existing) = registry.resolve_existing(&series.metric, &series.labels) {
                if existing.series_id != series.series_id {
                    return Err(TsinkError::DataCorruption(format!(
                        "series key already bound to id {}, incremental update tried to bind {}",
                        existing.series_id, series.series_id
                    )));
                }
            }
        }

        Ok(())
    }

    pub(super) fn register_persisted_series(&self, series: &[PersistedSeries]) -> Result<()> {
        let publication = self.lifecycle_publication_context();
        let created_series_ids =
            publication.mutate_registry(|registry| -> Result<Vec<SeriesId>> {
                Self::validate_persisted_series_against_registry(registry, series)?;
                let mut created_series_ids = Vec::new();
                for series in series {
                    let resolution = registry.register_series_with_id(
                        series.series_id,
                        &series.metric,
                        &series.labels,
                    )?;
                    registry.record_series_value_family(series.series_id, series.value_family)?;
                    if resolution.created {
                        created_series_ids.push(series.series_id);
                    }
                }
                Ok(created_series_ids)
            })?;
        publication
            .registry_bookkeeping
            .mark_series_pending(created_series_ids);
        Ok(())
    }

    fn sort_loaded_segments_for_publication(loaded_segments: &mut [IndexedSegment]) {
        loaded_segments.sort_by(|a, b| {
            (a.manifest.level, a.manifest.segment_id, &a.root).cmp(&(
                b.manifest.level,
                b.manifest.segment_id,
                &b.root,
            ))
        });
    }

    pub(super) fn prepare_loaded_persisted_segments(
        mut indexed_segments: Vec<IndexedSegment>,
    ) -> Result<Option<PreparedLoadedPersistedSegments>> {
        if indexed_segments.is_empty() {
            return Ok(None);
        }

        Self::sort_loaded_segments_for_publication(&mut indexed_segments);
        let series = Self::collect_persisted_series_for_segments(&indexed_segments)?;
        Ok(Some(PreparedLoadedPersistedSegments {
            indexed_segments,
            series,
        }))
    }

    pub(super) fn validate_loaded_segment_indexes(
        loaded: &LoadedSegmentIndexes,
        has_registry: bool,
    ) -> Result<()> {
        if loaded.series.is_empty() && !has_registry && !loaded.indexed_segments.is_empty() {
            return Err(TsinkError::DataCorruption(
                "persisted segment indexes loaded without series metadata and no persisted registry snapshot is available"
                    .to_string(),
            ));
        }

        Ok(())
    }
}
