use super::*;

impl ChunkStorage {
    pub(super) fn accumulate_max_timestamp(current: &mut Option<i64>, candidate: Option<i64>) {
        if let Some(candidate) = candidate {
            *current = Some(
                current
                    .map(|existing| existing.max(candidate))
                    .unwrap_or(candidate),
            );
        }
    }

    pub(super) fn normalize_series_ids(mut series_ids: Vec<SeriesId>) -> Vec<SeriesId> {
        series_ids.sort_unstable();
        series_ids.dedup();
        series_ids
    }

    pub(super) fn with_lifecycle_persisted_index_publication<R>(
        publication: LifecyclePublicationContext<'_>,
        mutate: impl FnOnce(&mut PersistedIndexState) -> R,
    ) -> R {
        let mut persisted_index = publication.persisted_index.write();
        let result = mutate(&mut persisted_index);
        if publication.accounting_enabled {
            // The index is exclusively locked, including its lazy search
            // indexes. Read it once after installing the changes.
            publication.persisted_index_used_bytes.store(
                saturating_u64_from_usize(Self::persisted_index_included_memory_usage_bytes(
                    &persisted_index,
                )),
                Ordering::Relaxed,
            );
            publication.persisted_mmap_used_bytes.store(
                saturating_u64_from_usize(Self::persisted_index_persisted_mmap_bytes(
                    &persisted_index,
                )),
                Ordering::Relaxed,
            );
        }
        result
    }

    pub(super) fn apply_loaded_segments_state_update(
        &self,
        loaded_segments: Vec<IndexedSegment>,
        loaded_series: &[PersistedSeries],
    ) -> Result<PersistedSegmentsStateUpdate> {
        let publication = self.lifecycle_publication_context();
        let metadata_delta = publication.runtime_metadata_delta;
        let state_update = Self::with_lifecycle_persisted_index_publication(
            publication,
            move |persisted_index| -> Result<PersistedSegmentsStateUpdate> {
                let mut state_update = PersistedSegmentsStateUpdate::default();
                for segment in loaded_segments {
                    let segment_lane = self.persisted_segment_location_for_root(&segment.root)?;
                    let (segment_series, segment_max_ts) = Self::insert_indexed_segment_into_state(
                        segment_lane,
                        persisted_index,
                        segment,
                    );
                    state_update.affected_series.extend(segment_series);
                    Self::accumulate_max_timestamp(
                        &mut state_update.loaded_max_timestamp,
                        segment_max_ts,
                    );
                }

                state_update.affected_series =
                    Self::normalize_series_ids(state_update.affected_series);
                Self::insert_loaded_series_into_merged_postings(persisted_index, loaded_series);
                metadata_delta.reconcile_series_ids_locked(
                    persisted_index,
                    state_update.affected_series.iter().copied(),
                );
                Ok(state_update)
            },
        )?;
        Ok(state_update)
    }

    pub(super) fn apply_segment_root_removal_state_update(
        &self,
        roots: &[PathBuf],
    ) -> Result<PersistedSegmentRemovalStateUpdate> {
        let publication = self.lifecycle_publication_context();
        let metadata_delta = publication.runtime_metadata_delta;
        let state_update = Self::with_lifecycle_persisted_index_publication(
            publication,
            |persisted_index| -> Result<PersistedSegmentRemovalStateUpdate> {
                let mut affected_series = Vec::new();
                let mut fully_removed_series = BTreeSet::new();
                let mut removed_any = false;

                for root in roots {
                    let (removed_series, removed_from_postings) =
                        Self::remove_segment_root_from_state(persisted_index, root);
                    removed_any |= !removed_series.is_empty();
                    affected_series.extend(removed_series);
                    fully_removed_series.extend(removed_from_postings);
                }

                let affected_series = Self::normalize_series_ids(affected_series);
                let fully_removed_series =
                    fully_removed_series.into_iter().collect::<Vec<SeriesId>>();
                // This also covers a retry that installs an already committed
                // retention inventory after an interrupted publication.
                self.queue_retention_candidates(fully_removed_series.iter().copied());
                self.remove_series_ids_from_merged_postings(
                    persisted_index,
                    &fully_removed_series,
                )?;
                metadata_delta
                    .reconcile_series_ids_locked(persisted_index, affected_series.iter().copied());
                Ok(PersistedSegmentRemovalStateUpdate {
                    removed_any,
                    affected_series,
                })
            },
        )?;
        Ok(state_update)
    }

    pub(super) fn prepare_persisted_index_install(
        &self,
        loaded: LoadedSegmentIndexes,
    ) -> Result<PreparedPersistedIndexInstall> {
        let LoadedSegmentIndexes {
            indexed_segments,
            next_segment_id,
            ..
        } = loaded;
        let mut persisted_index = PersistedIndexState::default();
        let mut loaded_max_timestamp = None;
        for indexed_segment in indexed_segments {
            let segment_lane = self.persisted_segment_location_for_root(&indexed_segment.root)?;
            let (_, segment_max_ts) = Self::insert_indexed_segment_into_state(
                segment_lane,
                &mut persisted_index,
                indexed_segment,
            );
            Self::accumulate_max_timestamp(&mut loaded_max_timestamp, segment_max_ts);
        }

        let persisted_series_ids =
            Self::normalize_series_ids(persisted_index.chunk_refs.keys().copied().collect());
        Ok(PreparedPersistedIndexInstall {
            persisted_index,
            persisted_series_ids,
            loaded_max_timestamp,
            next_segment_id: next_segment_id.max(1),
        })
    }

    // Older log frames may contain a value for a registry ID whose last
    // segment expired. Only prune unused definitions after log replay.
    pub(in crate::engine::storage_engine) fn retain_recovered_series(&self) -> Result<bool> {
        let mut keep = self
            .visibility
            .materialized_series
            .read()
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        keep.extend(self.visibility.tombstones.read().keys().copied());
        self.lifecycle_publication_context()
            .mutate_registry(|registry| registry.retain_series_ids(&keep))
    }

    pub(super) fn install_persisted_index_rebuild(
        &self,
        prepared: PreparedPersistedIndexInstall,
    ) -> Result<()> {
        let PreparedPersistedIndexInstall {
            persisted_index,
            persisted_series_ids,
            loaded_max_timestamp,
            next_segment_id,
        } = prepared;
        let publication = self.lifecycle_publication_context();
        let metadata_delta = publication.runtime_metadata_delta;
        Self::with_lifecycle_persisted_index_publication(
            publication,
            move |current_persisted_index| {
                *current_persisted_index = persisted_index;
                metadata_delta.rebuild_locked(current_persisted_index);
            },
        );

        self.install_visible_persisted_state(PersistedVisibleStateInstall {
            refresh_series_ids: persisted_series_ids,
            mark_refreshed_series_materialized: true,
            loaded_max_timestamp,
            next_segment_id: Some(next_segment_id),
        })
    }

    fn insert_indexed_segment_into_state(
        segment_lane: SegmentLaneFamily,
        persisted_index: &mut PersistedIndexState,
        indexed_segment: IndexedSegment,
    ) -> (Vec<SeriesId>, Option<i64>) {
        debug_assert!(
            indexed_segment.manifest.series_count == 0
                || indexed_segment.postings.series_postings.is_empty()
                || indexed_segment.series.is_empty()
                || !indexed_segment.postings.metric_postings.is_empty(),
            "segments with loaded postings should carry metric postings"
        );
        let root = indexed_segment.root;
        if persisted_index.segments_by_root.contains_key(&root) {
            return (Vec::new(), None);
        }
        persisted_index.segment_maps.insert(
            persisted_index.next_segment_slot,
            Arc::new(indexed_segment.chunks_mmap),
        );
        Self::index_segment_references(
            segment_lane,
            persisted_index,
            root,
            indexed_segment.manifest,
            &indexed_segment.chunk_index.entries,
        )
    }

    // The same index construction is used to measure a proposed disk edit.
    // Borrow the descriptors without copying or remapping payload files.
    fn index_segment_references(
        segment_lane: SegmentLaneFamily,
        persisted_index: &mut PersistedIndexState,
        root: PathBuf,
        segment_manifest: crate::engine::segment::SegmentManifest,
        chunk_entries: &[crate::engine::index::ChunkIndexEntry],
    ) -> (Vec<SeriesId>, Option<i64>) {
        let segment_level = segment_manifest.level;
        let segment_slot = persisted_index.next_segment_slot;
        let mut refs_by_series = HashMap::<SeriesId, Vec<PersistedChunkRef>>::new();
        let mut time_bucket_postings = segment_manifest
            .min_ts
            .zip(segment_manifest.max_ts)
            .map(|(min_ts, max_ts)| state::PersistedSegmentTimeBucketIndex::new(min_ts, max_ts));
        let mut affected_series = BTreeSet::new();
        let mut loaded_max_timestamp: Option<i64> = None;
        let mut next_chunk_sequence = persisted_index.next_chunk_sequence.max(1);

        for entry in chunk_entries {
            let sequence = next_chunk_sequence;
            next_chunk_sequence = sequence.saturating_add(1);
            Self::accumulate_max_timestamp(&mut loaded_max_timestamp, Some(entry.max_ts));

            let chunk_ref = PersistedChunkRef {
                level: segment_level,
                min_ts: entry.min_ts,
                max_ts: entry.max_ts,
                point_count: entry.point_count,
                sequence,
                chunk_offset: entry.chunk_offset,
                chunk_len: entry.chunk_len,
                lane: entry.lane,
                ts_codec: entry.ts_codec,
                value_codec: entry.value_codec,
                segment_slot,
            };

            // A sparse series usually contributes just one chunk. Both indexes
            // would otherwise reserve several references on the first push.
            refs_by_series
                .entry(entry.series_id)
                .or_insert_with(|| Vec::with_capacity(1))
                .push(chunk_ref);
            if let Some(time_bucket_postings) = time_bucket_postings.as_mut() {
                time_bucket_postings.insert_series_range(
                    entry.series_id,
                    entry.min_ts,
                    entry.max_ts,
                );
            }
            persisted_index
                .chunk_refs
                .entry(entry.series_id)
                .or_insert_with(|| Vec::with_capacity(1))
                .push(chunk_ref);
            // A timestamp search can only be necessary inside a nonempty
            // interval. A single timestamp is fully described by the bounds.
            if entry.min_ts < entry.max_ts {
                persisted_index
                    .chunk_timestamp_indexes
                    .insert(sequence, std::sync::OnceLock::new());
            }
            affected_series.insert(entry.series_id);
        }

        persisted_index.next_segment_slot = persisted_index.next_segment_slot.saturating_add(1);
        persisted_index.next_chunk_sequence = next_chunk_sequence;

        for refs in refs_by_series.values_mut() {
            Self::sort_persisted_chunk_refs(refs.as_mut_slice());
        }
        for series_id in &affected_series {
            if let Some(refs) = persisted_index.chunk_refs.get_mut(series_id) {
                Self::sort_persisted_chunk_refs(refs.as_mut_slice());
            }
        }

        persisted_index.segments_by_root.insert(
            root,
            state::PersistedSegmentState {
                segment_slot,
                lane: segment_lane,
                manifest: segment_manifest,
                time_bucket_postings,
                chunk_refs_by_series: refs_by_series,
            },
        );

        (affected_series.into_iter().collect(), loaded_max_timestamp)
    }

    // Estimate net growth across the whole edit, including survivor
    // segments. Existing series keep their global postings. Per-segment
    // indexes and slots are replaced under the same visibility fence.
    pub(in crate::engine::storage_engine) fn edit_index_growth(
        &self,
        outputs: &[IndexedSegment],
        removed: &[PathBuf],
    ) -> Result<usize> {
        if !self.memory.accounting_enabled {
            return Ok(0);
        }
        let live = self.persisted.persisted_index.read();
        let mut staged = PersistedIndexState::default();
        for output in outputs {
            Self::index_segment_references(
                self.persisted_segment_location_for_root(&output.root)?,
                &mut staged,
                output.root.clone(),
                output.manifest.clone(),
                &output.chunk_index.entries,
            );
            for series in &output.series {
                if !live.chunk_refs.contains_key(&series.series_id) {
                    Self::insert_series_into_merged_postings(
                        &mut staged.merged_postings,
                        series.series_id,
                        &series.metric,
                        &series.labels,
                    );
                }
            }
        }
        let mut released = 0usize;
        let mut removed_searches = 0usize;
        for root in removed {
            let Some(segment) = live.segments_by_root.get(root) else {
                continue;
            };
            released = released.saturating_add(Self::persisted_segment_state_memory_usage_bytes(
                root, segment,
            ));
            for refs in segment.chunk_refs_by_series.values() {
                // Each reference also occupies a slot in the global per-series list.
                released = released.saturating_add(std::mem::size_of_val(refs.as_slice()));
                removed_searches += refs.iter().filter(|r| r.min_ts < r.max_ts).count();
            }
            #[cfg(windows)]
            if let Some(buffer) = live.segment_maps.get(&segment.segment_slot) {
                released = released.saturating_add(buffer.len());
            }
        }
        let new_ids = staged
            .chunk_refs
            .keys()
            .filter(|id| !live.chunk_refs.contains_key(id))
            .count();
        let growth = Self::persisted_index_included_memory_usage_bytes(&staged)
            .saturating_sub(Self::hash_map_memory_usage_bytes(&staged.chunk_refs))
            .saturating_sub(Self::hash_map_memory_usage_bytes(
                &staged.chunk_timestamp_indexes,
            ))
            .saturating_add(Self::hash_map_growth_bytes(&live.chunk_refs, new_ids))
            .saturating_add(Self::hash_map_growth_bytes(
                &live.chunk_timestamp_indexes,
                staged
                    .chunk_timestamp_indexes
                    .len()
                    .saturating_sub(removed_searches),
            ))
            .saturating_add(Self::hash_map_growth_bytes(
                &live.segment_maps,
                outputs.len().saturating_sub(removed.len()),
            ));
        #[cfg(windows)]
        let growth = outputs.iter().fold(growth, |n, output| {
            n.saturating_add(output.chunks_mmap.len())
        });
        Ok(growth.saturating_sub(released))
    }

    fn remove_segment_root_from_state(
        persisted_index: &mut PersistedIndexState,
        root: &Path,
    ) -> (Vec<SeriesId>, Vec<SeriesId>) {
        let Some(mut removed_segment) = persisted_index.segments_by_root.remove(root) else {
            return (Vec::new(), Vec::new());
        };

        persisted_index
            .segment_maps
            .remove(&removed_segment.segment_slot);
        let mut affected_series = BTreeSet::new();
        let mut fully_removed_series = Vec::new();
        for (series_id, removed_refs) in std::mem::take(&mut removed_segment.chunk_refs_by_series) {
            affected_series.insert(series_id);
            for removed_ref in &removed_refs {
                persisted_index
                    .chunk_timestamp_indexes
                    .remove(&removed_ref.sequence);
            }
            let mut remove_series = false;
            if let Some(existing_refs) = persisted_index.chunk_refs.get_mut(&series_id) {
                // A slot identifies one root. Scan the list once even when
                // the retired segment contained many chunks of this series.
                existing_refs
                    .retain(|candidate| candidate.segment_slot != removed_segment.segment_slot);
                remove_series = existing_refs.is_empty();
            }
            if remove_series {
                persisted_index.chunk_refs.remove(&series_id);
                fully_removed_series.push(series_id);
            }
        }

        (affected_series.into_iter().collect(), fully_removed_series)
    }
}
