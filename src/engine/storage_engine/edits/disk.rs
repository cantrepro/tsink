use super::*;
use crate::engine::segment::{self, set, SegmentValidationContext};
use inventory::SegmentLaneFamily;

#[derive(Default)]
struct Outputs {
    roots: Vec<PathBuf>,
    committed: bool,
}

impl Drop for Outputs {
    fn drop(&mut self) {
        if !self.committed {
            for root in &self.roots {
                if let Err(error) = set::edit::discard(root) {
                    // Uncommitted roots are private. Startup can retry cleanup.
                    tracing::warn!(%error, path = %root.display(), "Could not discard staged edit");
                }
            }
        }
    }
}

impl ChunkStorage {
    pub(super) fn edit_disk(&self, sealed: WalHighWatermark, edit: Edit) -> Result<()> {
        self.persist_segment_through(sealed)?;
        let _gate = self.compaction_gate();
        self.apply_known_dirty_persisted_refresh_if_pending()?;
        // Include unrecorded output from any earlier, interrupted flush.
        // It must never resurrect deleted points on the next open.
        self.refresh_inventory_under_gate(SegmentValidationContext::Maintenance)?;
        self.evict_persisted_sealed_chunks();
        if let Some(wal) = &self.persisted.wal {
            wal.retire_drained()?;
        }

        let (Some(numeric), Some(blob)) = (
            self.persisted.numeric_lane_path.as_deref(),
            self.persisted.blob_lane_path.as_deref(),
        ) else {
            return Err(TsinkError::InvalidConfiguration(
                "edits require both storage lanes".into(),
            ));
        };
        let mut staged = Outputs::default();
        let mut freed = self.removal_candidates(&edit);
        let removed = self.stage_removals(&edit, &mut freed, &mut staged.roots)?;
        for (lane, base) in [(ValueLane::Numeric, numeric), (ValueLane::Blob, blob)] {
            let chunks = edit
                .additions
                .iter()
                .filter(|(_, chunks)| chunks[0].header.lane == lane)
                .map(|(&id, chunks)| (id, chunks.iter().collect::<Vec<_>>()))
                .collect::<HashMap<_, _>>();
            if !chunks.is_empty() {
                SegmentWriter::write_parts(&edit.definitions, chunks, &mut staged.roots, |_| {
                    let id = segment::allocate_id(&self.persisted.next_segment_id)?;
                    Ok((
                        SegmentWriter::new(base, 0, id)?.stage_only(),
                        WalHighWatermark::default(),
                    ))
                })?;
            }
        }

        let result = set::edit::publish(numeric, blob, &staged.roots, &removed, |outputs| {
            for output in outputs {
                for series in &output.series {
                    freed.remove(&series.series_id);
                }
            }
            let growth = if edit.additions.is_empty() {
                0
            } else {
                self.edit_index_growth(outputs, &removed)?
            };
            self.check_edit_capacity(&edit, &freed, 0, growth)
        });
        if let Err(error) = &result {
            if matches!(error, TsinkError::CommitUncertain { .. }) {
                staged.committed = true;
                self.require_edit_recovery(error);
            }
        }
        let outputs = result?;
        staged.committed = true;

        let uncertain = |source| {
            self.require_edit_recovery(&source);
            TsinkError::CommitUncertain {
                path: numeric.join(set::FILE_NAME),
                source: Box::new(source),
            }
        };
        {
            let _bindings = self.catalog.edit_publication.write();
            let _visibility = self.visibility_write_fence();
            // Release old slots before installing replacements. Fence any
            // failure before releasing either lock to waiting readers.
            self.remove_persisted_segment_roots(&removed)
                .map_err(uncertain)?;
            self.add_persisted_segments_from_loaded(outputs)
                .map_err(uncertain)?;
            self.finish_edit_locked(&edit, &freed).map_err(uncertain)?;
        }
        // A subsequent insert may bind a deleted key to a fresh ID.
        // The previous mapping must not be in the recovery registry.
        if freed.is_empty() {
            self.persist_series_registry_index()
        } else {
            self.checkpoint_series_registry_index()
        }
        .map_err(uncertain)?;

        for root in removed {
            if let Err(error) = segment::retire_segment(&root) {
                // Both durable inventories already exclude these inputs.
                // Retry at the next inventory reconciliation or open.
                self.observability
                    .record_maintenance_error("edit cleanup", &error);
                self.persisted
                    .persisted_index_dirty
                    .store(true, Ordering::Release);
                break;
            }
            #[cfg(test)]
            crate::engine::interruption::hit("edit.retired");
        }
        self.notify_compaction_thread();
        Ok(())
    }

    fn require_edit_recovery(&self, error: &TsinkError) {
        self.coordination
            .edit_recovery_required
            .store(true, Ordering::Release);
        self.observability
            .record_background_worker_error("edit", error, true);
    }

    fn stage_removals(
        &self,
        edit: &Edit,
        freed: &mut BTreeSet<SeriesId>,
        added: &mut Vec<PathBuf>,
    ) -> Result<Vec<PathBuf>> {
        let mut inputs = Vec::new();
        {
            let index = self.persisted.persisted_index.read();
            for (root, segment) in &index.segments_by_root {
                let affected = segment.chunk_refs_by_series.iter().any(|(id, refs)| {
                    edit.remove.get(id).is_some_and(|ranges| {
                        refs.iter().any(|r| overlaps(ranges, r.min_ts, r.max_ts))
                    })
                });
                if affected {
                    inputs.push((root.clone(), segment.lane, segment.manifest.clone()));
                } else if !freed.is_empty() {
                    for id in segment.chunk_refs_by_series.keys() {
                        freed.remove(id);
                    }
                }
            }
        }
        let mut removed = Vec::with_capacity(inputs.len());
        for (root, lane, expected) in inputs {
            let segment = segment::load_segment_index(&root)?;
            if segment.manifest != expected {
                return Err(TsinkError::DataCorruption(format!(
                    "segment changed at {}",
                    root.display()
                )));
            }
            let compactor = match lane {
                SegmentLaneFamily::Numeric => &self.persisted.numeric_compactor,
                SegmentLaneFamily::Blob => &self.persisted.blob_compactor,
            }
            .as_ref()
            .ok_or_else(|| TsinkError::InvalidConfiguration("missing edit compactor".into()))?;
            let outcome = compactor.stage_edit(&segment, &edit.remove)?;
            added.extend(outcome.output_roots);
            removed.push(root);
        }
        Ok(removed)
    }
}
