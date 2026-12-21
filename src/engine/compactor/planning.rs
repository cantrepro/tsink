use super::*;

impl Compactor {
    pub(in crate::engine) fn compact_once_with_changes(&self) -> Result<CompactionOutcome> {
        crate::engine::segment::set::finish_retirements(&self.data_path)?;
        // The working set is chosen from manifests. Only map files and build
        // indexes for inputs that this pass will actually merge.
        let roots = list_segment_dirs(&self.data_path)?;
        for (level, trigger) in [(0, self.l0_trigger), (1, self.l1_trigger)] {
            let mut candidates = Vec::new();
            for root in &roots {
                if segment_location(root)?.0 != level {
                    continue;
                }
                let manifest =
                    read_segment_manifest(root).map_err(|e| validation_error(root, e))?;
                candidates.push(manifest);
            }
            let Some(window) = select_window(&mut candidates, trigger) else {
                continue;
            };
            let mut inputs = Vec::with_capacity(window.len());
            for candidate in window {
                let root = SegmentLayout::new(&self.data_path, level, candidate.segment_id).root;
                let segment = load_segment_index(&root).map_err(|e| validation_error(&root, e))?;
                if segment.manifest != *candidate {
                    return Err(TsinkError::DataCorruption(format!(
                        "compaction input changed at {}",
                        root.display()
                    )));
                }
                inputs.push(segment);
            }
            let tombstones = match &self.tombstones {
                Some(shared) => shared.read().clone(),
                None => load_tombstones(&self.data_path.join(TOMBSTONES_FILE_NAME))?,
            };
            let mut outcome = self.rewrite_segments(level + 1, &inputs, &tombstones, None, true)?;
            outcome.stats.source_level = Some(level);
            return Ok(outcome);
        }
        Ok(CompactionOutcome::default())
    }
}

fn validation_error(path: &Path, e: TsinkError) -> TsinkError {
    match e {
        TsinkError::DataCorruption(reason) | TsinkError::Compression(reason) => {
            segment_validation_error(path, SegmentValidationContext::Compaction, &reason)
        }
        e => e,
    }
}

fn select_window(
    segments: &mut [SegmentManifest],
    trigger: usize,
) -> Option<Vec<&SegmentManifest>> {
    if segments.len() < 2 {
        return None;
    }
    segments.sort_unstable_by_key(|m| m.segment_id);
    if let Some(indexes) = overlapping_window_indexes(segments, DEFAULT_SOURCE_WINDOW_SEGMENTS) {
        return Some(indexes.into_iter().map(|i| &segments[i]).collect());
    }
    (segments.len() >= trigger).then(|| {
        segments
            .iter()
            .take(trigger.clamp(2, DEFAULT_SOURCE_WINDOW_SEGMENTS))
            .collect()
    })
}

#[derive(Debug, Clone, Copy)]
struct SegmentTimeRange {
    index: usize,
    segment_id: u64,
    min_ts: i64,
    max_ts: i64,
}

fn overlapping_window_indexes(
    segments: &[SegmentManifest],
    max_segments: usize,
) -> Option<Vec<usize>> {
    let mut ranges = segments
        .iter()
        .enumerate()
        .filter_map(|(index, segment)| {
            Some(SegmentTimeRange {
                index,
                segment_id: segment.segment_id,
                min_ts: segment.min_ts?,
                max_ts: segment.max_ts?,
            })
        })
        .collect::<Vec<_>>();

    if ranges.len() < 2 {
        return None;
    }

    ranges.sort_by_key(|range| (range.min_ts, range.segment_id));

    let mut cluster_start = 0usize;
    let mut cluster_max = ranges[0].max_ts;

    for idx in 1..ranges.len() {
        if ranges[idx].min_ts <= cluster_max {
            cluster_max = cluster_max.max(ranges[idx].max_ts);
            continue;
        }

        if idx.saturating_sub(cluster_start) >= 2 {
            return Some(select_cluster_indexes(
                &ranges[cluster_start..idx],
                max_segments,
            ));
        }

        cluster_start = idx;
        cluster_max = ranges[idx].max_ts;
    }

    if ranges.len().saturating_sub(cluster_start) >= 2 {
        return Some(select_cluster_indexes(
            &ranges[cluster_start..],
            max_segments,
        ));
    }

    None
}

fn select_cluster_indexes(cluster: &[SegmentTimeRange], max_segments: usize) -> Vec<usize> {
    let mut indexes = cluster.iter().map(|range| range.index).collect::<Vec<_>>();
    indexes.sort_unstable();
    indexes.truncate(max_segments.max(2));
    indexes
}
