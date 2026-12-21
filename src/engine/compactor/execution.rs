use super::*;

// Version 0.10 used unchecksummed JSON replacement markers. Never delete
// an input on the authority of such a path. Validate outputs and keep any
// surviving whole inputs, which the exact-point merge handles as overlap.
pub(in crate::engine) fn finalize_pending_compaction_replacements(data_path: &Path) -> Result<()> {
    use crate::engine::fs_utils::remove_path_if_exists_and_sync_parent;
    use std::io::Read;
    let dir = data_path.join(COMPACTION_REPLACEMENT_DIR);
    if !dir.try_exists()? {
        return Ok(());
    }
    for entry in fs::read_dir(&dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !entry.file_type()?.is_file() || name.starts_with('.') {
            continue;
        }
        let invalid = || {
            TsinkError::DataCorruption(format!(
                "invalid replacement marker {}",
                entry.path().display()
            ))
        };
        if !name.starts_with("replace-") || !name.ends_with(".json") {
            return Err(invalid());
        }
        let mut bytes = Vec::new();
        fs::File::open(entry.path())?
            .take(1024 * 1024 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > 1024 * 1024 {
            return Err(invalid());
        }
        let marker: CompactionReplacementMarker =
            serde_json::from_slice(&bytes).map_err(TsinkError::decode)?;
        if marker.version != COMPACTION_REPLACEMENT_VERSION
            || marker.source_segments.is_empty()
            || marker.output_segments.is_empty()
        {
            return Err(invalid());
        }
        let mut keys = std::collections::BTreeSet::new();
        for (root, output) in marker
            .source_segments
            .iter()
            .map(|s| (s, false))
            .chain(marker.output_segments.iter().map(|s| (s, true)))
        {
            let key = crate::engine::segment::segment_location(Path::new(root))?;
            let expected = crate::engine::segment::SegmentLayout::new("", key.0, key.1).root;
            if Path::new(root) != expected || !keys.insert(key) {
                return Err(invalid());
            }
            if output {
                crate::engine::segment::load_segment_index(data_path.join(expected))?;
            }
        }
        remove_path_if_exists_and_sync_parent(&entry.path())?;
    }
    Ok(())
}

fn rollback_output_segments(output_segments: &[PathBuf]) -> Result<()> {
    for root in output_segments.iter().rev() {
        crate::engine::segment::retire_segment(root)?
    }
    Ok(())
}

pub(super) fn record_replacement(
    data_path: &Path,
    inputs: &[PathBuf],
    outputs: &[PathBuf],
) -> Result<()> {
    for output in outputs {
        crate::engine::segment::load_segment_index(output)?;
    }
    crate::engine::segment::set::publish(data_path, outputs, inputs)
}

impl Compactor {
    pub(in crate::engine) fn stage_segment_rewrite_with_retention(
        &self,
        segment: &IndexedSegment,
        retention_cutoff: i64,
    ) -> Result<CompactionOutcome> {
        self.rewrite_segments(
            segment.manifest.level,
            std::slice::from_ref(segment),
            &TombstoneMap::new(),
            Some(retention_cutoff),
            false,
        )
    }

    pub(super) fn rewrite_segments(
        &self,
        target_level: u8,
        segments: &[IndexedSegment],
        tombstones: &TombstoneMap,
        retention_cutoff: Option<i64>,
        apply_replacement: bool,
    ) -> Result<CompactionOutcome> {
        let source_wal_highwater = segments
            .iter()
            .map(|segment| segment.manifest.wal_highwater)
            .max()
            .unwrap_or_default();
        let source_roots = segments
            .iter()
            .map(|segment| segment.root.clone())
            .collect::<Vec<_>>();
        let source_segments = segments.len();
        let grouped = collect_inputs(segments)?;
        let source_chunks = segments.iter().map(|s| s.manifest.chunk_count).sum();
        let source_points = segments
            .iter()
            .try_fold(0usize, |sum, s| sum.checked_add(s.manifest.point_count))
            .ok_or_else(|| TsinkError::DataCorruption("source point count overflow".into()))?;
        if grouped.is_empty() {
            return Err(TsinkError::DataCorruption(
                "compaction input has no series".into(),
            ));
        }
        let registry = SeriesRegistry::new();
        for inputs in grouped.values() {
            let series_def = inputs.series;
            registry.register_series_with_id(
                series_def.series_id,
                &series_def.metric,
                &series_def.labels,
            )?;
        }

        let output_segment_point_budget = self
            .point_cap
            .saturating_mul(DEFAULT_OUTPUT_SEGMENT_CHUNK_MULTIPLIER)
            .max(self.point_cap);
        let mut pending_chunks = HashMap::<SeriesId, Vec<Chunk>>::new();
        let mut pending_points = 0usize;
        let mut pending_bytes = 0usize;
        let mut emitted_segments = 0usize;
        let mut emitted_chunks = 0usize;
        let mut emitted_points = 0usize;
        let mut output_roots = Vec::<PathBuf>::new();
        let write_outputs_result = (|| -> Result<()> {
            for (series_id, inputs) in grouped {
                let tombstone_ranges = tombstones.get(&series_id).map(|ranges| ranges.as_slice());

                stream_merge_series_chunks(
                    series_id,
                    inputs,
                    self.point_cap,
                    tombstone_ranges,
                    retention_cutoff,
                    |chunk| {
                        emitted_chunks = emitted_chunks.saturating_add(1);
                        emitted_points =
                            emitted_points.saturating_add(chunk.header.point_count as usize);
                        pending_points =
                            pending_points.saturating_add(chunk.header.point_count as usize);
                        pending_bytes = pending_bytes.saturating_add(chunk.encoded_payload.len());
                        pending_chunks
                            .entry(series_id)
                            .or_default()
                            .push(chunk.into_sealed_storage());
                        if pending_points >= output_segment_point_budget
                            || pending_bytes >= crate::engine::encoder::MAX_CHUNK_BYTES
                        {
                            let output_root = self.flush_compacted_segment(
                                target_level,
                                &registry,
                                &pending_chunks,
                                source_wal_highwater,
                            )?;
                            output_roots.push(output_root);
                            pending_chunks.clear();
                            pending_points = 0;
                            pending_bytes = 0;
                            emitted_segments = emitted_segments.saturating_add(1);
                        }
                        Ok(())
                    },
                )?;
            }

            if !pending_chunks.is_empty() {
                let output_root = self.flush_compacted_segment(
                    target_level,
                    &registry,
                    &pending_chunks,
                    source_wal_highwater,
                )?;
                output_roots.push(output_root);
                emitted_segments = emitted_segments.saturating_add(1);
            }

            Ok(())
        })();
        if let Err(err) = write_outputs_result {
            if let Err(rollback_err) = rollback_output_segments(&output_roots) {
                return Err(TsinkError::Other(format!(
                    "compaction output write failed and rollback failed: write={err}, rollback={rollback_err}"
                )));
            }
            return Err(err);
        }

        if apply_replacement {
            // An empty result is a real replacement when every input point
            // was deleted. Persist this decision before removing any source.
            #[cfg(test)]
            crate::engine::interruption::hit("compact.outputs");
            record_replacement(&self.data_path, &source_roots, &output_roots)?;
            #[cfg(test)]
            crate::engine::interruption::hit("compact.committed");
            for root in &source_roots {
                crate::engine::segment::retire_segment(root)?;
                #[cfg(test)]
                crate::engine::interruption::hit("compact.retired");
            }
        }

        Ok(CompactionOutcome {
            stats: CompactionRunStats {
                compacted: true,
                source_level: None,
                target_level: Some(target_level),
                source_segments,
                output_segments: emitted_segments,
                source_chunks,
                output_chunks: emitted_chunks,
                source_points,
                output_points: emitted_points,
            },
            source_roots,
            output_roots,
        })
    }

    fn flush_compacted_segment(
        &self,
        target_level: u8,
        registry: &SeriesRegistry,
        chunks_by_series: &HashMap<SeriesId, Vec<Chunk>>,
        wal_highwater: WalHighWatermark,
    ) -> Result<PathBuf> {
        if chunks_by_series.is_empty() {
            return Err(TsinkError::InvalidConfiguration(
                "cannot flush empty compacted segment".to_string(),
            ));
        }

        let next_segment_id = crate::engine::segment::allocate_id(&self.next_segment_id)?;
        let writer = SegmentWriter::new(&self.data_path, target_level, next_segment_id)?;
        writer.write_segment_with_wal_highwater(registry, chunks_by_series, wal_highwater)?;
        Ok(writer.layout().root.clone())
    }
}

struct SeriesInputs<'a> {
    series: &'a PersistedSeries,
    chunks: Vec<Input<'a>>,
    family: Option<crate::engine::series::SeriesValueFamily>,
}

struct Input<'a> {
    file: &'a [u8],
    entry: &'a crate::engine::index::ChunkIndexEntry,
}

fn collect_inputs(segments: &[IndexedSegment]) -> Result<BTreeMap<SeriesId, SeriesInputs<'_>>> {
    let mut grouped = BTreeMap::new();
    for segment in segments {
        // check_series_index establishes one non-empty, lane-consistent
        // chunk group for each row in the series table, in the same order.
        let groups = segment
            .chunk_index
            .entries
            .chunk_by(|a, b| a.series_id == b.series_id);
        for (series, entries) in segment.series.iter().zip(groups) {
            let input = grouped
                .entry(series.series_id)
                .or_insert_with(|| SeriesInputs {
                    series,
                    chunks: Vec::new(),
                    family: series.value_family,
                });
            if input.series.metric != series.metric
                || input.series.labels != series.labels
                || input
                    .family
                    .zip(series.value_family)
                    .is_some_and(|(a, b)| a != b)
            {
                return Err(TsinkError::DataCorruption(format!(
                    "series id {} conflicts during compaction",
                    series.series_id
                )));
            }
            input.family = input.family.or(series.value_family);
            input.chunks.extend(entries.iter().map(|entry| Input {
                file: segment.chunks_mmap.as_slice(),
                entry,
            }));
        }
    }
    Ok(grouped)
}

fn stream_merge_series_chunks<F>(
    series_id: SeriesId,
    inputs: SeriesInputs<'_>,
    point_cap: usize,
    tombstone_ranges: Option<&[TombstoneRange]>,
    retention_cutoff: Option<i64>,
    mut emit_chunk: F,
) -> Result<()>
where
    F: FnMut(Chunk) -> Result<()>,
{
    let SeriesInputs {
        mut chunks,
        mut family,
        ..
    } = inputs;
    let lane = chunks
        .first()
        .ok_or_else(|| TsinkError::DataCorruption("empty compaction input".into()))?
        .entry
        .lane;
    let point_cap = point_cap.max(1);
    chunks.sort_unstable_by_key(|input| input.entry.min_ts);
    let mut chunks = chunks.into_iter().peekable();
    let mut merge = crate::engine::merge::PointMerge::<ChunkPoint>::new();
    let mut chunk_points = Vec::with_capacity(point_cap);
    let mut variable_bytes = 0usize;

    loop {
        // Open all sources that can contain the next timestamp, and no more.
        // Once the last point of a run is emitted its decode buffer is freed.
        if let Some(chunk) = chunks.next_if(|chunk| {
            merge
                .peek()
                .is_none_or(|head| chunk.entry.min_ts <= head.ts)
        }) {
            let entry = chunk.entry;
            let payload = crate::engine::segment::chunk_payload_from_record(
                chunk.file,
                entry.chunk_offset,
                entry.chunk_len,
            )?;
            if entry.lane != lane {
                return Err(TsinkError::DataCorruption(format!(
                    "series {series_id} uses multiple value lanes"
                )));
            }
            let header = ChunkHeader {
                series_id,
                lane,
                value_family: family,
                point_count: entry.point_count,
                min_ts: entry.min_ts,
                max_ts: entry.max_ts,
                ts_codec: entry.ts_codec,
                value_codec: entry.value_codec,
            };
            let points = Encoder::decode_sorted(&header, &payload, i64::MIN..i64::MAX)?;
            if family.is_none() {
                family = Some(Encoder::infer_series_value_family(&points, lane)?);
            }
            merge.add(points);
            continue;
        }
        let Some(point) = merge.pop() else {
            break;
        };
        if tombstone_ranges.is_some_and(|ranges| timestamp_is_tombstoned(point.ts, ranges)) {
            continue;
        }
        if retention_cutoff.is_some_and(|cutoff| point.ts < cutoff) {
            continue;
        }

        variable_bytes =
            variable_bytes.saturating_add(crate::engine::encoder::variable_bytes(&point.value));
        chunk_points.push(point);
        if chunk_points.len() >= point_cap
            || variable_bytes >= crate::engine::encoder::ROLL_VARIABLE_BYTES
        {
            variable_bytes = 0;
            let points = std::mem::replace(&mut chunk_points, Vec::with_capacity(point_cap));
            emit_chunk(encode_compacted_chunk(series_id, lane, points)?)?;
        }
    }

    if !chunk_points.is_empty() {
        emit_chunk(encode_compacted_chunk(series_id, lane, chunk_points)?)?;
    }

    Ok(())
}

fn encode_compacted_chunk(
    series_id: SeriesId,
    lane: ValueLane,
    points: Vec<ChunkPoint>,
) -> Result<Chunk> {
    if points.is_empty() {
        return Err(TsinkError::DataCorruption(
            "attempted to encode empty compacted chunk".to_string(),
        ));
    }

    let encoded = Encoder::encode_chunk_points(&points, lane)?;
    let point_count = u16::try_from(points.len()).map_err(|_| {
        TsinkError::InvalidConfiguration("compacted chunk point_count exceeds u16".to_string())
    })?;

    let min_ts = points.first().map(|point| point.ts).unwrap_or(0);
    let max_ts = points.last().map(|point| point.ts).unwrap_or(min_ts);

    Ok(Chunk {
        header: ChunkHeader {
            series_id,
            lane,
            value_family: Some(Encoder::infer_series_value_family(&points, lane)?),
            point_count,
            min_ts,
            max_ts,
            ts_codec: encoded.ts_codec,
            value_codec: encoded.value_codec,
        },
        points,
        encoded_payload: encoded.payload,
    })
}
