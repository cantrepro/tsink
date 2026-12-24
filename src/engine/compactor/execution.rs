use super::*;

fn rollback_output_segments(output_segments: &[PathBuf], staged: bool) -> Result<()> {
    for root in output_segments.iter().rev() {
        if staged {
            crate::engine::segment::set::edit::discard(root)?;
        } else {
            crate::engine::segment::retire_segment(root)?;
        }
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
    pub(in crate::engine) fn stage_edit(
        &self,
        segment: &IndexedSegment,
        ranges: &TombstoneMap,
    ) -> Result<CompactionOutcome> {
        let mut writer = self.clone();
        writer.stage_only = true;
        writer.rewrite_segments(
            segment.manifest.level,
            std::slice::from_ref(segment),
            ranges,
            None,
            false,
        )
    }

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
        let mut grouped = collect_inputs(segments)?;
        if grouped.is_empty() {
            return Err(TsinkError::DataCorruption(
                "compaction input has no series".into(),
            ));
        }
        if self.stage_only {
            // The edit loaded and verified each segment and its index. Drop
            // covered chunks before building a registry or expanding values.
            grouped.retain(|id, inputs| {
                if let Some(ranges) = tombstones.get(id) {
                    inputs.chunks.retain(|chunk| {
                        !crate::engine::tombstone::interval_fully_tombstoned(
                            chunk.entry.min_ts,
                            chunk.entry.max_ts,
                            ranges,
                        )
                    });
                }
                !inputs.chunks.is_empty()
            });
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
        let mut pending_key_bytes = 0usize;
        let mut output_roots = Vec::<PathBuf>::new();
        let write_outputs_result = (|| -> Result<()> {
            for (series_id, inputs) in grouped {
                let tombstone_ranges = tombstones.get(&series_id).map(|ranges| ranges.as_slice());

                let key_bytes = crate::engine::segment::expanded_series_bytes(
                    &inputs.series.metric,
                    &inputs.series.labels,
                );
                stream_merge_series_chunks(
                    series_id,
                    inputs,
                    self.point_cap,
                    tombstone_ranges,
                    retention_cutoff,
                    |chunk| {
                        // A series contributes one key per output, even if it spans
                        // multiple chunks. Split before the key would exceed the limit.
                        let exceeds_keys = pending_key_bytes.saturating_add(key_bytes)
                            > crate::engine::segment::expanded_series_limit()
                            && !pending_chunks.contains_key(&series_id);
                        if !pending_chunks.is_empty()
                            && (pending_points >= output_segment_point_budget
                                || pending_bytes >= crate::engine::encoder::MAX_CHUNK_BYTES
                                || exceeds_keys)
                        {
                            self.flush_compacted_segments(
                                target_level,
                                &registry,
                                std::mem::take(&mut pending_chunks),
                                source_wal_highwater,
                                &mut output_roots,
                            )?;
                            pending_points = 0;
                            pending_bytes = 0;
                            pending_key_bytes = 0;
                        }
                        pending_points =
                            pending_points.saturating_add(chunk.header.point_count as usize);
                        pending_bytes = pending_bytes.saturating_add(chunk.encoded_payload.len());
                        pending_chunks
                            .entry(series_id)
                            .or_insert_with(|| {
                                pending_key_bytes = pending_key_bytes.saturating_add(key_bytes);
                                Vec::new()
                            })
                            .push(chunk.into_sealed_storage());
                        Ok(())
                    },
                )?;
            }

            if !pending_chunks.is_empty() {
                self.flush_compacted_segments(
                    target_level,
                    &registry,
                    pending_chunks,
                    source_wal_highwater,
                    &mut output_roots,
                )?;
            }

            Ok(())
        })();
        if let Err(err) = write_outputs_result {
            if let Err(rollback_err) = rollback_output_segments(&output_roots, self.stage_only) {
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
            source_roots,
            output_roots,
        })
    }

    fn flush_compacted_segments(
        &self,
        target_level: u8,
        registry: &SeriesRegistry,
        chunks_by_series: HashMap<SeriesId, Vec<Chunk>>,
        wal_highwater: WalHighWatermark,
        published: &mut Vec<PathBuf>,
    ) -> Result<()> {
        SegmentWriter::write_parts(registry, chunks_by_series, published, |_| {
            let id = crate::engine::segment::allocate_id(&self.next_segment_id)?;
            let writer = SegmentWriter::new(&self.data_path, target_level, id)?;
            Ok((
                if self.stage_only {
                    writer.stage_only()
                } else {
                    writer
                },
                wal_highwater,
            ))
        })
    }
}

struct SeriesInputs<'a> {
    series: &'a PersistedSeries,
    chunks: Vec<Input<'a>>,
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
                });
            if input.series != series {
                return Err(TsinkError::DataCorruption(format!(
                    "series id {} conflicts during compaction",
                    series.series_id
                )));
            }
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
    let SeriesInputs { mut chunks, series } = inputs;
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
                value_family: Some(series.value_family),
                point_count: entry.point_count,
                min_ts: entry.min_ts,
                max_ts: entry.max_ts,
                ts_codec: entry.ts_codec,
                value_codec: entry.value_codec,
            };
            let points: Vec<_> =
                Encoder::decode_sorted(&header, &payload, i64::MIN..i64::MAX)?.collect();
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

pub(in crate::engine) fn encode_compacted_chunk(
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
