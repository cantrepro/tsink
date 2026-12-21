use super::codec::{decode_samples_payload, decode_series_definition};
use super::segments::{collect_wal_segment_files, WalSegmentFile};
use super::*;

/// Streams framed writes. A WAL segment is validated in order, including
/// frames covered by a checkpoint. Only complete, published writes are applied.
pub struct WalReplayStream {
    segments: std::vec::IntoIter<WalSegmentFile>,
    replay_highwater: WalHighWatermark,
    current: Option<(u64, BufReader<File>)>,
    last_frame_highwater: WalHighWatermark,
    payload: Vec<u8>,
}

pub struct CommittedWalReplayStream {
    raw: WalReplayStream,
    pending_series_definitions: Vec<SeriesDefinitionFrame>,
    definition_bytes: usize,
    replay_after: WalHighWatermark,
    published_highwater: WalHighWatermark,
    finished: bool,
}

impl WalReplayStream {
    fn new(segments: Vec<WalSegmentFile>, replay_highwater: WalHighWatermark) -> Self {
        Self {
            segments: segments.into_iter(),
            replay_highwater,
            current: None,
            last_frame_highwater: WalHighWatermark::default(),
            payload: Vec::new(),
        }
    }

    pub fn next_frame(&mut self) -> Result<Option<ReplayFrame>> {
        loop {
            let Some((id, reader)) = self.current.as_mut() else {
                let Some(segment) = self.segments.next() else {
                    return Ok(None);
                };
                let file = File::open(&segment.path).map_err(|source| TsinkError::IoWithPath {
                    path: segment.path,
                    source,
                })?;
                self.current = Some((segment.id, BufReader::new(file)));
                continue;
            };

            let Some((frame, value, _)) = read_frame(reader, *id, &mut self.payload)? else {
                self.current = None;
                continue;
            };
            let last = self.last_frame_highwater;
            if frame == 0
                || (*id == last.segment
                    && last.frame != 0
                    && last.frame.checked_add(1) != Some(frame))
            {
                return Err(wal_replay_corruption_error(
                    *id,
                    Some(frame),
                    "invalid frame sequence",
                ));
            }
            self.last_frame_highwater = WalHighWatermark {
                segment: *id,
                frame,
            };
            if self.last_frame_highwater > self.replay_highwater {
                return Ok(Some(value));
            }
        }
    }
}

pub(super) fn read_frame(
    reader: &mut BufReader<File>,
    segment: u64,
    payload: &mut Vec<u8>,
) -> Result<Option<(u64, ReplayFrame, [u8; FRAME_HEADER_LEN])>> {
    let header = match read_header(reader)? {
        HeaderRead::Eof => return Ok(None),
        HeaderRead::Truncated => {
            return Err(wal_replay_corruption_error(
                segment,
                None,
                "truncated frame header",
            ))
        }
        HeaderRead::FrameHeader(header) => header,
    };
    let frame = parse_frame_header(&header)?
        .ok_or_else(|| wal_replay_corruption_error(segment, None, "frame with magic mismatch"))?;
    let corrupt =
        |reason: &str| wal_replay_corruption_error(segment, Some(frame.frame_seq), reason);
    if header[5..8] != [0; 3] {
        return Err(corrupt("unsupported frame flags"));
    }
    if frame.payload_len > MAX_FRAME_PAYLOAD_BYTES {
        return Err(corrupt("oversized frame payload"));
    }
    payload.clear();
    reader.take(frame.payload_len as u64).read_to_end(payload)?;
    if payload.len() != frame.payload_len {
        return Err(corrupt("truncated frame payload"));
    }
    if checksum32(payload) != frame.expected_crc32 {
        return Err(corrupt("frame with checksum mismatch"));
    }
    let value = match frame.frame_type {
        FRAME_TYPE_SERIES_DEF => {
            decode_series_definition(payload).map(ReplayFrame::SeriesDefinition)
        }
        FRAME_TYPE_SAMPLES => decode_samples_payload(payload).map(ReplayFrame::Samples),
        _ => return Err(corrupt("unknown frame type")),
    }
    .map_err(|err| corrupt(&err.to_string()))?;
    Ok(Some((frame.frame_seq, value, header)))
}

impl CommittedWalReplayStream {
    fn new(
        raw: WalReplayStream,
        replay_after: WalHighWatermark,
        published_highwater: WalHighWatermark,
    ) -> Self {
        Self {
            raw,
            pending_series_definitions: Vec::new(),
            definition_bytes: 0,
            replay_after,
            published_highwater,
            finished: false,
        }
    }

    pub fn next_write(&mut self) -> Result<Option<CommittedWalWriteFrame>> {
        if self.finished {
            return Ok(None);
        }

        loop {
            let next_frame = self.raw.next_frame()?;
            if self.raw.last_frame_highwater > self.published_highwater {
                self.pending_series_definitions.clear();
                self.finished = true;
                return Ok(None);
            }

            match next_frame {
                Some(ReplayFrame::SeriesDefinition(definition)) => {
                    self.definition_bytes =
                        self.definition_bytes.saturating_add(self.raw.payload.len());
                    if self.definition_bytes > MAX_FRAME_PAYLOAD_BYTES
                        || self.pending_series_definitions.len() >= u16::MAX as usize
                    {
                        return Err(wal_replay_corruption_error(
                            self.raw.last_frame_highwater.segment,
                            Some(self.raw.last_frame_highwater.frame),
                            "oversized transaction definition set",
                        ));
                    }
                    self.pending_series_definitions.push(definition);
                }
                Some(ReplayFrame::Samples(sample_batches)) => {
                    self.definition_bytes = 0;
                    // A historical checkpoint may point inside a batch.
                    // Consume all definitions before deciding to skip it.
                    if self.raw.last_frame_highwater <= self.replay_after {
                        self.pending_series_definitions.clear();
                        continue;
                    }
                    let committed_series_ids = sample_batches
                        .iter()
                        .map(|batch| batch.series_id)
                        .collect::<BTreeSet<_>>();
                    let series_definitions = std::mem::take(&mut self.pending_series_definitions)
                        .into_iter()
                        .filter(|definition| committed_series_ids.contains(&definition.series_id))
                        .collect();
                    return Ok(Some(CommittedWalWriteFrame {
                        series_definitions,
                        sample_batches,
                        highwater: self.raw.last_frame_highwater,
                    }));
                }
                None => {
                    self.pending_series_definitions.clear();
                    self.finished = true;
                    return Ok(None);
                }
            }
        }
    }
}

pub(super) fn wal_replay_corruption_error(
    segment_id: u64,
    frame_seq: Option<u64>,
    reason: &str,
) -> TsinkError {
    match frame_seq {
        Some(frame_seq) => TsinkError::DataCorruption(format!(
            "WAL replay corruption at segment {segment_id}, frame {frame_seq}: {reason}"
        )),
        None => TsinkError::DataCorruption(format!(
            "WAL replay corruption at segment {segment_id}: {reason}"
        )),
    }
}

pub(super) enum HeaderRead {
    Eof,
    Truncated,
    FrameHeader([u8; FRAME_HEADER_LEN]),
}

#[derive(Debug, Clone, Copy)]
pub(super) struct ParsedFrameHeader {
    pub(super) frame_type: u8,
    pub(super) frame_seq: u64,
    pub(super) payload_len: usize,
    pub(super) expected_crc32: u32,
}

pub(super) fn parse_frame_header(
    header: &[u8; FRAME_HEADER_LEN],
) -> Result<Option<ParsedFrameHeader>> {
    if header[0..4] != FRAME_MAGIC {
        return Ok(None);
    }

    Ok(Some(ParsedFrameHeader {
        frame_type: header[4],
        frame_seq: read_u64_at(header, 8)?,
        payload_len: read_u32_at(header, 16)? as usize,
        expected_crc32: read_u32_at(header, 20)?,
    }))
}

pub(super) fn read_header(reader: &mut BufReader<File>) -> Result<HeaderRead> {
    let mut header = [0u8; FRAME_HEADER_LEN];
    let mut offset = 0usize;
    while offset < FRAME_HEADER_LEN {
        match reader.read(&mut header[offset..]) {
            Ok(0) if offset == 0 => return Ok(HeaderRead::Eof),
            Ok(0) => return Ok(HeaderRead::Truncated),
            Ok(read) => {
                offset += read;
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e.into()),
        }
    }

    Ok(HeaderRead::FrameHeader(header))
}

impl FramedWal {
    pub(super) fn replay_stream_after(
        &self,
        replay_highwater: WalHighWatermark,
    ) -> Result<WalReplayStream> {
        let first = self.progress.lock().published.first_segment;
        let mut segments = collect_wal_segment_files(&self.dir)?;
        segments.retain(|s| s.id >= first);
        Ok(WalReplayStream::new(segments, replay_highwater))
    }

    pub fn replay_committed_write_stream_after(
        &self,
        replay_highwater: WalHighWatermark,
    ) -> Result<CommittedWalReplayStream> {
        Ok(CommittedWalReplayStream::new(
            self.replay_stream_after(WalHighWatermark::default())?,
            replay_highwater,
            self.current_published_highwater(),
        ))
    }
}

#[cfg(test)]
impl FramedWal {
    pub fn replay_frames(&self) -> Result<Vec<ReplayFrame>> {
        self.replay_frames_after(WalHighWatermark::default())
    }

    pub fn replay_frames_after(
        &self,
        replay_highwater: WalHighWatermark,
    ) -> Result<Vec<ReplayFrame>> {
        let mut stream = self.replay_stream_after(replay_highwater)?;
        std::iter::from_fn(|| stream.next_frame().transpose()).collect()
    }

    pub fn replay_committed_writes(&self) -> Result<Vec<CommittedWalWriteFrame>> {
        self.replay_committed_writes_after(WalHighWatermark::default())
    }

    pub fn replay_committed_writes_after(
        &self,
        replay_highwater: WalHighWatermark,
    ) -> Result<Vec<CommittedWalWriteFrame>> {
        let mut stream = self.replay_committed_write_stream_after(replay_highwater)?;
        std::iter::from_fn(|| stream.next_write().transpose()).collect()
    }

    pub fn replay_committed_series_definitions(&self) -> Result<Vec<SeriesDefinitionFrame>> {
        Ok(self
            .replay_committed_writes()?
            .into_iter()
            .flat_map(|write| write.series_definitions)
            .collect())
    }
}

#[cfg(test)]
pub(super) fn replay_from_path(
    path: &Path,
    replay_highwater: WalHighWatermark,
) -> Result<Vec<ReplayFrame>> {
    let mut stream = WalReplayStream::new(
        vec![WalSegmentFile {
            id: 0,
            path: path.to_path_buf(),
        }],
        replay_highwater,
    );
    std::iter::from_fn(|| stream.next_frame().transpose()).collect()
}
