//! Durable log boundaries and recovery. No truncation happens until the
//! complete published prefix has been validated, including earlier segments.

use super::replay::{read_frame, wal_replay_corruption_error};
use super::*;
use crate::engine::fs_utils::{create_dir_all_synced, remove_file_if_exists, rename_tmp, sync_dir};

#[derive(Debug, Clone)]
pub(super) struct WalSegmentFile {
    pub(super) id: u64,
    pub(super) path: PathBuf,
}

const MARKER_LEN: usize = 44;

enum Marker {
    Legacy(WalHighWatermark),
    Current(Boundary),
}

impl Marker {
    fn last(&self) -> WalHighWatermark {
        match self {
            Self::Legacy(last) => *last,
            Self::Current(boundary) => boundary.last,
        }
    }
}

fn read_marker(path: &Path) -> Result<Option<Marker>> {
    let mut bytes = Vec::new();
    match File::open(path) {
        Ok(file) => file.take(MARKER_LEN as u64 + 1).read_to_end(&mut bytes)?,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let invalid = || {
        TsinkError::DataCorruption(format!(
            "invalid WAL publish boundary or checksum at {}",
            path.display()
        ))
    };
    if !matches!(bytes.len(), 24 | MARKER_LEN) {
        return Err(invalid());
    }
    let end = bytes.len() - 4;
    if checksum32(&bytes[..end]) != read_u32_at(&bytes, end)? {
        return Err(invalid());
    }
    let last = WalHighWatermark {
        segment: read_u64_at(&bytes, 4)?,
        frame: read_u64_at(&bytes, 12)?,
    };
    match (&bytes[..4], bytes.len()) {
        (b"TSHW", 24) => Ok(Some(Marker::Legacy(last))),
        (b"TSW2", MARKER_LEN) => Ok(Some(Marker::Current(Boundary {
            last,
            first_segment: read_u64_at(&bytes, 20)?,
            bytes: read_u64_at(&bytes, 28)?,
            headers_crc: read_u32_at(&bytes, 36)?,
        }))),
        _ => Err(invalid()),
    }
}

pub(in crate::engine) fn read_published_highwater(path: &Path) -> Result<Option<WalHighWatermark>> {
    Ok(read_marker(path)?.map(|m| m.last()))
}

pub(in crate::engine) fn reject_unidentified_current_log(dir: &Path) -> Result<()> {
    if matches!(
        read_marker(&dir.join(WAL_PUBLISHED_HIGHWATER_FILE_NAME))?,
        Some(Marker::Current(_))
    ) {
        return Err(TsinkError::DataCorruption(format!(
            "missing database identity for current log {}",
            dir.display()
        )));
    }
    Ok(())
}

/// Disabling logging must not mask the loss of the last committed file.
/// File sizes alone cannot establish this when a segment is missing.
pub(in crate::engine) fn require_empty_log(dir: &Path) -> Result<()> {
    if let Some(Marker::Current(boundary)) =
        read_marker(&dir.join(WAL_PUBLISHED_HIGHWATER_FILE_NAME))?
    {
        if boundary.bytes != 0 {
            return Err(TsinkError::InvalidConfiguration("database has a committed log. Open with synchronized durability and close cleanly before disabling it".into()));
        }
        let files = collect_wal_segment_files(dir)?;
        if boundary != Boundary::empty(boundary.last)
            || !files.iter().any(|f| f.id == boundary.last.segment)
        {
            return Err(TsinkError::DataCorruption(format!(
                "missing or invalid current log in {}",
                dir.display()
            )));
        }
    }
    Ok(())
}

pub(super) fn publish_marker(dir: &Path, boundary: Boundary) -> Result<()> {
    let path = dir.join(WAL_PUBLISHED_HIGHWATER_FILE_NAME);
    let tmp = dir.join(WAL_PUBLISHED_HIGHWATER_TMP_FILE_NAME);
    let mut bytes = Vec::with_capacity(MARKER_LEN);
    bytes.extend_from_slice(b"TSW2");
    append_u64(&mut bytes, boundary.last.segment);
    append_u64(&mut bytes, boundary.last.frame);
    append_u64(&mut bytes, boundary.first_segment);
    append_u64(&mut bytes, boundary.bytes);
    append_u32(&mut bytes, boundary.headers_crc);
    let crc = checksum32(&bytes);
    append_u32(&mut bytes, crc);

    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)
        .map_err(|source| TsinkError::IoWithPath {
            path: tmp.clone(),
            source,
        })?;
    let result = (|| -> Result<()> {
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        #[cfg(test)]
        crate::engine::interruption::hit("wal.marker_synced");
        rename_tmp(&tmp, &path)?;
        #[cfg(test)]
        crate::engine::interruption::hit("wal.marker_renamed");
        Ok(())
    })();
    if let Err(err) = result {
        let _ = remove_file_if_exists(&tmp);
        return Err(err);
    }
    // From this point onward the marker may be permanent. Never truncate
    // bytes it references or turn this error into a successful acknowledgement.
    sync_dir(dir).map_err(|source| TsinkError::CommitUncertain {
        path,
        source: Box::new(source),
    })
}

pub(super) fn collect_wal_segment_files(dir: &Path) -> Result<Vec<WalSegmentFile>> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let id = if name == WAL_FILE_NAME {
            0
        } else if let Some(id) = parse_segment_file_name(&name) {
            id
        } else {
            continue;
        };
        if !entry.file_type()?.is_file()
            || files
                .insert(
                    id,
                    WalSegmentFile {
                        id,
                        path: entry.path(),
                    },
                )
                .is_some()
        {
            return Err(TsinkError::DataCorruption(format!(
                "invalid or duplicate WAL segment {id} in {}",
                dir.display()
            )));
        }
    }
    Ok(files.into_values().collect())
}

pub(super) fn create_segment(dir: &Path, id: u64) -> Result<(WalSegmentFile, File)> {
    let path = segment_path(dir, id);
    let file = OpenOptions::new()
        .create_new(true)
        .append(true)
        .open(&path)
        .map_err(|source| TsinkError::IoWithPath {
            path: path.clone(),
            source,
        })?;
    if let Err(err) = file
        .sync_all()
        .map_err(TsinkError::from)
        .and_then(|_| sync_dir(dir))
    {
        drop(file);
        let _ = remove_file_if_exists(&path);
        return Err(err);
    }
    Ok((WalSegmentFile { id, path }, file))
}

fn validate_prefix(
    segments: &[WalSegmentFile],
    marker: Option<&Marker>,
    checkpoint: WalHighWatermark,
) -> Result<(Boundary, u64)> {
    let Some(first) = segments.first() else {
        return Err(TsinkError::DataCorruption(
            "missing committed WAL segment".into(),
        ));
    };
    let mut boundary = Boundary::empty(WalHighWatermark {
        segment: first.id,
        frame: 0,
    });
    let mut payload = Vec::new();
    let mut active_len = 0;
    let last = marker.map(Marker::last);
    let mut expected_segment = Some(first.id);
    for segment in segments {
        let id = segment.id;
        let corrupt = |why| wal_replay_corruption_error(id, None, why);
        if Some(id) != expected_segment {
            return Err(corrupt("missing segment in published log"));
        }
        expected_segment = id.checked_add(1);
        let mut reader = BufReader::new(File::open(&segment.path)?);
        let end = last.filter(|hw| hw.segment == id);
        let empty = match marker {
            Some(Marker::Current(b)) => b.bytes == 0,
            // 0.10.2 truncated its sole remaining file at checkpoint without
            // updating the marker. Accept only with independent segment evidence.
            Some(Marker::Legacy(hw)) => {
                segments.len() == 1 && checkpoint >= *hw && reader.get_ref().metadata()?.len() == 0
            }
            None => false,
        };
        if empty {
            if let Some(hw) = end {
                boundary.last = hw;
                continue;
            }
        }
        active_len = 0;
        let mut seq = 0_u64;
        while end.is_none_or(|hw| hw.frame > seq) {
            let Some((frame, _, header)) = read_frame(&mut reader, id, &mut payload)? else {
                break;
            };
            if frame == 0
                || (seq != 0 && seq.checked_add(1) != Some(frame))
                || (seq == 0 && id != first.id && frame != 1)
            {
                return Err(wal_replay_corruption_error(
                    id,
                    Some(frame),
                    "invalid frame sequence",
                ));
            }
            let size = FramedWal::frame_size_bytes_for_payload_len(payload.len());
            boundary.add(id, frame, &header, size)?;
            active_len += size;
            seq = frame;
        }
        if end.is_some_and(|hw| hw.frame != seq) {
            return Err(corrupt(
                "log ends before the committed frame or skips its sequence",
            ));
        }
        if seq == 0 && segments.len() > 1 {
            return Err(corrupt("empty segment in published log"));
        }
    }
    if last.is_some_and(|hw| hw != boundary.last)
        || matches!(marker, Some(Marker::Current(b)) if b != &boundary)
    {
        return Err(TsinkError::DataCorruption(
            "WAL does not match its published boundary".into(),
        ));
    }
    Ok((boundary, active_len))
}

impl FramedWal {
    #[cfg(test)]
    pub fn open(dir: impl AsRef<Path>, sync_mode: WalSyncMode) -> Result<Self> {
        Self::open_with_buffer_size(dir, sync_mode, DEFAULT_WAL_BUFFER_SIZE)
    }

    #[cfg(test)]
    pub fn open_with_buffer_size(
        dir: impl AsRef<Path>,
        sync_mode: WalSyncMode,
        buffer_size: usize,
    ) -> Result<Self> {
        Self::open_with_options(dir, sync_mode, buffer_size, DEFAULT_WAL_SEGMENT_MAX_BYTES)
    }

    #[cfg(test)]
    pub(crate) fn open_with_options(
        dir: impl AsRef<Path>,
        sync_mode: WalSyncMode,
        buffer_size: usize,
        segment_max_bytes: u64,
    ) -> Result<Self> {
        Self::open_log(
            dir.as_ref(),
            sync_mode,
            buffer_size,
            segment_max_bytes,
            WalHighWatermark::default(),
        )
    }

    pub(in crate::engine) fn open_database_log(
        dir: &Path,
        sync_mode: WalSyncMode,
        buffer_size: usize,
        checkpoint: WalHighWatermark,
    ) -> Result<Self> {
        Self::open_log(
            dir,
            sync_mode,
            buffer_size,
            DEFAULT_WAL_SEGMENT_MAX_BYTES,
            checkpoint,
        )
    }

    fn open_log(
        dir: &Path,
        sync_mode: WalSyncMode,
        buffer_size: usize,
        segment_max_bytes: u64,
        checkpoint: WalHighWatermark,
    ) -> Result<Self> {
        create_dir_all_synced(dir)?;
        let marker = read_marker(&dir.join(WAL_PUBLISHED_HIGHWATER_FILE_NAME))?;
        let mut files = collect_wal_segment_files(dir)?;
        if files.is_empty() && marker.is_none() {
            files.push(create_segment(dir, 0)?.0);
        }
        let first = match &marker {
            Some(Marker::Current(b)) => b.first_segment,
            _ => 0,
        };
        let through = marker.as_ref().map_or(u64::MAX, |m| m.last().segment);
        let start = files.partition_point(|s| s.id < first);
        let end = files.partition_point(|s| s.id <= through);
        let retained = files.get(start..end).unwrap_or_default();
        let (published, active_bytes) = validate_prefix(retained, marker.as_ref(), checkpoint)?;
        let active = retained
            .last()
            .ok_or_else(|| TsinkError::DataCorruption("missing active WAL segment".into()))?
            .clone();
        let file = OpenOptions::new().append(true).open(&active.path)?;
        if file.metadata()?.len() != active_bytes {
            file.set_len(active_bytes)?;
            file.sync_all()?;
        }
        remove_file_if_exists(&dir.join(WAL_PUBLISHED_HIGHWATER_TMP_FILE_NAME))?;
        if !matches!(marker, Some(Marker::Current(_))) {
            // Upgrade only a verified prefix. A crash here leaves either
            // format pointing at the identical logical writes.
            for segment in retained {
                OpenOptions::new()
                    .append(true)
                    .open(&segment.path)?
                    .sync_all()?;
            }
            publish_marker(dir, published)?;
        }
        // A previous process may have died after rename and before syncing.
        // Confirm the installed marker before deleting any retired file.
        sync_dir(dir)?;
        // The marker proves that earlier files were retired and later files
        // belong to an interrupted rotation. Never replay either group.
        for segment in files[..start].iter().chain(&files[end..]) {
            remove_file_if_exists(&segment.path)?;
        }
        sync_dir(dir)?;
        Ok(Self {
            dir: dir.to_owned(),
            writer: Mutex::new(Writer {
                file: Some(BufWriter::with_capacity(buffer_size.max(1), file)),
                last_sync: Instant::now(),
            }),
            progress: Mutex::new(Progress {
                active,
                active_bytes,
                published,
                durable: published.last,
            }),
            sync_mode,
            segment_max_bytes: segment_max_bytes.max(1),
            #[cfg(test)]
            append_sync_hook: Mutex::new(None),
        })
    }

    pub fn path(&self) -> PathBuf {
        self.progress.lock().active.path.clone()
    }

    // The shutdown barrier excludes active appends and syncs. Drop the
    // descriptor before unlocking the directory even if a closed clone lives on.
    pub(in crate::engine) fn close_writer(&self) {
        self.writer.lock().file.take();
    }

    pub fn total_size_bytes(&self) -> u64 {
        self.progress.lock().published.bytes
    }

    #[cfg(test)]
    pub fn active_segment(&self) -> u64 {
        self.progress.lock().active.id
    }

    #[cfg(test)]
    pub fn active_segment_size_bytes(&self) -> u64 {
        self.progress.lock().active_bytes
    }

    #[cfg(test)]
    pub fn segment_count(&self) -> u64 {
        let p = self.progress.lock();
        p.active
            .id
            .saturating_sub(p.published.first_segment)
            .saturating_add(1)
    }

    // Install an empty boundary before reclaiming any old bytes. The writer
    // remains locked until cleanup completes so retirement cannot race append.
    fn reset_locked(&self, writer: &mut Writer, at: WalHighWatermark) -> Result<()> {
        let capacity = writer.file()?.capacity();
        let (active, file) = create_segment(&self.dir, at.segment)?;
        let published = Boundary::empty(at);
        #[cfg(test)]
        crate::engine::interruption::hit("reset.created");
        let result = publish_marker(&self.dir, published);
        #[cfg(test)]
        crate::engine::interruption::hit("reset.marker");
        if let Err(err) = &result {
            if !matches!(err, TsinkError::CommitUncertain { .. }) {
                drop(file);
                remove_file_if_exists(&active.path)?;
                return result;
            }
        }
        writer.file = Some(BufWriter::with_capacity(capacity, file));
        writer.last_sync = Instant::now();
        *self.progress.lock() = Progress {
            active,
            active_bytes: 0,
            published,
            durable: at,
        };
        result?;
        for segment in collect_wal_segment_files(&self.dir)? {
            if segment.id < at.segment {
                remove_file_if_exists(&segment.path)?;
                #[cfg(test)]
                crate::engine::interruption::hit("reset.unlinked");
            }
        }
        sync_dir(&self.dir)
    }

    #[cfg(test)]
    pub fn reset(&self) -> Result<()> {
        self.reset_if_current_highwater_at_most(self.current_highwater())?;
        Ok(())
    }

    pub(crate) fn reset_if_current_highwater_at_most(
        &self,
        max_highwater: WalHighWatermark,
    ) -> Result<bool> {
        let mut writer = self.writer.lock();
        let p = self.progress.lock();
        if p.published.bytes == 0 || p.published.last > max_highwater {
            return Ok(false);
        }
        let segment = next_segment_id(p.active.id)?;
        drop(p);
        self.reset_locked(&mut writer, WalHighWatermark { segment, frame: 0 })?;
        Ok(true)
    }

    pub fn ensure_min_highwater(&self, min: WalHighWatermark) -> Result<()> {
        let mut writer = self.writer.lock();
        let p = self.progress.lock();
        if p.published.last >= min {
            return Ok(());
        }
        if p.published.bytes != 0 {
            return Err(TsinkError::DataCorruption(
                "nonempty WAL ends before the database checkpoint".into(),
            ));
        }
        let segment = next_segment_id(p.active.id)?.max(min.segment);
        drop(p);
        self.reset_locked(
            &mut writer,
            WalHighWatermark {
                segment,
                frame: min.frame,
            },
        )
    }
}

pub(super) fn next_segment_id(current: u64) -> Result<u64> {
    current.checked_add(1).ok_or_else(|| TsinkError::Wal {
        operation: "rotate".into(),
        details: "WAL segment IDs exhausted".into(),
    })
}

pub(in crate::engine) fn parse_segment_file_name(file_name: &str) -> Option<u64> {
    if !file_name.starts_with(WAL_SEGMENT_FILE_PREFIX)
        || !file_name.ends_with(WAL_SEGMENT_FILE_SUFFIX)
    {
        return None;
    }

    let hex_start = WAL_SEGMENT_FILE_PREFIX.len();
    let hex_end = file_name
        .len()
        .saturating_sub(WAL_SEGMENT_FILE_SUFFIX.len());
    if hex_end <= hex_start {
        return None;
    }

    let hex = &file_name[hex_start..hex_end];
    if hex.len() != 16 {
        return None;
    }

    u64::from_str_radix(hex, 16).ok()
}

pub(super) fn segment_path(dir: &Path, segment_id: u64) -> PathBuf {
    dir.join(format!(
        "{WAL_SEGMENT_FILE_PREFIX}{segment_id:016x}{WAL_SEGMENT_FILE_SUFFIX}"
    ))
}
