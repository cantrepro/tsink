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

fn read_marker(path: &Path) -> Result<Option<Boundary>> {
    let mut bytes = Vec::new();
    match File::open(path) {
        Ok(file) => file.take(MARKER_LEN as u64 + 1).read_to_end(&mut bytes)?,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    parse_marker(&bytes, path).map(Some)
}

fn parse_marker(bytes: &[u8], path: &Path) -> Result<Boundary> {
    let invalid = || {
        TsinkError::DataCorruption(format!(
            "invalid WAL publish boundary or checksum at {}",
            path.display()
        ))
    };
    if bytes.len() != MARKER_LEN || !bytes.starts_with(b"TSW2") {
        return Err(invalid());
    }
    let end = bytes.len() - 4;
    if checksum32(&bytes[..end]) != read_u32_at(bytes, end)? {
        return Err(invalid());
    }
    let last = WalHighWatermark {
        segment: read_u64_at(bytes, 4)?,
        frame: read_u64_at(bytes, 12)?,
    };
    Ok(Boundary {
        last,
        first_segment: read_u64_at(bytes, 20)?,
        bytes: read_u64_at(bytes, 28)?,
        headers_crc: read_u32_at(bytes, 36)?,
    })
}

/// Validate the log namespace even when opening with logging disabled.
/// A missing committed file must never look like an empty log.
pub(in crate::engine) fn check_directory(
    dir: &Path,
    marker_required: bool,
    logging_enabled: bool,
) -> Result<()> {
    let marker = read_marker(&dir.join(WAL_PUBLISHED_HIGHWATER_FILE_NAME))?;
    if marker_required && marker.is_none() {
        return Err(TsinkError::DataCorruption(format!(
            "missing WAL commit marker in {}",
            dir.display()
        )));
    }
    if !dir.try_exists()? {
        return Ok(());
    }
    let outstanding = || {
        TsinkError::InvalidConfiguration(
            "database has an outstanding log. Open with synchronized durability \
             and close cleanly before disabling it"
                .into(),
        )
    };
    if let Some(boundary) = marker.filter(|_| !logging_enabled) {
        if boundary.bytes != 0 {
            return Err(outstanding());
        }
        if boundary != Boundary::empty(boundary.last)
            || !segment_path(dir, boundary.last.segment).is_file()
        {
            return Err(TsinkError::DataCorruption(format!(
                "missing or invalid log in {}",
                dir.display()
            )));
        }
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let segment = parse_segment_file_name(&name).is_some();
        if !entry.file_type()?.is_file()
            || !(segment
                || matches!(
                    name.as_ref(),
                    WAL_PUBLISHED_HIGHWATER_FILE_NAME | WAL_PUBLISHED_HIGHWATER_TMP_FILE_NAME
                ))
        {
            return Err(TsinkError::UnsupportedFormat(format!(
                "unexpected entry in WAL: {}",
                entry.path().display()
            )));
        }
        if !logging_enabled && segment && entry.metadata()?.len() != 0 {
            return Err(outstanding());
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
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let Some(id) = parse_segment_file_name(&entry.file_name().to_string_lossy()) else {
            continue;
        };
        if !entry.file_type()?.is_file() {
            return Err(TsinkError::DataCorruption(format!(
                "invalid WAL segment at {}",
                entry.path().display()
            )));
        }
        files.push(WalSegmentFile {
            id,
            path: entry.path(),
        });
    }
    files.sort_unstable_by_key(|file| file.id);
    Ok(files)
}

pub(super) fn create_segment(dir: &Path, id: u64) -> Result<(WalSegmentFile, File)> {
    let path = segment_path(dir, id);
    let file = OpenOptions::new()
        .create_new(true)
        .write(true)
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

// When reopening several files, also rebuild the active file's own
// boundary. The first full flush can then reclaim all the older files.
fn validate_prefix(segments: &[WalSegmentFile], marker: Boundary) -> Result<Option<Boundary>> {
    let Some(first) = segments.first() else {
        return Err(TsinkError::DataCorruption(
            "missing committed WAL segment".into(),
        ));
    };
    let mut boundary = Boundary::empty(WalHighWatermark {
        segment: first.id,
        frame: 0,
    });
    let mut suffix = None;
    let mut payload = Vec::new();
    let mut expected_segment = Some(first.id);
    for segment in segments {
        let id = segment.id;
        let corrupt = |why| wal_replay_corruption_error(id, None, why);
        if Some(id) != expected_segment {
            return Err(corrupt("missing segment in published log"));
        }
        expected_segment = id.checked_add(1);
        let mut reader = BufReader::new(File::open(&segment.path)?);
        let end = (marker.last.segment == id).then_some(marker.last);
        if marker.bytes == 0 {
            if segments.len() != 1 || end.is_none() {
                return Err(corrupt("invalid empty log boundary"));
            }
            boundary.last = marker.last;
            break;
        }
        if end.is_some() && id != first.id {
            suffix = Some(Boundary::empty(marker.last));
        }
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
            if let Some(active) = &mut suffix {
                active.add(id, frame, &header, size)?;
            }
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
    if boundary != marker {
        return Err(TsinkError::DataCorruption(
            "WAL does not match its published boundary".into(),
        ));
    }
    Ok(suffix)
}

impl FramedWal {
    #[cfg(test)]
    pub fn open(dir: impl AsRef<Path>, sync_mode: WalSyncMode) -> Result<Self> {
        Self::open_with_buffer_size(dir, sync_mode, DEFAULT_WAL_BUFFER_SIZE)
    }

    pub(in crate::engine) fn open_with_buffer_size(
        dir: impl AsRef<Path>,
        sync_mode: WalSyncMode,
        buffer_size: usize,
    ) -> Result<Self> {
        Self::open_with_options(dir, sync_mode, buffer_size, DEFAULT_WAL_SEGMENT_MAX_BYTES)
    }

    pub(in crate::engine) fn open_with_options(
        dir: impl AsRef<Path>,
        sync_mode: WalSyncMode,
        buffer_size: usize,
        segment_max_bytes: u64,
    ) -> Result<Self> {
        let dir = dir.as_ref();
        create_dir_all_synced(dir)?;
        let marker = read_marker(&dir.join(WAL_PUBLISHED_HIGHWATER_FILE_NAME))?;
        let mut files = collect_wal_segment_files(dir)?;
        // Before the first marker is durable, the writer can only have
        // created segment zero. Never promote uncommitted bytes to a log.
        if marker.is_none() {
            match files.as_slice() {
                [] => files.push(create_segment(dir, 0)?.0),
                [file] if file.id == 0 && fs::metadata(&file.path)?.len() == 0 => {}
                _ => {
                    return Err(TsinkError::DataCorruption(format!(
                        "WAL segments without a commit marker in {}",
                        dir.display()
                    )))
                }
            }
        }
        let published = marker.unwrap_or_else(|| Boundary::empty(WalHighWatermark::default()));
        let start = files.partition_point(|s| s.id < published.first_segment);
        let end = files.partition_point(|s| s.id <= published.last.segment);
        let retained = files.get(start..end).unwrap_or_default();
        let suffix = validate_prefix(retained, published)?;
        let active_bytes = suffix.unwrap_or(published).bytes;
        let active = retained
            .last()
            .ok_or_else(|| TsinkError::DataCorruption("missing active WAL segment".into()))?
            .clone();
        let mut file = OpenOptions::new().write(true).open(&active.path)?;
        if file.metadata()?.len() != active_bytes {
            file.set_len(active_bytes)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::Start(active_bytes))?;
        remove_file_if_exists(&dir.join(WAL_PUBLISHED_HIGHWATER_TMP_FILE_NAME))?;
        if marker.is_none() {
            file.sync_all()?;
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
                suffix,
                synced_suffix: suffix,
            }),
            progress: Mutex::new(Progress {
                active,
                active_bytes,
                published,
                durable: published.last,
            }),
            sync_mode,
            sync_worker: std::sync::OnceLock::new(),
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
        writer.suffix = None;
        writer.synced_suffix = None;
        *self.progress.lock() = Progress {
            active,
            active_bytes: 0,
            published,
            durable: at,
        };
        result?;
        self.remove_retired_segments(at.segment)
    }

    fn remove_retired_segments(&self, first_retained: u64) -> Result<()> {
        for segment in collect_wal_segment_files(&self.dir)? {
            if segment.id < first_retained {
                remove_file_if_exists(&segment.path)?;
                #[cfg(test)]
                crate::engine::interruption::hit("reset.unlinked");
            }
        }
        sync_dir(&self.dir)
    }

    #[cfg(test)]
    pub fn reset(&self) -> Result<()> {
        self.retire_through(self.current_highwater())
    }

    // An edit can remove the last segment carrying the old checkpoint.
    // Make the empty replay boundary durable even after a previously
    // uncertain directory sync. All writers are drained and fully flushed.
    pub(in crate::engine) fn retire_drained(&self) -> Result<()> {
        self.retire_through(self.current_published_highwater())?;
        sync_dir(&self.dir)
    }

    pub(crate) fn retire_through(&self, checkpoint: WalHighWatermark) -> Result<()> {
        let mut writer = self.writer.lock();
        let p = self.progress.lock();
        if p.published.bytes == 0 {
            return Ok(());
        }
        if p.published.last <= checkpoint {
            let segment = next_segment_id(p.active.id)?;
            drop(p);
            return self.reset_locked(&mut writer, WalHighWatermark { segment, frame: 0 });
        }

        // Writers advanced during the flush. A checkpoint inside the suffix
        // covers every preceding file, but its own file may contain new writes.
        let (Some(suffix), Some(synced)) = (writer.suffix, writer.synced_suffix) else {
            return Ok(());
        };
        debug_assert_eq!(suffix.last, p.published.last);
        debug_assert_eq!(suffix.first_segment, synced.first_segment);
        // A data sync can succeed while marker publication fails. Wait for
        // a confirmed marker covering the checkpoint before shortening it.
        if synced.last != p.durable
            || checkpoint > synced.last
            || checkpoint.segment < suffix.first_segment
        {
            return Ok(());
        }
        drop(p);

        // Preserve the existing durable position. Later periodic appends
        // stay visible in memory and join the next normal synchronization.
        publish_marker(&self.dir, synced)?;
        writer.suffix = None;
        writer.synced_suffix = None;
        self.progress.lock().published = suffix;
        // File numbers only increase. No append can touch retired files.
        drop(writer);
        self.remove_retired_segments(suffix.first_segment)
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

fn parse_segment_file_name(file_name: &str) -> Option<u64> {
    // Recovery removes files outside the published prefix. Only claim names
    // that the writer itself can generate, including the exact case and width.
    let hex = file_name
        .strip_prefix(WAL_SEGMENT_FILE_PREFIX)?
        .strip_suffix(WAL_SEGMENT_FILE_SUFFIX)?;
    if !crate::engine::fs_utils::canonical_counter(hex) {
        return None;
    }
    u64::from_str_radix(hex, 16).ok()
}

pub(super) fn segment_path(dir: &Path, segment_id: u64) -> PathBuf {
    dir.join(format!(
        "{WAL_SEGMENT_FILE_PREFIX}{segment_id:016x}{WAL_SEGMENT_FILE_SUFFIX}"
    ))
}
