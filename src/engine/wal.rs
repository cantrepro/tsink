use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Mutex, MutexGuard};
use tracing::warn;

use crate::engine::binio::{
    append_i64, append_u16, append_u32, append_u64, append_u8, checksum32, read_bytes, read_i64,
    read_u16, read_u32, read_u32_at, read_u64, read_u64_at, read_u8, write_u32_at, write_u64_at,
};
use crate::engine::chunk::{ChunkPoint, TimestampCodecId, ValueCodecId, ValueLane};
use crate::engine::encoder::{EncodablePoint, Encoder};
use crate::engine::segment::WalHighWatermark;
use crate::engine::series::SeriesId;
use crate::{Label, Result, TsinkError};

mod codec;
mod logical;
mod replay;
mod segments;
pub(in crate::engine) use segments::check_directory;
#[cfg(test)]
mod tests;

#[cfg(test)]
use codec::encode_series_definition;
pub(in crate::engine) use logical::LogicalWalWrite;
#[cfg(test)]
use replay::replay_from_path;
#[cfg(test)]
use segments::collect_wal_segment_files;

const WAL_SEGMENT_FILE_PREFIX: &str = "wal-";
const WAL_SEGMENT_FILE_SUFFIX: &str = ".log";
const WAL_PUBLISHED_HIGHWATER_FILE_NAME: &str = "wal.published";
const WAL_PUBLISHED_HIGHWATER_TMP_FILE_NAME: &str = "wal.published.tmp";
#[cfg(test)]
const DEFAULT_WAL_BUFFER_SIZE: usize = 4096;
const DEFAULT_WAL_SEGMENT_MAX_BYTES: u64 = 64 * 1024 * 1024;
const FRAME_MAGIC: [u8; 4] = *b"TSFR";
const FRAME_HEADER_LEN: usize = 24;
const MAX_FRAME_PAYLOAD_BYTES: usize = crate::validation::MAX_WRITE_BYTES;

const FRAME_TYPE_SERIES_DEF: u8 = 1;
const FRAME_TYPE_SAMPLES: u8 = 2;

/// Synchronization policy for an enabled write-ahead log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WalSyncMode {
    PerAppend,
    Periodic(Duration),
}

#[cfg(test)]
type WalAppendSyncHook = dyn Fn() -> Result<()> + Send + Sync + 'static;

#[derive(Debug, Clone)]
pub struct SeriesDefinitionFrame {
    pub series_id: SeriesId,
    pub metric: String,
    pub labels: Vec<Label>,
}

#[derive(Debug, Clone)]
pub struct SamplesBatchFrame {
    pub series_id: SeriesId,
    pub lane: ValueLane,
    pub ts_codec: TimestampCodecId,
    pub value_codec: ValueCodecId,
    pub point_count: u16,
    pub base_ts: i64,
    pub ts_payload: Vec<u8>,
    pub value_payload: Vec<u8>,
}

impl SamplesBatchFrame {
    pub(in crate::engine) fn from_points<P: EncodablePoint>(
        series_id: SeriesId,
        lane: ValueLane,
        points: &[P],
    ) -> Result<Self> {
        let encoded = Encoder::encode_columns(points, lane)?;
        Ok(Self {
            series_id,
            lane,
            ts_codec: encoded.ts_codec,
            value_codec: encoded.value_codec,
            point_count: points.len() as u16,
            base_ts: points[0].ts(),
            ts_payload: encoded.ts_payload,
            value_payload: encoded.value_payload,
        })
    }

    pub fn decode_points(&self) -> Result<Vec<ChunkPoint>> {
        let points = Encoder::decode_columns(
            self.lane,
            self.ts_codec,
            self.value_codec,
            self.point_count as usize,
            &self.ts_payload,
            &self.value_payload,
        )?;
        if points.iter().any(|p| matches!(p.ts, i64::MIN | i64::MAX)) {
            return Err(TsinkError::DataCorruption(
                "reserved timestamp in WAL".into(),
            ));
        }
        if points.first().map(|point| point.ts) != Some(self.base_ts) {
            return Err(TsinkError::DataCorruption(
                "WAL batch base_ts does not match decoded timestamps".to_string(),
            ));
        }

        Ok(points)
    }
}

#[derive(Debug, Clone)]
pub enum ReplayFrame {
    SeriesDefinition(SeriesDefinitionFrame),
    Samples(Vec<SamplesBatchFrame>),
}

#[derive(Debug, Clone)]
pub struct CommittedWalWriteFrame {
    pub series_definitions: Vec<SeriesDefinitionFrame>,
    pub sample_batches: Vec<SamplesBatchFrame>,
    pub highwater: WalHighWatermark,
}

// The writer lock serializes append, commit, sync and retirement. Sampling
// progress never requires waiting for a filesystem operation. Always take the
// writer first if both locks are needed. A failed rollback disables the writer.
pub struct FramedWal {
    dir: PathBuf,
    writer: Mutex<Writer>,
    progress: Mutex<Progress>,
    sync_mode: WalSyncMode,
    sync_worker: std::sync::OnceLock<std::thread::Thread>,
    segment_max_bytes: u64,
    #[cfg(test)]
    append_sync_hook: Mutex<Option<Arc<WalAppendSyncHook>>>,
}

struct Writer {
    // Windows append-only handles cannot truncate a rejected tail. The writer
    // mutex lets us keep a writable file positioned at the next frame instead.
    file: Option<BufWriter<File>>,
    last_sync: Instant,
    // A second checksum starting at a rotation lets a flush retire older
    // files without rescanning the log or blocking appends during the flush.
    suffix: Option<Boundary>,
    // Periodic appends can extend the visible range past the last data sync.
    synced_suffix: Option<Boundary>,
}

impl Writer {
    fn file(&mut self) -> Result<&mut BufWriter<File>> {
        self.file.as_mut().ok_or_else(|| TsinkError::Wal {
            operation: "access writer".into(),
            details: "previous rollback failed, close and reopen the database".into(),
        })
    }
}

struct Progress {
    active: segments::WalSegmentFile,
    active_bytes: u64,
    published: Boundary,
    durable: WalHighWatermark,
}

/// A contiguous range of retained WAL files. Each header includes a
/// CRC of its payload. Chaining the headers also covers their type and sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Boundary {
    first_segment: u64,
    last: WalHighWatermark,
    bytes: u64,
    headers_crc: u32,
}

impl Boundary {
    fn empty(at: WalHighWatermark) -> Self {
        Self {
            first_segment: at.segment,
            last: at,
            bytes: 0,
            headers_crc: 0,
        }
    }

    fn add(&mut self, segment: u64, frame: u64, header: &[u8], size: u64) -> Result<()> {
        self.bytes = self
            .bytes
            .checked_add(size)
            .ok_or_else(|| TsinkError::DataCorruption("WAL length overflow".into()))?;
        let mut hash = crc32fast::Hasher::new_with_initial(self.headers_crc);
        hash.update(header);
        self.headers_crc = hash.finalize();
        self.last = WalHighWatermark { segment, frame };
        Ok(())
    }
}

#[cfg(test)]
impl FramedWal {
    pub(in crate::engine) fn rotate_each_batch(&mut self) {
        self.segment_max_bytes = 1;
    }
}
