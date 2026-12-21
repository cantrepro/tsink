mod format;
mod loader;
mod postings;
#[cfg(test)]
mod tests;
mod types;
mod validation;
mod writer;

pub use crate::engine::durability::WalHighWatermark;

#[cfg(test)]
pub(crate) use self::loader::{
    collect_expired_segment_dirs, load_segment_index_with_series, load_segment_indexes,
    load_segments,
};
pub(crate) use self::loader::{
    list_segment_dirs, load_segment, load_segment_index, read_segment_manifest,
};
pub(crate) use self::postings::SegmentPostingsIndex;
pub use self::types::{
    IndexedSegment, LoadedSegment, LoadedSegmentIndexes, PersistedSeries, SegmentLayout,
    SegmentManifest,
};
pub use self::writer::SegmentWriter;

pub(crate) use self::format::chunk_payload_from_record;
#[cfg(test)]
pub(crate) use self::format::CHUNK_FLAG_PAYLOAD_ZSTD;

pub(crate) use self::loader::{
    load_segment_indexes_from_dirs_strict_with_series, load_segment_series_metadata,
    load_segments_for_level, read_segment_manifest_fingerprint, verify_segment_fingerprint,
};
pub(crate) use self::validation::{
    is_not_found_error, runtime_refresh_disappearance_error, segment_validation_error,
    segment_validation_error_message, SegmentValidationContext,
};

/// Flush, compaction and retention share this counter. Never wrap to a live ID.
pub(crate) fn allocate_id(counter: &std::sync::atomic::AtomicU64) -> crate::Result<u64> {
    use std::sync::atomic::Ordering;
    let mut id = counter.load(Ordering::Relaxed);
    loop {
        let next = id.checked_add(1).ok_or_else(|| {
            crate::TsinkError::InvalidConfiguration("segment ID exhausted".into())
        })?;
        match counter.compare_exchange_weak(id, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return Ok(id),
            Err(actual) => id = actual,
        }
    }
}
