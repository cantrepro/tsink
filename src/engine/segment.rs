mod format;
mod loader;
mod postings;
pub(in crate::engine) mod set;
#[cfg(test)]
mod tests;
mod types;
mod validation;
mod writer;

pub use crate::engine::durability::WalHighWatermark;

pub(in crate::engine) use self::loader::merge_persisted_series;
#[cfg(test)]
pub(crate) use self::loader::{
    collect_expired_segment_dirs, load_segment_index_with_series, load_segment_indexes,
    load_segment_series_metadata, load_segments, load_segments_for_level,
    read_segment_manifest_fingerprint, verify_segment_fingerprint,
};
pub(crate) use self::loader::{list_segment_dirs, load_segment_index, read_segment_manifest};
pub(crate) use self::postings::SegmentPostingsIndex;
#[cfg(test)]
pub use self::types::LoadedSegment;
pub use self::types::{
    IndexedSegment, LoadedSegmentIndexes, PersistedSeries, SegmentLayout, SegmentManifest,
};
pub use self::writer::SegmentWriter;
pub(super) use self::writer::{check_segment_files, retire_segment};

// Each distinct series contributes its full key even when strings are interned.
pub(super) fn expanded_series_bytes(metric: &str, labels: &[crate::Label]) -> usize {
    labels.iter().fold(metric.len(), |bytes, label| {
        bytes
            .saturating_add(label.name.len())
            .saturating_add(label.value.len())
    })
}

pub(super) fn expanded_series_limit() -> usize {
    #[cfg(test)]
    if let Some(limit) = TEST_SERIES_LIMIT.get() {
        return limit;
    }
    super::binio::MAX_METADATA_FILE_BYTES
}

// Exercise multiple outputs in normal CI without allocating 512 MiB.
// The override is isolated to the test thread and never affects the reader.
#[cfg(test)]
thread_local! {
    static TEST_SERIES_LIMIT: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(super) fn with_series_limit<T>(limit: usize, run: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            TEST_SERIES_LIMIT.set(None);
        }
    }
    assert!(TEST_SERIES_LIMIT.replace(Some(limit)).is_none());
    let _reset = Reset;
    run()
}

pub(crate) fn segment_location(root: &std::path::Path) -> crate::Result<(u8, u64)> {
    parse_location(root, "seg-")
}

fn parse_location(root: &std::path::Path, prefix: &str) -> crate::Result<(u8, u64)> {
    let invalid =
        || crate::TsinkError::DataCorruption(format!("invalid segment path {}", root.display()));
    let level = match root
        .parent()
        .and_then(|p| p.file_name())
        .and_then(|n| n.to_str())
    {
        Some("L0") => 0,
        Some("L1") => 1,
        Some("L2") => 2,
        _ => return Err(invalid()),
    };
    let name = root
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(invalid)?;
    let hex = name.strip_prefix(prefix).ok_or_else(invalid)?;
    let id = u64::from_str_radix(hex, 16).map_err(|_| invalid())?;
    if name != format!("{prefix}{id:016x}")
        || !root
            .parent()
            .and_then(|p| p.parent())
            .is_some_and(|p| p.ends_with("segments"))
    {
        return Err(invalid());
    }
    Ok((level, id))
}

pub(crate) use self::format::{chunk_payload_for_read, chunk_payload_from_record};
#[cfg(test)]
pub(in crate::engine) use self::format::{
    decompress_chunk_payload_zstd, encode_chunk_payload_for_storage, CHUNK_FLAG_PAYLOAD_ZSTD,
};

pub(crate) use self::loader::{
    load_segment_indexes_from_dirs_strict_with_series, restore_missing_indexes,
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
