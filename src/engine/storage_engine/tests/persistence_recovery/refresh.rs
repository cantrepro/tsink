use super::*;

fn assert_runtime_refresh_failure(err: TsinkError, segment_root: &Path, expected_detail: &str) {
    let segment_display = segment_root.display().to_string();
    match err {
        TsinkError::DataCorruption(message) => {
            assert!(
                message.contains("runtime refresh"),
                "expected runtime refresh failure context, got: {message}"
            );
            assert!(
                message.contains(&segment_display),
                "expected runtime refresh error to include segment path {segment_display}, got: {message}"
            );
            assert!(
                message.contains(expected_detail),
                "expected runtime refresh error to include detail '{expected_detail}', got: {message}"
            );
        }
        other => panic!("expected runtime refresh corruption error, got {other:?}"),
    }
}

fn assert_explicit_runtime_refresh_rejects_corrupted_added_segment(
    metric: &str,
    corrupt_file: &str,
    corrupt_file_fn: fn(&Path),
    expected_detail: &str,
) {
    use std::sync::atomic::Ordering;

    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "startup")];
    let good_root = write_startup_persisted_segment(temp_dir.path(), metric);
    let storage = open_raw_numeric_storage_from_data_path(temp_dir.path());
    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing(metric, &labels)
        .unwrap()
        .series_id;
    let corrupt_root =
        write_runtime_refresh_segment(temp_dir.path(), metric, series_id, 2, &[(3, 3.0)]);
    corrupt_file_fn(&corrupt_root.join(corrupt_file));

    storage
        .persisted
        .persisted_index_dirty
        .store(true, Ordering::SeqCst);
    let err = storage
        .sync_persisted_segments_from_disk_if_dirty()
        .unwrap_err();
    assert_runtime_refresh_failure(err, &corrupt_root, expected_detail);
    assert!(storage
        .persisted
        .persisted_index_dirty
        .load(Ordering::SeqCst));
    assert_eq!(
        storage.select(metric, &labels, 0, 10).unwrap(),
        vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)]
    );
    let persisted_roots = storage
        .persisted
        .persisted_index
        .read()
        .segments_by_root
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(persisted_roots, vec![good_root]);
}

#[test]
fn explicit_runtime_refresh_fails_when_visible_manifest_is_corrupted() {
    use std::sync::atomic::Ordering;

    let temp_dir = TempDir::new().unwrap();
    let metric = "runtime_refresh_manifest_corrupt";
    let labels = vec![Label::new("host", "startup")];
    let segment_root = write_startup_persisted_segment(temp_dir.path(), metric);
    let storage = open_raw_numeric_storage_from_data_path(temp_dir.path());

    flip_first_byte(&segment_root.join("manifest.bin"));

    storage
        .persisted
        .persisted_index_dirty
        .store(true, Ordering::SeqCst);
    let err = storage
        .sync_persisted_segments_from_disk_if_dirty()
        .unwrap_err();
    assert_runtime_refresh_failure(err, &segment_root, "manifest crc32 mismatch");
    assert!(storage
        .persisted
        .persisted_index_dirty
        .load(Ordering::SeqCst));
    assert_eq!(
        storage.select(metric, &labels, 0, 10).unwrap(),
        vec![DataPoint::new(1, 1.0), DataPoint::new(2, 2.0)]
    );
    let persisted_roots = storage
        .persisted
        .persisted_index
        .read()
        .segments_by_root
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(persisted_roots, vec![segment_root]);
}

#[test]
fn explicit_runtime_refresh_fails_when_added_chunk_index_is_corrupted() {
    assert_explicit_runtime_refresh_rejects_corrupted_added_segment(
        "runtime_refresh_index_corrupt",
        "chunk_index.bin",
        flip_first_byte,
        "manifest file hash mismatch for kind 2",
    );
}

#[test]
fn explicit_runtime_refresh_fails_when_added_chunk_payload_is_corrupted() {
    assert_explicit_runtime_refresh_rejects_corrupted_added_segment(
        "runtime_refresh_chunk_corrupt",
        "chunks.bin",
        flip_last_byte,
        "manifest file hash mismatch for kind 1",
    );
}

#[test]
fn explicit_runtime_refresh_loads_added_segment_without_decoding_chunk_payloads() {
    use std::sync::atomic::Ordering;

    let temp_dir = TempDir::new().unwrap();
    let metric = "runtime_refresh_lazy_metadata";
    let labels = vec![Label::new("host", "startup")];
    let good_root = write_startup_persisted_segment(temp_dir.path(), metric);
    let storage = open_raw_numeric_storage_from_data_path(temp_dir.path());
    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing(metric, &labels)
        .unwrap()
        .series_id;
    let added_root =
        write_runtime_refresh_segment(temp_dir.path(), metric, series_id, 2, &[(3, 3.0)]);
    replace_first_chunk_payload_with_invalid_encoded_payload(&added_root);

    storage
        .persisted
        .persisted_index_dirty
        .store(true, Ordering::SeqCst);
    storage
        .sync_persisted_segments_from_disk_if_dirty()
        .unwrap();

    assert!(!storage
        .persisted
        .persisted_index_dirty
        .load(Ordering::SeqCst));
    assert!(
        storage
            .persisted
            .persisted_index
            .read()
            .chunk_timestamp_indexes
            .values()
            .all(|index| index.get().is_none()),
        "runtime refresh should not eagerly build persisted timestamp search indexes",
    );
    let persisted_roots = storage
        .persisted
        .persisted_index
        .read()
        .segments_by_root
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(persisted_roots, vec![good_root, added_root]);
    let selected = select_metric_series_sorted(&storage, metric);
    assert_eq!(selected.len(), 1);
}
