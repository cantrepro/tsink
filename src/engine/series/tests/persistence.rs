use tempfile::TempDir;

use super::super::{LoadedSeriesRegistry, SeriesRegistry};
use crate::Label;

#[test]
fn persisted_registry_index_uses_zstd_when_it_shrinks() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir.path().join("series_index.bin");
    let registry = SeriesRegistry::new();

    for series_idx in 0..512u64 {
        registry
            .resolve_or_insert(
                "cpu",
                &[
                    Label::new("tenant", format!("t{}", series_idx % 32)),
                    Label::new("host", format!("h{}", series_idx % 128)),
                    Label::new("series", format!("s{series_idx}")),
                ],
            )
            .unwrap();
    }

    registry.persist_to_path(&path).unwrap();
    let bytes = std::fs::read(&path).unwrap();
    let flags = u16::from_le_bytes([bytes[6], bytes[7]]);
    assert_ne!(
        flags & crate::engine::binio::FILE_FLAG_ZSTD_BODY,
        0,
        "registry snapshot should be compressed when it materially shrinks"
    );

    let loaded = SeriesRegistry::load_from_path(&path).unwrap();
    assert_eq!(loaded.series_count(), registry.series_count());
    assert_eq!(
        loaded.metric_dictionary_len(),
        registry.metric_dictionary_len()
    );
    assert_eq!(
        loaded.label_name_dictionary_len(),
        registry.label_name_dictionary_len()
    );
    assert_eq!(
        loaded.label_value_dictionary_len(),
        registry.label_value_dictionary_len()
    );
}

#[test]
fn persist_to_path_returns_error_when_parent_sync_fails() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir.path().join("series_index.bin");
    let registry = SeriesRegistry::new();
    registry
        .resolve_or_insert("cpu", &[Label::new("host", "a")])
        .unwrap();

    let _guard = crate::engine::fs_utils::fail_directory_sync_once(
        path.parent().unwrap().to_path_buf(),
        "injected parent directory sync failure",
    );
    let err = registry
        .persist_to_path(&path)
        .expect_err("parent directory sync failure must be surfaced");
    assert!(
        err.to_string()
            .contains("injected parent directory sync failure"),
        "unexpected error: {err:?}"
    );

    assert!(
        path.exists(),
        "persisted file should remain available for retry"
    );
    let loaded = SeriesRegistry::load_from_path(&path).unwrap();
    assert_eq!(loaded.series_count(), 1);
}

#[test]
fn merge_from_imports_incremental_series_without_rebinding_ids() {
    let base = SeriesRegistry::new();
    base.resolve_or_insert("cpu", &[Label::new("host", "a")])
        .unwrap();

    let delta = SeriesRegistry::new();
    delta
        .register_series_with_id(42, "cpu", &[Label::new("host", "b")])
        .unwrap();

    let created = base.merge_from(&delta).unwrap();
    assert_eq!(created, 1);
    assert_eq!(
        base.resolve_existing("cpu", &[Label::new("host", "b")])
            .unwrap()
            .series_id,
        42
    );
}

#[test]
fn load_persisted_state_merges_checkpoint_and_delta() {
    let temp_dir = TempDir::new().unwrap();
    let snapshot_path = temp_dir.path().join("series_index.bin");

    let full = SeriesRegistry::new();
    let base = full
        .resolve_or_insert("cpu", &[Label::new("host", "a")])
        .unwrap()
        .series_id;
    let delta = full
        .resolve_or_insert("cpu", &[Label::new("host", "b")])
        .unwrap()
        .series_id;

    let checkpoint = full.series_subset([base]).unwrap();
    let incremental = full.series_subset([delta]).unwrap();
    checkpoint.persist_to_path(&snapshot_path).unwrap();
    incremental
        .persist_incremental_to_snapshot_path(&snapshot_path)
        .unwrap();

    let LoadedSeriesRegistry {
        registry,
        delta_series_count,
    } = SeriesRegistry::load_persisted_state(&snapshot_path)
        .unwrap()
        .expect("checkpoint and delta should load");

    assert_eq!(delta_series_count, 1);
    assert_eq!(registry.series_count(), 2);
    assert!(registry
        .resolve_existing("cpu", &[Label::new("host", "a")])
        .is_some());
    assert!(registry
        .resolve_existing("cpu", &[Label::new("host", "b")])
        .is_some());
}

#[test]
fn load_persisted_state_merges_multiple_deltas() {
    let temp_dir = TempDir::new().unwrap();
    let snapshot_path = temp_dir.path().join("series_index.bin");

    let full = SeriesRegistry::new();
    let checkpoint = full
        .resolve_or_insert("cpu", &[Label::new("host", "checkpoint")])
        .unwrap()
        .series_id;
    let first_delta = full
        .resolve_or_insert("cpu", &[Label::new("host", "first")])
        .unwrap()
        .series_id;
    let second_delta = full
        .resolve_or_insert("cpu", &[Label::new("host", "second")])
        .unwrap()
        .series_id;

    full.series_subset([checkpoint])
        .unwrap()
        .persist_to_path(&snapshot_path)
        .unwrap();
    full.series_subset([first_delta])
        .unwrap()
        .persist_incremental_to_snapshot_path(&snapshot_path)
        .unwrap();
    full.series_subset([second_delta])
        .unwrap()
        .persist_incremental_to_snapshot_path(&snapshot_path)
        .unwrap();

    let LoadedSeriesRegistry {
        registry,
        delta_series_count,
    } = SeriesRegistry::load_persisted_state(&snapshot_path)
        .unwrap()
        .expect("checkpoint and both deltas should load");

    assert_eq!(delta_series_count, 2);
    assert_eq!(registry.series_count(), 3);
    assert!(registry
        .resolve_existing("cpu", &[Label::new("host", "checkpoint")])
        .is_some());
    assert!(registry
        .resolve_existing("cpu", &[Label::new("host", "first")])
        .is_some());
    assert!(registry
        .resolve_existing("cpu", &[Label::new("host", "second")])
        .is_some());
}

#[test]
fn registry_rejects_impossible_counts_and_invalid_series_ids() {
    use crate::engine::binio::{decode_optional_zstd_framed_file, write_u32_at, write_u64_at};
    let root = TempDir::new().unwrap();
    let index = root.path().join("series_index.bin");
    let registry = SeriesRegistry::new();
    registry
        .resolve_or_insert("metric", &[Label::new("host", "a")])
        .unwrap();
    registry.persist_to_path(&index).unwrap();
    let bytes = std::fs::read(&index).unwrap();
    let mut logical = decode_optional_zstd_framed_file(&bytes, *b"RIDX", 3, "test")
        .unwrap()
        .into_owned();
    // First check that changing any body byte invalidates the checksum.
    assert!(SeriesRegistry::decode_registry(&logical).is_ok());
    for index in 8..logical.len() {
        logical[index] ^= 1;
        assert!(
            SeriesRegistry::decode_registry(&logical).is_err(),
            "offset {index}"
        );
        logical[index] ^= 1;
    }
    let decode = SeriesRegistry::decode_registry;
    for end in 0..logical.len() {
        assert!(decode(&logical[..end]).is_err())
    }

    // Recompute the CRC so malformed fields reach the structural checks.
    let body_len = logical.len() - 4;
    let decode_changed = |mut changed: Vec<u8>| {
        let crc = crc32fast::hash(&changed[..body_len]);
        write_u32_at(&mut changed, body_len, crc).unwrap();
        decode(&changed)
    };
    let definition = body_len - 24;
    for offset in [16, 20, 24, definition + 8, definition + 16, definition + 20] {
        let mut changed = logical.to_vec();
        write_u32_at(&mut changed, offset, u32::MAX).unwrap();
        assert!(decode_changed(changed).is_err(), "offset {offset}");
    }
    for (offset, value) in [
        (8, 1),
        (28, u64::MAX),
        (36, 0),
        (44, 1),
        (definition, 0),
        (definition, u64::MAX),
    ] {
        let mut changed = logical.to_vec();
        write_u64_at(&mut changed, offset, value).unwrap();
        assert!(decode_changed(changed).is_err(), "offset {offset}");
    }
}

#[test]
fn paged_registry_round_trips_ids_families_and_unfilled_ids() -> crate::Result<()> {
    use super::super::SeriesValueFamily;
    use crate::engine::binio::decode_optional_zstd_framed_file;
    let root = TempDir::new()?;
    let index = root.path().join("series_index.bin");
    let registry = SeriesRegistry::new();
    for id in 1..=24 {
        let family = if id % 2 == 0 {
            SeriesValueFamily::I64
        } else {
            SeriesValueFamily::Blob
        };
        registry.register_series_with_id(
            id * 2,
            "sensor",
            &[
                Label::new("zone", "west"),
                Label::new("id", format!("{id:064}")),
            ],
        )?;
        registry.record_series_value_family(id * 2, family)?;
    }
    registry.reserve_series_id(100)?;
    let provisional = registry
        .reserve_new_series_capacity(32, 1)?
        .resolve("pending", &[])?;
    registry.persist_to_path(&index)?;
    let original = std::fs::read(&index)?;
    let size = decode_optional_zstd_framed_file(&original, *b"RIDX", 3, "test")?.len();
    crate::engine::binio::with_metadata_limit(size, || registry.persist_to_path(&index))?;
    assert_eq!(std::fs::read(&index)?, original);
    for limit in [size - 1, 128] {
        crate::engine::binio::with_metadata_limit(limit, || registry.persist_to_path(&index))?;
        assert_eq!(&std::fs::read(&index)?[..8], b"RIDX\x04\0\0\0");
        let loaded = SeriesRegistry::load_from_path(&index)?;
        assert_eq!(loaded.series_count(), 24);
        for id in (2..=48).step_by(2) {
            assert_eq!(loaded.decode_series_key(id), registry.decode_series_key(id));
            assert_eq!(
                loaded.series_value_family(id),
                registry.series_value_family(id)
            );
        }
        assert!(loaded.resolve_existing("pending", &[]).is_none());
        assert!(loaded.resolve_or_insert("new", &[])?.series_id > provisional.series_id);
        super::assert_memory_usage_reconciled(&loaded);
    }
    // An expiry checkpoint compacts private dictionary IDs without
    // renumbering any surviving series or changing the live registry.
    let expired = (4..=48).step_by(4).collect();
    crate::engine::binio::with_metadata_limit(128, || {
        registry.persist_excluding(&index, &expired)
    })?;
    assert_eq!(&std::fs::read(&index)?[..8], b"RIDX\x04\0\0\0");
    let loaded = SeriesRegistry::load_from_path(&index)?;
    assert_eq!(loaded.series_count(), 12);
    assert_eq!(loaded.metric_dictionary_len(), 1);
    assert_eq!(loaded.label_name_dictionary_len(), 2);
    assert_eq!(loaded.label_value_dictionary_len(), 13);
    assert_eq!(
        loaded.next_series_id_value(),
        registry.next_series_id_value()
    );
    for id in (2..=48).step_by(2) {
        assert!(registry.decode_series_key(id).is_some());
        if expired.contains(&id) {
            assert!(loaded.decode_series_key(id).is_none());
        } else {
            assert_eq!(loaded.decode_series_key(id), registry.decode_series_key(id));
            assert_eq!(
                loaded.series_value_family(id),
                registry.series_value_family(id)
            );
        }
    }
    super::assert_memory_usage_reconciled(&loaded);
    Ok(())
}

#[test]
fn paged_registry_rejects_broken_frame_boundaries_and_order() -> crate::Result<()> {
    use crate::engine::binio::{decode_optional_zstd_framed_file, read_u32};
    let root = TempDir::new()?;
    let path = root.path().join("series_index.bin");
    let registry = SeriesRegistry::new();
    for id in 0..20 {
        registry.resolve_or_insert("meter", &[Label::new("sensor", format!("{id:064}"))])?;
    }
    crate::engine::binio::with_metadata_limit(160, || registry.persist_to_path(&path))?;
    let data = std::fs::read(&path)?;
    let check = |bytes: &[u8]| {
        std::fs::write(&path, bytes).unwrap();
        assert!(matches!(
            SeriesRegistry::load_from_path(&path),
            Err(crate::TsinkError::DataCorruption(_))
        ));
    };
    let mut pos = 8;
    let mut starts = Vec::new();
    while pos < data.len() {
        starts.push(pos);
        check(&data[..pos]);
        let size = read_u32(&data, &mut pos)? as usize;
        let page = &data[pos..pos + size];
        assert!(decode_optional_zstd_framed_file(page, *b"RIDX", 3, "test")?.len() <= 160);
        pos += size;
    }
    assert!(starts.len() >= 4);
    let mut changed = data.clone();
    changed[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
    check(&changed);
    check(&data[..data.len() - 1]);
    check(&[&data[..], &[0]].concat());
    let mut changed = data.clone();
    *changed.last_mut().unwrap() ^= 1;
    check(&changed);
    let (a, b, c) = (starts[1], starts[2], starts[3]);
    check(&[&data[..a], &data[b..]].concat());
    check(&[&data[..a], &data[b..c], &data[a..b], &data[c..]].concat());
    Ok(())
}

#[test]
fn reads_frozen_three_page_registry() -> crate::Result<()> {
    use super::super::SeriesValueFamily;
    // This independently encoded fixture has a global header and metric
    // on page one, label dictionaries on page two, and a single ID on three.
    let root = TempDir::new()?;
    let path = root.path().join("series_index.bin");
    std::fs::write(&path, include_bytes!("fixtures/ridx-v4.bin"))?;
    let registry = SeriesRegistry::load_from_path(&path)?;
    let series = registry
        .resolve_existing("meter", &[Label::new("sensor", "west")])
        .unwrap();
    assert_eq!(series.series_id, 7);
    assert_eq!(
        registry.series_value_family(7),
        Some(SeriesValueFamily::I64)
    );
    assert_eq!(registry.resolve_or_insert("next", &[])?.series_id, 20);
    Ok(())
}
