use std::collections::HashMap;
use std::fs;

use tempfile::TempDir;

use super::format::{
    parse_postings_file, parse_series_file, CHUNKS_HEADER_LEN, POSTINGS_HEADER_LEN,
};
use super::{
    chunk_payload_from_record, collect_expired_segment_dirs, load_segment_index_with_series,
    load_segment_indexes_from_dirs_strict_with_series, load_segment_series_metadata, load_segments,
    load_segments_for_level, read_segment_manifest, read_segment_manifest_fingerprint,
    verify_segment_fingerprint, SegmentWriter, WalHighWatermark, CHUNK_FLAG_PAYLOAD_ZSTD,
};
use crate::engine::chunk::{
    Chunk, ChunkHeader, ChunkPoint, TimestampCodecId, ValueCodecId, ValueLane,
};
use crate::engine::encoder::Encoder;
use crate::engine::series::{SeriesRegistry, SeriesValueFamily};
use crate::{Label, TsinkError, Value};

#[test]
fn single_and_shared_labels_keep_the_portable_postings_representation() {
    use crate::engine::binio::decode_optional_zstd_framed_file;
    use crate::engine::series::LabelPairId;
    use roaring::RoaringTreemap;

    let first = [LabelPairId {
        name_id: 0,
        value_id: 0,
    }];
    let second = [LabelPairId {
        name_id: 0,
        value_id: 1,
    }];
    let ids = [1_u64, 65_537, (1 << 32) + 1];
    let encoded = super::format::postings_for(
        [
            (ids[0], 0, first.as_slice()),
            (ids[1], 0, second.as_slice()),
            (ids[2], 0, second.as_slice()),
        ]
        .into_iter(),
    )
    .unwrap()
    .unwrap();
    let decoded = decode_optional_zstd_framed_file(&encoded, *b"PST2", 2, "test").unwrap();
    let mut expected = b"PST2\x02\0\0\0".to_vec();
    expected.extend_from_slice(&4_u64.to_le_bytes());
    for (kind, value, members) in [
        (1, 0_u32, &ids[..]),
        (2, 0, &ids[..]),
        (3, 0, &ids[..1]),
        (3, 1, &ids[1..]),
    ] {
        let mut bitmap = RoaringTreemap::new();
        for &id in members {
            bitmap.insert(id);
        }
        expected.extend_from_slice(&[kind, 0, 0, 0]);
        expected.extend_from_slice(&0_u32.to_le_bytes());
        expected.extend_from_slice(&value.to_le_bytes());
        expected.extend_from_slice(&(members.len() as u32).to_le_bytes());
        expected.extend_from_slice(&(bitmap.serialized_size() as u32).to_le_bytes());
        bitmap.serialize_into(&mut expected).unwrap();
    }
    assert_eq!(decoded.as_ref(), expected.as_slice());
}

#[test]
fn segment_roundtrip_preserves_series_and_chunks() {
    let tmp = TempDir::new().unwrap();
    let (registry, chunks_by_series) = sample_segment_input();

    let writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    writer.write_segment(&registry, &chunks_by_series).unwrap();

    let loaded = load_segments(tmp.path()).unwrap();
    assert_eq!(loaded.series.len(), 1);
    assert_eq!(loaded.series[0].metric, "cpu");
    assert_eq!(loaded.next_segment_id, 2);
    assert_eq!(loaded.chunks_by_series.len(), 1);
}

#[test]
fn segment_writer_defers_final_dir_creation_until_publish() {
    let tmp = TempDir::new().unwrap();
    let writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    assert!(!writer.layout().root.exists());

    let (registry, chunks_by_series) = sample_segment_input();
    writer.write_segment(&registry, &chunks_by_series).unwrap();

    assert!(writer.layout().root.exists());
    assert!(writer.layout().manifest_path.exists());
}

#[test]
fn segment_writer_preserves_existing_root_missing_manifest() {
    let tmp = TempDir::new().unwrap();
    let writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    fs::create_dir_all(&writer.layout().root).unwrap();
    let stale_file = writer.layout().root.join("stale.bin");
    fs::write(&stale_file, b"partial").unwrap();
    assert!(!writer.layout().manifest_path.exists());

    let (registry, chunks_by_series) = sample_segment_input();
    assert!(matches!(
        writer.write_segment(&registry, &chunks_by_series),
        Err(TsinkError::InvalidConfiguration(_))
    ));
    assert_eq!(fs::read(stale_file).unwrap(), b"partial");
    assert!(!writer.layout().manifest_path.exists());
    assert!(!writer.staging_layout.root.exists());
}

#[test]
fn segment_roundtrip_preserves_wal_highwater() {
    let tmp = TempDir::new().unwrap();
    let (registry, chunks_by_series) = sample_segment_input();

    let writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    let highwater = WalHighWatermark {
        segment: 3,
        frame: 77,
    };
    writer
        .write_segment_with_wal_highwater(&registry, &chunks_by_series, highwater)
        .unwrap();

    let loaded = load_segments_for_level(tmp.path(), 0).unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].manifest.wal_highwater, highwater);
}

#[test]
fn segment_publish_returns_error_and_rolls_back_when_parent_sync_fails() {
    let tmp = TempDir::new().unwrap();
    let (registry, chunks_by_series) = sample_segment_input();

    let writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    let level_root = writer.layout().root.parent().unwrap().to_path_buf();
    let _guard = crate::engine::fs_utils::fail_directory_sync_once(
        level_root,
        "injected parent directory sync failure",
    );
    let err = writer
        .write_segment(&registry, &chunks_by_series)
        .expect_err("parent directory sync failure must be surfaced");
    assert!(
        err.to_string()
            .contains("injected parent directory sync failure"),
        "unexpected error: {err:?}"
    );

    assert!(
        !writer.layout().root.exists(),
        "failed publish must not leave a visible segment root behind"
    );
    assert!(
        !writer.staging_layout.root.exists(),
        "failed publish rollback should not restore the staging directory"
    );
}

#[test]
fn both_level_and_full_loads_reject_invalid_segments() {
    let tmp = TempDir::new().unwrap();
    let (registry, chunks_by_series) = sample_segment_input();

    let writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    writer.write_segment(&registry, &chunks_by_series).unwrap();
    fs::remove_file(writer.layout().postings_path.clone()).unwrap();

    assert!(load_segments_for_level(tmp.path(), 0).is_err());
    let err = load_segments(tmp.path()).unwrap_err();
    match err {
        TsinkError::DataCorruption(message) => {
            assert!(message.contains("failed compaction validation"));
            assert!(message.contains("missing postings.bin"));
        }
        other => panic!("expected strict validation error, got {other:?}"),
    }
}

#[test]
fn metadata_helpers_round_trip_manifest_series_and_fingerprint() {
    let tmp = TempDir::new().unwrap();
    let (registry, chunks_by_series) = sample_segment_input();

    let writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    let manifest = writer.write_segment(&registry, &chunks_by_series).unwrap();

    let read_manifest = read_segment_manifest(writer.layout().root.clone()).unwrap();
    assert_eq!(read_manifest, manifest);

    let series = load_segment_series_metadata(writer.layout().root.clone()).unwrap();
    assert_eq!(series.len(), 1);
    assert_eq!(series[0].metric, "cpu");
    assert_eq!(series[0].labels, vec![Label::new("host", "a")]);

    let fingerprint = read_segment_manifest_fingerprint(writer.layout().root.clone()).unwrap();
    let verified = verify_segment_fingerprint(writer.layout().root.clone()).unwrap();
    assert_eq!(fingerprint, verified);
    assert_eq!(fingerprint.manifest, manifest);
    assert_eq!(fingerprint.files.len(), 4);
    assert_eq!(fingerprint.files[0].kind, 1);
}

#[test]
fn segment_writer_compresses_chunk_payloads_with_zstd() {
    let tmp = TempDir::new().unwrap();
    let registry = SeriesRegistry::new();
    let series = registry
        .resolve_or_insert("cpu", &[Label::new("host", "zstd")])
        .unwrap();

    let original_payload = vec![7u8; 4096];
    let chunk = Chunk {
        header: ChunkHeader {
            series_id: series.series_id,
            lane: ValueLane::Numeric,
            value_family: Some(SeriesValueFamily::F64),
            point_count: 1,
            min_ts: 10,
            max_ts: 10,
            ts_codec: TimestampCodecId::DeltaVarint,
            value_codec: ValueCodecId::ConstantRle,
        },
        points: Vec::new(),
        encoded_payload: original_payload.clone(),
    };

    let mut chunks_by_series = HashMap::new();
    chunks_by_series.insert(series.series_id, vec![chunk]);

    let writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    writer.write_segment(&registry, &chunks_by_series).unwrap();

    let chunks_bytes = fs::read(writer.layout().chunks_path.clone()).unwrap();
    let series_bytes = fs::read(writer.layout().series_path.clone()).unwrap();
    let chunk_flags_offset = CHUNKS_HEADER_LEN + 4 + 4 + 8 + 1 + 1 + 1;
    assert_ne!(
        chunks_bytes[chunk_flags_offset] & CHUNK_FLAG_PAYLOAD_ZSTD,
        0,
        "chunk payload should be stored with zstd flag for large compressible payloads"
    );
    let parsed_series = parse_series_file(&series_bytes).unwrap();
    assert_eq!(
        parsed_series.entries[0].value_family,
        SeriesValueFamily::F64
    );

    let loaded = load_segments(tmp.path()).unwrap();
    let loaded_chunks = loaded.chunks_by_series.get(&series.series_id).unwrap();
    assert_eq!(loaded_chunks.len(), 1);
    assert_eq!(loaded_chunks[0].encoded_payload, original_payload);
    assert_eq!(
        loaded
            .series
            .iter()
            .find(|persisted| persisted.series_id == series.series_id)
            .map(|persisted| persisted.value_family),
        Some(SeriesValueFamily::F64)
    );
}

#[test]
fn segment_writer_rewrites_loaded_chunks_without_decoding_payload_family() {
    let tmp = TempDir::new().unwrap();
    let (registry, chunks_by_series) = sample_segment_input();
    let series_id = *chunks_by_series.keys().next().unwrap();

    let initial_writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    initial_writer
        .write_segment(&registry, &chunks_by_series)
        .unwrap();

    let mut loaded = load_segments(tmp.path()).unwrap();
    registry
        .record_series_value_family(
            series_id,
            loaded
                .series
                .iter()
                .find(|persisted| persisted.series_id == series_id)
                .map(|persisted| persisted.value_family)
                .unwrap(),
        )
        .unwrap();
    let loaded_chunks = loaded.chunks_by_series.get_mut(&series_id).unwrap();
    loaded_chunks[0].points.clear();
    loaded_chunks[0].encoded_payload = vec![3u8; 4096];

    let rewrite_writer = SegmentWriter::new(tmp.path(), 1, 2).unwrap();
    rewrite_writer
        .write_segment(&registry, &loaded.chunks_by_series)
        .unwrap();

    let rewritten = load_segments_for_level(tmp.path(), 1).unwrap();
    assert_eq!(rewritten.len(), 1);
    let rewritten_chunks = rewritten[0].chunks_by_series.get(&series_id).unwrap();
    assert_eq!(rewritten_chunks[0].encoded_payload, vec![3u8; 4096]);
    assert_eq!(
        rewritten[0]
            .series
            .iter()
            .find(|persisted| persisted.series_id == series_id)
            .map(|persisted| persisted.value_family),
        Some(SeriesValueFamily::F64)
    );
}

#[test]
fn segment_writer_compresses_metadata_and_writes_postings_payloads() {
    let tmp = TempDir::new().unwrap();
    let registry = SeriesRegistry::new();
    let mut chunks_by_series = HashMap::new();

    for series_idx in 0..512u64 {
        let labels = [
            Label::new("tenant", format!("t{}", series_idx % 32)),
            Label::new("host", format!("h{}", series_idx % 128)),
            Label::new("series", format!("s{series_idx}")),
        ];
        let series_id = registry
            .resolve_or_insert("cpu", &labels)
            .unwrap()
            .series_id;
        chunks_by_series.insert(
            series_id,
            vec![make_numeric_chunk(series_id, &[(10, 1.0), (20, 2.0)])],
        );
    }

    let writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    writer.write_segment(&registry, &chunks_by_series).unwrap();

    let series_bytes = fs::read(writer.layout().series_path.clone()).unwrap();
    let chunk_index_bytes = fs::read(writer.layout().chunk_index_path.clone()).unwrap();
    let postings_bytes = fs::read(writer.layout().postings_path.clone()).unwrap();

    let series_flags = u16::from_le_bytes([series_bytes[6], series_bytes[7]]);
    let chunk_index_flags = u16::from_le_bytes([chunk_index_bytes[6], chunk_index_bytes[7]]);
    assert_ne!(
        series_flags & crate::engine::binio::FILE_FLAG_ZSTD_BODY,
        0,
        "series metadata should be compressed when it materially shrinks"
    );
    assert_ne!(
        chunk_index_flags & crate::engine::binio::FILE_FLAG_ZSTD_BODY,
        0,
        "chunk index should be compressed when it materially shrinks"
    );
    assert!(
        postings_bytes.len() > POSTINGS_HEADER_LEN,
        "persisted segments should carry postings payloads for coarse metadata filtering"
    );

    let parsed_series = parse_series_file(&series_bytes).unwrap();
    let postings = parse_postings_file(&postings_bytes, &parsed_series).unwrap();
    assert_eq!(postings.metric_postings["cpu"].len(), 512);
    assert_eq!(postings.label_name_postings["tenant"].len(), 512);
    assert_eq!(postings.label_name_postings["host"].len(), 512);
    assert_eq!(postings.label_name_postings["series"].len(), 512);
    assert_eq!(
        postings.label_postings[&("tenant".to_string(), "t0".to_string())].len(),
        16
    );

    let loaded = load_segments(tmp.path()).unwrap();
    assert_eq!(loaded.series.len(), chunks_by_series.len());
    assert_eq!(loaded.chunks_by_series.len(), chunks_by_series.len());
}

#[test]
fn collect_expired_segment_dirs_finds_all_levels() {
    let tmp = TempDir::new().unwrap();
    let registry = SeriesRegistry::new();
    let series = registry
        .resolve_or_insert("cpu", &[Label::new("host", "a")])
        .unwrap();
    let series_id = series.series_id;

    let mut old_chunks = HashMap::new();
    old_chunks.insert(series_id, vec![make_numeric_chunk(series_id, &[(10, 1.0)])]);

    let mut newer_chunks = HashMap::new();
    newer_chunks.insert(series_id, vec![make_numeric_chunk(series_id, &[(60, 2.0)])]);

    let l0_writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    l0_writer.write_segment(&registry, &old_chunks).unwrap();

    let l1_writer = SegmentWriter::new(tmp.path(), 1, 2).unwrap();
    l1_writer.write_segment(&registry, &old_chunks).unwrap();

    let l2_writer = SegmentWriter::new(tmp.path(), 2, 3).unwrap();
    l2_writer.write_segment(&registry, &newer_chunks).unwrap();

    let expired = collect_expired_segment_dirs(tmp.path(), 50).unwrap();
    assert_eq!(
        expired,
        vec![
            l0_writer.layout().root.clone(),
            l1_writer.layout().root.clone(),
        ]
    );
}

#[test]
fn strict_index_load_rejects_segment_root_that_disappeared_after_inventory() {
    let tmp = TempDir::new().unwrap();
    let (registry, chunks_by_series) = sample_segment_input();

    let writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    writer.write_segment(&registry, &chunks_by_series).unwrap();
    let segment_root = writer.layout().root.clone();

    fs::remove_dir_all(&segment_root).unwrap();

    let err = load_segment_indexes_from_dirs_strict_with_series(vec![segment_root], true)
        .err()
        .unwrap();
    assert!(matches!(err,TsinkError::DataCorruption(msg) if msg.contains("disappeared")));
}

#[test]
fn indexed_segment_load_without_series_files_keeps_series_postings_from_chunk_index() {
    let tmp = TempDir::new().unwrap();
    let (registry, chunks_by_series) = sample_segment_input();
    let expected_series_ids = chunks_by_series.keys().copied().collect::<Vec<_>>();

    let writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    writer.write_segment(&registry, &chunks_by_series).unwrap();

    let indexed = load_segment_index_with_series(writer.layout().root.clone(), false).unwrap();
    let loaded_series_ids = indexed.postings.series_postings.iter().collect::<Vec<_>>();

    assert!(indexed.series.is_empty());
    assert!(indexed.postings.metric_postings.is_empty());
    assert!(indexed.postings.label_name_postings.is_empty());
    assert!(indexed.postings.label_postings.is_empty());
    assert_eq!(loaded_series_ids, expected_series_ids);
}

#[test]
fn chunk_payload_from_record_rejects_out_of_bounds_mapped_record() {
    let tmp = TempDir::new().unwrap();
    let (registry, chunks_by_series) = sample_segment_input();

    let writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    writer.write_segment(&registry, &chunks_by_series).unwrap();

    let indexed = load_segment_index_with_series(writer.layout().root.clone(), false).unwrap();
    let entry = indexed
        .chunk_index
        .entries
        .first()
        .expect("sample segment should contain one chunk");

    let err = chunk_payload_from_record(
        indexed.chunks_mmap.as_slice(),
        entry.chunk_offset,
        entry.chunk_len.saturating_add(1),
    )
    .unwrap_err();

    match err {
        TsinkError::DataCorruption(message) => {
            assert!(
                message.contains("exceeds mapped file size"),
                "expected explicit mapped bounds failure, got: {message}"
            );
        }
        other => panic!("expected mapped chunk bounds error, got {other:?}"),
    }
}

fn sample_segment_input() -> (SeriesRegistry, HashMap<u64, Vec<Chunk>>) {
    let registry = SeriesRegistry::new();
    let series = registry
        .resolve_or_insert("cpu", &[Label::new("host", "a")])
        .unwrap();

    let points = vec![
        ChunkPoint {
            ts: 10,
            value: Value::F64(1.0),
        },
        ChunkPoint {
            ts: 20,
            value: Value::F64(2.0),
        },
    ];
    let encoded = Encoder::encode_chunk_points(&points, ValueLane::Numeric).unwrap();
    let chunk = Chunk {
        header: ChunkHeader {
            series_id: series.series_id,
            lane: ValueLane::Numeric,
            value_family: Some(SeriesValueFamily::F64),
            point_count: points.len() as u16,
            min_ts: 10,
            max_ts: 20,
            ts_codec: encoded.ts_codec,
            value_codec: encoded.value_codec,
        },
        points,
        encoded_payload: encoded.payload,
    };

    let mut chunks_by_series = HashMap::new();
    chunks_by_series.insert(series.series_id, vec![chunk]);
    (registry, chunks_by_series)
}

fn make_numeric_chunk(series_id: u64, points: &[(i64, f64)]) -> Chunk {
    let points = points
        .iter()
        .map(|(ts, value)| ChunkPoint {
            ts: *ts,
            value: Value::F64(*value),
        })
        .collect::<Vec<_>>();
    let encoded = Encoder::encode_chunk_points(&points, ValueLane::Numeric).unwrap();

    Chunk {
        header: ChunkHeader {
            series_id,
            lane: ValueLane::Numeric,
            value_family: Some(SeriesValueFamily::F64),
            point_count: points.len() as u16,
            min_ts: points.first().unwrap().ts,
            max_ts: points.last().unwrap().ts,
            ts_codec: encoded.ts_codec,
            value_codec: encoded.value_codec,
        },
        points,
        encoded_payload: encoded.payload,
    }
}

#[test]
fn allocation_never_wraps_at_the_last_id() {
    let ids = std::sync::atomic::AtomicU64::new(u64::MAX - 1);
    assert_eq!(super::allocate_id(&ids).unwrap(), u64::MAX - 1);
    assert!(super::allocate_id(&ids).is_err());
    assert!(super::allocate_id(&ids).is_err());
}

#[test]
fn manifest_must_match_directory_and_actual_chunk_counts_even_with_valid_crc() {
    let temp = TempDir::new().unwrap();
    let writer = SegmentWriter::new(temp.path(), 0, 5).unwrap();
    let (registry, chunks) = sample_segment_input();
    writer.write_segment(&registry, &chunks).unwrap();
    let layout = writer.layout();
    let original = fs::read(&layout.manifest_path).unwrap();
    for (offset, value) in [
        (6, 1),
        (8, 3),
        (16, 2),
        (17, 1),
        (24, 6),
        (56, 9),
        (64, 20),
        (92, 1),
        (96, 2),
        (99, 1),
    ] {
        let mut bytes = original.clone();
        bytes[offset] = value;
        let end = bytes.len() - 4;
        let checksum = crate::engine::binio::checksum32(&bytes[..end]);
        bytes[end..].copy_from_slice(&checksum.to_le_bytes());
        fs::write(&layout.manifest_path, bytes).unwrap();
        for series in [true, false] {
            assert!(
                load_segment_index_with_series(&layout.root, series).is_err(),
                "offset {offset}"
            );
        }
        assert!(load_segments(temp.path()).is_err(), "offset {offset}");
    }
    fs::write(&layout.manifest_path, original).unwrap();
    assert_eq!(load_segments(temp.path()).unwrap().series.len(), 1);
    let wrong_path = layout.root.with_file_name("seg-0000000000000004");
    fs::rename(&layout.root, &wrong_path).unwrap();
    assert!(matches!(
        read_segment_manifest(&wrong_path),
        Err(TsinkError::DataCorruption(_))
    ));
}

#[test]
fn registry_fast_path_rejects_corrupted_metadata_instead_of_masking_it() {
    let temp = TempDir::new().unwrap();
    let writer = SegmentWriter::new(temp.path(), 0, 5).unwrap();
    let (registry, chunks) = sample_segment_input();
    writer.write_segment(&registry, &chunks).unwrap();
    let layout = writer.layout();
    for path in [&layout.series_path, &layout.postings_path] {
        let mut bytes = fs::read(path).unwrap();
        bytes[0] ^= 1;
        fs::write(path, &bytes).unwrap();
        assert!(matches!(
            load_segment_index_with_series(&layout.root, false),
            Err(TsinkError::DataCorruption(_))
        ));
        bytes[0] ^= 1;
        fs::write(path, bytes).unwrap();
    }
}

#[test]
fn hostile_counts_offsets_and_duplicate_posting_containers_fail_closed() {
    use crate::engine::binio::{decode_optional_zstd_framed_file, write_u32_at, write_u64_at};
    let tmp = TempDir::new().unwrap();
    let (registry, chunks) = sample_segment_input();
    let writer = SegmentWriter::new(tmp.path(), 0, 1).unwrap();
    writer.write_segment(&registry, &chunks).unwrap();
    let layout = writer.layout();
    let logical = |path: &std::path::Path, magic| {
        decode_optional_zstd_framed_file(&fs::read(path).unwrap(), magic, 2, "test")
            .unwrap()
            .into_owned()
    };
    let series = logical(&layout.series_path, *b"SRS2");
    let parsed = parse_series_file(&series).unwrap();
    let postings = logical(&layout.postings_path, *b"PST2");
    parse_postings_file(&postings, &parsed).unwrap();
    let mut missing_family_flag = series.clone();
    missing_family_flag[6..8].fill(0);
    assert!(matches!(
        parse_series_file(&missing_family_flag),
        Err(TsinkError::DataCorruption(_))
    ));
    for i in 0..series.len() {
        assert!(parse_series_file(&series[..i]).is_err(), "cut {i}");
    }
    // One table entry and one trailing label pair.
    let stub = series.len() - 32;
    for offset in [8, 12, 16, stub + 12, series.len() - 4] {
        let mut changed = series.clone();
        write_u32_at(&mut changed, offset, u32::MAX).unwrap();
        assert!(parse_series_file(&changed).is_err());
    }
    for offset in [20, stub, stub + 16] {
        let mut changed = series.clone();
        write_u64_at(&mut changed, offset, u64::MAX).unwrap();
        assert!(parse_series_file(&changed).is_err());
    }
    for offset in 6..postings.len() {
        let mut changed = postings.clone();
        changed[offset] ^= 0x40;
        assert!(
            parse_postings_file(&changed, &parsed).is_err(),
            "posting byte {offset}"
        );
    }
    let mut extra = postings.clone();
    extra.extend_from_slice(&postings[16..]);
    assert!(parse_postings_file(&extra, &parsed).is_err());
}

#[test]
fn payload_compression_must_save_space_including_the_length_prefix() {
    use super::format::{decompress_chunk_payload_zstd, encode_chunk_payload_for_storage};
    use std::borrow::Cow;

    for len in 1..=64 {
        let raw = vec![42_u8; len];
        let compressed = zstd::bulk::compress(&raw, 1).unwrap();
        let (flags, payload) = encode_chunk_payload_for_storage(&raw).unwrap();
        if compressed.len() + 4 >= len {
            assert_eq!(flags, 0);
            assert_eq!(payload, Cow::Borrowed(&raw[..]));
            assert_eq!(payload.as_ptr(), raw.as_ptr());
        } else {
            assert_eq!(flags, CHUNK_FLAG_PAYLOAD_ZSTD);
            assert_eq!(&payload[..4], &(len as u32).to_le_bytes());
            assert_eq!(&payload[4..], &compressed);
            assert_eq!(decompress_chunk_payload_zstd(&payload).unwrap(), raw);
        }
    }
}

#[test]
fn chunk_decompression_rejects_length_lies_truncation_and_extra_frames() {
    use super::format::decompress_chunk_payload_zstd;
    let raw = vec![42; 8192];
    let compressed = zstd::bulk::compress(&raw, 1).unwrap();
    let mut frame = (raw.len() as u32).to_le_bytes().to_vec();
    frame.extend_from_slice(&compressed);
    assert_eq!(decompress_chunk_payload_zstd(&frame).unwrap(), raw);
    for end in 0..frame.len() {
        assert!(decompress_chunk_payload_zstd(&frame[..end]).is_err());
    }
    let mut bad = frame.clone();
    bad[..4].fill(255);
    assert!(decompress_chunk_payload_zstd(&bad).is_err());
    frame.extend_from_slice(&compressed);
    assert!(decompress_chunk_payload_zstd(&frame).is_err());
}
