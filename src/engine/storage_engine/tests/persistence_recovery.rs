use super::*;
use crate::WriteAcknowledgement;
use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

mod refresh;
mod startup;

fn open_recovery_storage(root: &Path, now: i64, chunk_points: usize) -> Arc<ChunkStorage> {
    builder_at_time(now)
        .with_data_path(root)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(chunk_points)
        .build()
        .unwrap()
}

fn write_startup_persisted_segment(data_path: &Path, metric: &str) -> PathBuf {
    let lane_path = data_path.join(NUMERIC_LANE_ROOT);
    let labels = vec![Label::new("host", "startup")];
    let registry = SeriesRegistry::new();
    let series_id = registry
        .resolve_or_insert(metric, &labels)
        .unwrap()
        .series_id;
    let mut chunks_by_series = HashMap::new();
    chunks_by_series.insert(
        series_id,
        vec![make_persisted_numeric_chunk(
            series_id,
            &[(1, 1.0), (2, 2.0)],
        )],
    );

    let writer = SegmentWriter::new(&lane_path, 0, 1).unwrap();
    writer.write_segment(&registry, &chunks_by_series).unwrap();
    writer.layout().root.clone()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ReplaySeriesStateSnapshot {
    metric: String,
    labels: Vec<Label>,
    family: Option<crate::engine::series::SeriesValueFamily>,
    active_points: Vec<DataPoint>,
    sealed_chunks: Vec<Vec<DataPoint>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ReplayStorageStateSnapshot {
    materialized_series_ids: Vec<u64>,
    series_by_id: BTreeMap<u64, ReplaySeriesStateSnapshot>,
}

fn replay_storage_state_snapshot(storage: &ChunkStorage) -> ReplayStorageStateSnapshot {
    let series_definitions = {
        let registry = storage.catalog.registry.read();
        registry
            .all_series_ids()
            .into_iter()
            .map(|series_id| {
                (
                    series_id,
                    registry.decode_series_key(series_id).unwrap(),
                    registry.series_value_family(series_id),
                )
            })
            .collect::<Vec<_>>()
    };

    let mut series_by_id = BTreeMap::new();
    for (series_id, series_key, family) in series_definitions {
        let active_points = storage
            .active_shard(series_id)
            .read()
            .get(&series_id)
            .map(|state| {
                state
                    .points_in_partition_order()
                    .map(|point| DataPoint::new(point.ts, point.value.clone()))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let sealed_chunks = storage
            .sealed_shard(series_id)
            .read()
            .get(&series_id)
            .map(|chunks| {
                chunks
                    .values()
                    .map(|chunk| {
                        chunk
                            .decode_points()
                            .unwrap()
                            .into_iter()
                            .map(|point| DataPoint::new(point.ts, point.value))
                            .collect::<Vec<_>>()
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        series_by_id.insert(
            series_id,
            ReplaySeriesStateSnapshot {
                metric: series_key.metric,
                labels: series_key.labels,
                family,
                active_points,
                sealed_chunks,
            },
        );
    }

    let mut materialized_series_ids = storage.materialized_series_snapshot();
    materialized_series_ids.sort_unstable();

    ReplayStorageStateSnapshot {
        materialized_series_ids,
        series_by_id,
    }
}

fn select_metric_series_sorted(storage: &ChunkStorage, metric: &str) -> Vec<MetricSeries> {
    let mut selected = storage
        .select_series(&SeriesSelection::new().with_metric(metric))
        .unwrap();
    selected.sort();
    selected
}

fn rewrite_wal_to_durable_writes(wal_dir: &Path, durable_highwater: WalHighWatermark) {
    let durable_writes = FramedWal::open(wal_dir, WalSyncMode::PerAppend)
        .unwrap()
        .replay_committed_writes_after(WalHighWatermark::default())
        .unwrap()
        .into_iter()
        .take_while(|write| write.highwater <= durable_highwater)
        .collect::<Vec<_>>();

    if wal_dir.exists() {
        std::fs::remove_dir_all(wal_dir).unwrap();
    }

    let rebuilt = FramedWal::open(wal_dir, WalSyncMode::PerAppend).unwrap();
    for write in durable_writes {
        for definition in write.series_definitions {
            rebuilt.append_series_definition(&definition).unwrap();
        }
        if !write.sample_batches.is_empty() {
            rebuilt.append_samples(&write.sample_batches).unwrap();
        }
    }
}

fn new_wal_only_storage(wal_dir: &Path, sync_mode: WalSyncMode) -> ChunkStorage {
    ChunkStorage::new_with_data_path_and_options(
        2,
        Some(FramedWal::open(wal_dir, sync_mode).unwrap()),
        None,
        None,
        1,
        ChunkStorageOptions {
            retention_enforced: false,
            background_threads_enabled: false,
            ..ChunkStorageOptions::default()
        },
    )
    .unwrap()
}

fn flip_first_byte(path: &Path) {
    let mut bytes = std::fs::read(path).unwrap();
    assert!(
        !bytes.is_empty(),
        "expected {} to be non-empty",
        path.display()
    );
    bytes[0] ^= 0xff;
    std::fs::write(path, bytes).unwrap();
}

fn flip_last_byte(path: &Path) {
    let mut bytes = std::fs::read(path).unwrap();
    let last = bytes
        .len()
        .checked_sub(1)
        .unwrap_or_else(|| panic!("expected {} to be non-empty", path.display()));
    bytes[last] ^= 0xff;
    std::fs::write(path, bytes).unwrap();
}

fn replace_first_chunk_payload_with_invalid_encoded_payload(segment_root: &Path) {
    const CHUNKS_FILE_HEADER_LEN: usize = 16;
    const CHUNK_RECORD_FIXED_HEADER_LEN: usize = 4 + 4 + 34;
    const CHUNK_FLAGS_OFFSET: usize = CHUNKS_FILE_HEADER_LEN + 4 + 4 + 8 + 1 + 1 + 1;
    const PAYLOAD_LEN_OFFSET: usize =
        CHUNKS_FILE_HEADER_LEN + 4 + 4 + 8 + 1 + 1 + 1 + 1 + 2 + 8 + 8;
    const MANIFEST_FIRST_FILE_ENTRY_HASH_OFFSET: usize = 96 + 12;

    let chunks_path = segment_root.join("chunks.bin");
    let mut chunks_bytes = std::fs::read(&chunks_path).unwrap();
    assert_eq!(
        chunks_bytes[CHUNK_FLAGS_OFFSET], 0,
        "test helper expects the first chunk payload to be stored uncompressed"
    );

    let payload_len = u32::from_le_bytes(
        chunks_bytes[PAYLOAD_LEN_OFFSET..PAYLOAD_LEN_OFFSET + 4]
            .try_into()
            .unwrap(),
    ) as usize;
    let payload_offset = CHUNKS_FILE_HEADER_LEN + CHUNK_RECORD_FIXED_HEADER_LEN;
    let payload_end = payload_offset + payload_len;
    assert!(
        payload_len >= 4,
        "encoded chunk payload should be large enough to corrupt"
    );

    let invalid_ts_len = u32::try_from(payload_len).unwrap().saturating_add(1);
    chunks_bytes[payload_offset..payload_offset + 4].copy_from_slice(&invalid_ts_len.to_le_bytes());
    let payload_crc = crate::engine::binio::checksum32(&chunks_bytes[payload_offset..payload_end]);
    chunks_bytes[payload_end..payload_end + 4].copy_from_slice(&payload_crc.to_le_bytes());
    std::fs::write(&chunks_path, &chunks_bytes).unwrap();

    let manifest_path = segment_root.join("manifest.bin");
    let mut manifest_bytes = std::fs::read(&manifest_path).unwrap();
    let chunks_hash = xxhash_rust::xxh64::xxh64(&chunks_bytes, 0);
    manifest_bytes
        [MANIFEST_FIRST_FILE_ENTRY_HASH_OFFSET..MANIFEST_FIRST_FILE_ENTRY_HASH_OFFSET + 8]
        .copy_from_slice(&chunks_hash.to_le_bytes());
    let crc_offset = manifest_bytes.len() - 4;
    let manifest_crc = crate::engine::binio::checksum32(&manifest_bytes[..crc_offset]);
    manifest_bytes[crc_offset..].copy_from_slice(&manifest_crc.to_le_bytes());
    std::fs::write(manifest_path, manifest_bytes).unwrap();
}

fn write_runtime_refresh_segment(
    data_path: &Path,
    metric: &str,
    series_id: u64,
    segment_id: u64,
    points: &[(i64, f64)],
) -> PathBuf {
    let lane_path = data_path.join(NUMERIC_LANE_ROOT);
    let labels = vec![Label::new("host", "startup")];
    let registry = SeriesRegistry::new();
    registry
        .register_series_with_id(series_id, metric, &labels)
        .unwrap();
    let mut chunks_by_series = HashMap::new();
    chunks_by_series.insert(
        series_id,
        vec![make_persisted_numeric_chunk(series_id, points)],
    );
    let writer = SegmentWriter::new(&lane_path, 0, segment_id).unwrap();
    writer.write_segment(&registry, &chunks_by_series).unwrap();
    writer.layout().root.clone()
}

#[test]
fn recovers_rows_from_wal_after_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];
    let now = 100i64;

    {
        let storage = open_recovery_storage(temp_dir.path(), now, 2);

        storage
            .insert_rows(&[
                Row::with_labels("recover", labels.clone(), DataPoint::new(1, 1.0)),
                Row::with_labels("recover", labels.clone(), DataPoint::new(2, 2.0)),
                Row::with_labels("recover", labels.clone(), DataPoint::new(3, 3.0)),
            ])
            .unwrap();
    }

    let reopened = open_recovery_storage(temp_dir.path(), now, 2);

    let points = reopened.select("recover", &labels, 0, 10).unwrap();
    assert_eq!(points.len(), 3);
    assert_eq!(points[0], DataPoint::new(1, 1.0));
    assert_eq!(points[2], DataPoint::new(3, 3.0));

    reopened.close().unwrap();
}

#[test]
fn per_append_acknowledged_rows_survive_simulated_crash_window() {
    let temp_dir = TempDir::new().unwrap();
    let wal_dir = temp_dir.path().join(WAL_DIR_NAME);
    let storage = new_wal_only_storage(&wal_dir, WalSyncMode::PerAppend);

    let write_result = storage
        .insert_rows_impl(&[Row::new("per_append_crash_window", DataPoint::new(1, 1.0))])
        .unwrap();
    assert_eq!(write_result, WriteAcknowledgement::Durable);

    let wal = storage.persisted.wal.as_ref().unwrap();
    let appended_highwater = wal.current_appended_highwater();
    let durable_highwater = wal.current_durable_highwater();
    assert_eq!(durable_highwater, appended_highwater);

    drop(storage);
    rewrite_wal_to_durable_writes(&wal_dir, durable_highwater);

    let reopened = new_wal_only_storage(&wal_dir, WalSyncMode::PerAppend);
    reopened
        .replay_from_wal(WalHighWatermark::default())
        .unwrap();
    assert_eq!(
        reopened
            .select("per_append_crash_window", &[], 0, 10)
            .unwrap(),
        vec![DataPoint::new(1, 1.0)]
    );
}

#[test]
fn periodic_acknowledged_rows_can_be_lost_in_simulated_crash_window() {
    let temp_dir = TempDir::new().unwrap();
    let wal_dir = temp_dir.path().join(WAL_DIR_NAME);
    let storage = new_wal_only_storage(&wal_dir, WalSyncMode::Periodic(Duration::from_secs(3600)));

    let write_result = storage
        .insert_rows_impl(&[Row::new("periodic_crash_window", DataPoint::new(1, 1.0))])
        .unwrap();
    assert_eq!(write_result, WriteAcknowledgement::Appended);

    let wal = storage.persisted.wal.as_ref().unwrap();
    let appended_highwater = wal.current_appended_highwater();
    let durable_highwater = wal.current_durable_highwater();
    assert!(appended_highwater > WalHighWatermark::default());
    assert_eq!(durable_highwater, WalHighWatermark::default());

    drop(storage);
    rewrite_wal_to_durable_writes(&wal_dir, durable_highwater);

    let reopened = new_wal_only_storage(&wal_dir, WalSyncMode::Periodic(Duration::from_secs(3600)));
    reopened
        .replay_from_wal(WalHighWatermark::default())
        .unwrap();
    assert!(
        reopened
            .select("periodic_crash_window", &[], 0, 10)
            .unwrap()
            .is_empty(),
        "periodic mode should expose a crash window until WAL sync or persistence makes the write durable"
    );
}

#[test]
fn batched_wal_replay_matches_direct_ingest_state_for_mixed_series_and_lanes() {
    let temp_dir = TempDir::new().unwrap();
    let wal_dir = temp_dir.path().join(WAL_DIR_NAME);
    let now = 100i64;
    let expected = ChunkStorage::new_with_data_path_and_options(
        2,
        None,
        None,
        None,
        1,
        ChunkStorageOptions {
            background_threads_enabled: false,
            current_time_override: Some(now),
            ..ChunkStorageOptions::default()
        },
    )
    .unwrap();
    let writes = vec![
        vec![
            Row::with_labels(
                "replay_batch_cpu",
                vec![Label::new("host", "a")],
                DataPoint::new(10, 1.0),
            ),
            Row::with_labels(
                "replay_batch_cpu",
                vec![Label::new("host", "b")],
                DataPoint::new(10, 10.0),
            ),
            Row::with_labels(
                "replay_batch_log",
                vec![Label::new("host", "a")],
                DataPoint::new(10, Value::String("cold".to_string())),
            ),
            Row::with_labels(
                "replay_batch_log",
                vec![Label::new("host", "b")],
                DataPoint::new(10, Value::Bytes(vec![1, 2])),
            ),
        ],
        vec![
            Row::with_labels(
                "replay_batch_cpu",
                vec![Label::new("host", "a")],
                DataPoint::new(11, 2.0),
            ),
            Row::with_labels(
                "replay_batch_cpu",
                vec![Label::new("host", "b")],
                DataPoint::new(11, 11.0),
            ),
            Row::with_labels(
                "replay_batch_log",
                vec![Label::new("host", "a")],
                DataPoint::new(11, Value::String("warm".to_string())),
            ),
            Row::with_labels(
                "replay_batch_log",
                vec![Label::new("host", "b")],
                DataPoint::new(11, Value::Bytes(vec![3, 4])),
            ),
        ],
        vec![
            Row::with_labels(
                "replay_batch_cpu",
                vec![Label::new("host", "a")],
                DataPoint::new(12, 3.0),
            ),
            Row::with_labels(
                "replay_batch_cpu",
                vec![Label::new("host", "b")],
                DataPoint::new(12, 12.0),
            ),
            Row::with_labels(
                "replay_batch_log",
                vec![Label::new("host", "a")],
                DataPoint::new(12, Value::String("hot".to_string())),
            ),
            Row::with_labels(
                "replay_batch_log",
                vec![Label::new("host", "b")],
                DataPoint::new(12, Value::Bytes(vec![5, 6])),
            ),
        ],
    ];

    for rows in &writes {
        expected.insert_rows(rows).unwrap();
    }
    let expected_snapshot = replay_storage_state_snapshot(&expected);
    let expected_numeric_series = select_metric_series_sorted(&expected, "replay_batch_cpu");
    let expected_blob_series = select_metric_series_sorted(&expected, "replay_batch_log");

    {
        let wal_storage = ChunkStorage::new_with_data_path_and_options(
            2,
            Some(FramedWal::open(&wal_dir, WalSyncMode::PerAppend).unwrap()),
            None,
            None,
            1,
            ChunkStorageOptions {
                background_threads_enabled: false,
                current_time_override: Some(now),
                ..ChunkStorageOptions::default()
            },
        )
        .unwrap();
        for rows in &writes {
            wal_storage.insert_rows(rows).unwrap();
        }
    }

    let replayed = ChunkStorage::new_with_data_path_and_options(
        2,
        Some(FramedWal::open(&wal_dir, WalSyncMode::PerAppend).unwrap()),
        None,
        None,
        1,
        ChunkStorageOptions {
            background_threads_enabled: false,
            current_time_override: Some(now),
            ..ChunkStorageOptions::default()
        },
    )
    .unwrap();
    replayed
        .replay_from_wal(WalHighWatermark::default())
        .unwrap();

    assert_eq!(replay_storage_state_snapshot(&replayed), expected_snapshot);
    assert_eq!(
        select_metric_series_sorted(&replayed, "replay_batch_cpu"),
        expected_numeric_series
    );
    assert_eq!(
        select_metric_series_sorted(&replayed, "replay_batch_log"),
        expected_blob_series
    );
}

#[test]
fn interior_log_corruption_prevents_startup_even_with_later_valid_writes() {
    let labels = vec![Label::new("host", "a")];
    let seed_corrupt_wal = |data_path: &Path| {
        let wal_dir = data_path.join(WAL_DIR_NAME);
        let definition = SeriesDefinitionFrame {
            series_id: 1,
            metric: "replay_policy".to_string(),
            labels: labels.clone(),
        };
        let first_batch = SamplesBatchFrame::from_points(
            1,
            ValueLane::Numeric,
            &[ChunkPoint {
                ts: 1,
                value: Value::F64(1.0),
            }],
        )
        .unwrap();
        let corrupt_batch = SamplesBatchFrame::from_points(
            1,
            ValueLane::Numeric,
            &[ChunkPoint {
                ts: 2,
                value: Value::F64(2.0),
            }],
        )
        .unwrap();
        let later_clean_batch = SamplesBatchFrame::from_points(
            1,
            ValueLane::Numeric,
            &[ChunkPoint {
                ts: 3,
                value: Value::F64(3.0),
            }],
        )
        .unwrap();
        let wal = FramedWal::open(&wal_dir, WalSyncMode::PerAppend).unwrap();
        wal.append_series_definition(&definition).unwrap();
        wal.append_samples(std::slice::from_ref(&first_batch))
            .unwrap();
        wal.append_samples(&[corrupt_batch]).unwrap();
        wal.append_samples(&[later_clean_batch]).unwrap();

        let definition_frame_bytes =
            FramedWal::estimate_series_definition_frame_bytes(&definition).unwrap();
        let sample_frame_bytes =
            FramedWal::estimate_samples_frame_bytes(std::slice::from_ref(&first_batch)).unwrap();
        let checksum_offset = definition_frame_bytes + sample_frame_bytes + 20;
        let corrupt_segment_path = wal.path();
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&corrupt_segment_path)
            .unwrap();
        file.seek(SeekFrom::Start(checksum_offset)).unwrap();
        let mut checksum = [0u8; 4];
        file.read_exact(&mut checksum).unwrap();
        checksum[0] ^= 0xff;
        file.seek(SeekFrom::Start(checksum_offset)).unwrap();
        file.write_all(&checksum).unwrap();
        file.flush().unwrap();
        wal_dir
    };

    let temp_dir = TempDir::new().unwrap();
    let wal_dir = seed_corrupt_wal(temp_dir.path());

    let strict_err = FramedWal::open(&wal_dir, WalSyncMode::PerAppend)
        .err()
        .unwrap();
    assert!(matches!(
        strict_err,
        TsinkError::DataCorruption(message)
            if message.contains("segment 0, frame 3")
                && message.contains("checksum mismatch")
    ));

    let strict_startup_dir = TempDir::new().unwrap();
    super::identify_fixture(strict_startup_dir.path(), TimestampPrecision::Seconds);
    seed_corrupt_wal(strict_startup_dir.path());
    let startup_err = match Config::new()
        .with_data_path(strict_startup_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(8)
        .build()
    {
        Ok(_) => panic!("expected default startup replay to fail on WAL corruption"),
        Err(err) => err,
    };
    assert!(matches!(
        startup_err,
        TsinkError::DataCorruption(message)
            if message.contains("segment 0, frame 3")
                && message.contains("checksum mismatch")
    ));
}

fn persist_then_reapply_wal(root: &Path, now: i64, rows: &[Row]) {
    // Capture the log before checkpointing. A second WAL opener can race
    // the background flush worker retiring the segment under inspection.
    let config = builder_at_time(now)
        .with_data_path(root)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(2);
    let storage = super::super::bootstrap::open(config, false).unwrap();
    storage.insert_rows(rows).unwrap();
    let stale_frames = storage
        .persisted
        .wal
        .as_ref()
        .unwrap()
        .replay_frames()
        .unwrap();
    assert!(!stale_frames.is_empty(), "expected WAL frames before close");
    storage.close().unwrap();
    drop(storage);

    let persisted = load_segment_indexes(root.join(NUMERIC_LANE_ROOT)).unwrap();
    assert_eq!(
        persisted
            .indexed_segments
            .iter()
            .map(|s| s.manifest.point_count)
            .sum::<usize>(),
        rows.len()
    );
    let wal = FramedWal::open(root.join(WAL_DIR_NAME), WalSyncMode::PerAppend).unwrap();
    let mut replayed = 0;
    for frame in stale_frames {
        match frame {
            ReplayFrame::SeriesDefinition(definition) => {
                wal.append_series_definition(&definition).unwrap();
            }
            ReplayFrame::Samples(batches) => {
                replayed += batches
                    .iter()
                    .map(|b| usize::from(b.point_count))
                    .sum::<usize>();
                wal.append_samples(&batches).unwrap();
            }
        }
    }
    assert_eq!(replayed, rows.len());
}

#[test]
fn stale_wal_with_already_persisted_points_does_not_duplicate_query_results() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];
    let now = 100i64;
    persist_then_reapply_wal(
        temp_dir.path(),
        now,
        &[
            Row::with_labels("dupe_recovery", labels.clone(), DataPoint::new(1, 1.0)),
            Row::with_labels("dupe_recovery", labels.clone(), DataPoint::new(2, 2.0)),
            Row::with_labels("dupe_recovery", labels.clone(), DataPoint::new(3, 3.0)),
        ],
    );

    let reopened = open_recovery_storage(temp_dir.path(), now, 2);

    let points = reopened.select("dupe_recovery", &labels, 0, 10).unwrap();
    assert_eq!(
        points,
        vec![
            DataPoint::new(1, 1.0),
            DataPoint::new(2, 2.0),
            DataPoint::new(3, 3.0)
        ]
    );

    reopened.close().unwrap();
}

#[test]
fn stale_wal_with_already_persisted_nan_points_does_not_duplicate_query_results() {
    let temp_dir = TempDir::new().unwrap();
    let labels = vec![Label::new("host", "a")];
    let now = 100i64;
    persist_then_reapply_wal(
        temp_dir.path(),
        now,
        &[
            Row::with_labels(
                "dupe_recovery_nan",
                labels.clone(),
                DataPoint::new(1, f64::NAN),
            ),
            Row::with_labels("dupe_recovery_nan", labels.clone(), DataPoint::new(2, 2.0)),
        ],
    );

    let reopened = open_recovery_storage(temp_dir.path(), now, 2);

    let points = reopened
        .select("dupe_recovery_nan", &labels, 0, 10)
        .unwrap();
    assert_eq!(points.len(), 2);
    assert_eq!(points[0].timestamp, 1);
    assert!(points[0].value_as_f64().is_some_and(f64::is_nan));
    assert_eq!(points[1], DataPoint::new(2, 2.0));

    reopened.close().unwrap();
}

#[test]
fn startup_replays_only_logically_published_wal_writes() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let wal_dir = temp_dir.path().join(WAL_DIR_NAME);
    let labels = vec![Label::new("host", "a")];
    let wal = FramedWal::open(&wal_dir, WalSyncMode::PerAppend).unwrap();

    let encode_write = |series_id: u64, metric: &str, ts: i64, value: f64| {
        let definition = SeriesDefinitionFrame {
            series_id,
            metric: metric.to_string(),
            labels: labels.clone(),
        };
        let batch = SamplesBatchFrame::from_points(
            series_id,
            ValueLane::Numeric,
            &[ChunkPoint {
                ts,
                value: Value::F64(value),
            }],
        )
        .unwrap();
        let estimated_bytes = FramedWal::estimate_series_definition_frame_bytes(&definition)
            .unwrap()
            .saturating_add(
                FramedWal::estimate_samples_frame_bytes(std::slice::from_ref(&batch)).unwrap(),
            );
        (
            estimated_bytes,
            FramedWal::encode_series_definition_frame_payload(&definition).unwrap(),
            FramedWal::encode_samples_frame_payload(std::slice::from_ref(&batch)).unwrap(),
        )
    };

    let (estimated_bytes, definition_payload, samples_payload) =
        encode_write(1, "wal_published_boundary", 1, 1.0);
    let mut published = wal.begin_logical_write(estimated_bytes).unwrap();
    published
        .append_series_definition_payload(&definition_payload)
        .unwrap();
    published.append_samples_payload(&samples_payload).unwrap();
    let published_highwater = published.persist_pending().unwrap();
    assert_eq!(
        published.publish_persisted().unwrap(),
        published_highwater,
        "published logical writes should advance the WAL visibility marker once",
    );

    let (estimated_bytes, definition_payload, samples_payload) =
        encode_write(2, "wal_staged_boundary", 2, 2.0);
    let mut staged = wal.begin_logical_write(estimated_bytes).unwrap();
    staged
        .append_series_definition_payload(&definition_payload)
        .unwrap();
    staged.append_samples_payload(&samples_payload).unwrap();
    let staged_highwater = staged.persist_pending().unwrap();
    assert!(
        staged_highwater > published_highwater,
        "the staged write should occupy a later WAL position than the published write",
    );
    staged.abandon();
    drop(wal);

    // Invariant: restart recovery only replays writes that crossed the logical WAL
    // publish boundary, even if later writes already persisted their bytes.
    let reopened = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_chunk_points(8)
        .build()
        .unwrap();

    assert_eq!(
        reopened
            .select("wal_published_boundary", &labels, 0, 10)
            .unwrap(),
        vec![DataPoint::new(1, 1.0)]
    );
    assert!(
        reopened
            .select("wal_staged_boundary", &labels, 0, 10)
            .unwrap()
            .is_empty(),
        "recovery must ignore a write that persisted WAL bytes without publishing them",
    );
    assert!(
        !reopened
            .list_metrics()
            .unwrap()
            .into_iter()
            .any(|series| series.name == "wal_staged_boundary" && series.labels() == labels),
        "staged WAL metadata must stay hidden across restart until publication",
    );

    let reopened_wal = reopened.persisted.wal.as_ref().unwrap();
    assert_eq!(
        reopened_wal.current_published_highwater(),
        published_highwater
    );
    let committed = reopened_wal
        .replay_committed_writes_after(WalHighWatermark::default())
        .unwrap();
    assert_eq!(committed.len(), 1);
    assert_eq!(committed[0].highwater, published_highwater);

    reopened.close().unwrap();
}

fn storage_before_publish_failure(root: &Path, now: i64) -> ChunkStorage {
    let lane_path = root.join(NUMERIC_LANE_ROOT);
    let wal_path = root.join(WAL_DIR_NAME);
    let wal = FramedWal::open(&wal_path, WalSyncMode::PerAppend).unwrap();
    ChunkStorage::new_with_data_path_and_options(
        8,
        Some(wal),
        Some(lane_path),
        None,
        1,
        ChunkStorageOptions {
            background_threads_enabled: false,
            current_time_override: Some(now),
            ..ChunkStorageOptions::default()
        },
    )
    .unwrap()
}

fn remove_published_manifest(roots: &[PathBuf]) {
    let manifest_path = roots[0].join("manifest.bin");
    std::fs::remove_file(manifest_path).unwrap();
}

#[test]
fn flush_pipeline_post_publish_load_failure_replays_wal_after_reopen() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let labels = vec![Label::new("host", "a")];
    let now = 100i64;

    {
        let storage = storage_before_publish_failure(temp_dir.path(), now);

        storage
            .insert_rows(&[Row::with_labels(
                "flush_recovery",
                labels.clone(),
                DataPoint::new(1, 1.0),
            )])
            .unwrap();

        storage.set_persist_post_publish_hook(remove_published_manifest);

        let err = storage.flush_pipeline_once().unwrap_err();
        assert!(matches!(
            err,
            TsinkError::DataCorruption(message) if message.contains("missing manifest.bin")
        ));
        storage.clear_persist_post_publish_hook();
    }

    let reopened = open_recovery_storage(temp_dir.path(), now, 8);

    assert_eq!(
        reopened.select("flush_recovery", &labels, 0, 10).unwrap(),
        vec![DataPoint::new(1, 1.0)]
    );

    reopened.close().unwrap();
}

#[test]
fn close_post_publish_load_failure_replays_wal_after_reopen() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let labels = vec![Label::new("host", "a")];
    let now = 100i64;

    {
        let storage = storage_before_publish_failure(temp_dir.path(), now);

        storage
            .insert_rows(&[Row::with_labels(
                "close_recovery",
                labels.clone(),
                DataPoint::new(1, 1.0),
            )])
            .unwrap();

        storage.set_persist_post_publish_hook(remove_published_manifest);

        // Drop can retry close. Keep the fault armed until this store is gone.
        let err = storage.close().unwrap_err();
        assert!(matches!(
            err,
            TsinkError::DataCorruption(message) if message.contains("missing manifest.bin")
        ));
    }

    let reopened = open_recovery_storage(temp_dir.path(), now, 8);

    assert_eq!(
        reopened.select("close_recovery", &labels, 0, 10).unwrap(),
        vec![DataPoint::new(1, 1.0)]
    );

    reopened.close().unwrap();
}

#[test]
fn query_preserves_distinct_values_when_a_crash_leaves_both_generations() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let labels = vec![Label::new("host", "a")];
    let metric = "compaction_crash_dupe";
    let now = 100i64;

    let registry = SeriesRegistry::new();
    let series_id = registry
        .resolve_or_insert(metric, &labels)
        .unwrap()
        .series_id;

    let mut stale_l0 = HashMap::new();
    stale_l0.insert(
        series_id,
        vec![make_persisted_numeric_chunk(
            series_id,
            &[(1, 1.0), (2, 2.0)],
        )],
    );
    SegmentWriter::new(&lane_path, 0, 1)
        .unwrap()
        .write_segment(&registry, &stale_l0)
        .unwrap();

    let mut compacted_l1 = HashMap::new();
    compacted_l1.insert(
        series_id,
        vec![make_persisted_numeric_chunk(
            series_id,
            &[(1, 10.0), (2, 2.0)],
        )],
    );
    SegmentWriter::new(&lane_path, 1, 2)
        .unwrap()
        .write_segment(&registry, &compacted_l1)
        .unwrap();

    let reopened = open_recovery_storage(temp_dir.path(), now, 2);

    let points = reopened.select(metric, &labels, 0, 10).unwrap();
    assert_eq!(
        points,
        vec![
            DataPoint::new(1, 1.0),
            DataPoint::new(1, 10.0),
            DataPoint::new(2, 2.0)
        ]
    );

    reopened.close().unwrap();
}

#[test]
fn query_preserves_distinct_values_when_generations_have_different_sizes() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let labels = vec![Label::new("host", "a")];
    let metric = "compaction_crash_point_count_precedence";
    let now = 100i64;

    let registry = SeriesRegistry::new();
    let series_id = registry
        .resolve_or_insert(metric, &labels)
        .unwrap()
        .series_id;

    let mut stale_l0 = HashMap::new();
    stale_l0.insert(
        series_id,
        vec![make_persisted_numeric_chunk(
            series_id,
            &[(1, 1.0), (2, 2.0), (2, 20.0)],
        )],
    );
    SegmentWriter::new(&lane_path, 0, 1)
        .unwrap()
        .write_segment(&registry, &stale_l0)
        .unwrap();

    let mut compacted_l1 = HashMap::new();
    compacted_l1.insert(
        series_id,
        vec![make_persisted_numeric_chunk(
            series_id,
            &[(1, 10.0), (2, 2.0)],
        )],
    );
    SegmentWriter::new(&lane_path, 1, 2)
        .unwrap()
        .write_segment(&registry, &compacted_l1)
        .unwrap();

    let reopened = open_recovery_storage(temp_dir.path(), now, 3);

    let points = reopened.select(metric, &labels, 0, 10).unwrap();
    assert_eq!(
        points,
        vec![
            DataPoint::new(1, 1.0),
            DataPoint::new(1, 10.0),
            DataPoint::new(2, 2.0),
            DataPoint::new(2, 20.0)
        ]
    );

    reopened.close().unwrap();
}

#[test]
fn wal_marker_creation_failure_rolls_back_entire_batch_and_allows_retry() {
    let dir = TempDir::new().unwrap();
    let log = dir.path().join(WAL_DIR_NAME);
    let first = DataPoint::new(1, 1.0);
    let second = DataPoint::new(2, 2.0);
    let other = DataPoint::new(2, "blob".to_string());
    let batch = [
        Row::new("cpu", second.clone()),
        Row::new("label", other.clone()),
    ];
    let storage = new_wal_only_storage(&log, WalSyncMode::PerAppend);
    storage
        .insert_rows(&[Row::new("cpu", first.clone())])
        .unwrap();
    let wal = storage.persisted.wal.as_ref().unwrap();
    let before = std::fs::read(wal.path()).unwrap();
    let committed = wal.current_highwater();
    let temp_path = log.join("wal.published.tmp");
    std::fs::create_dir(&temp_path).unwrap();
    let err = storage.insert_rows_impl(&batch).unwrap_err();
    assert!(matches!(err, TsinkError::IoWithPath { .. }));
    assert_eq!(
        storage.select("cpu", &[], 0, 3).unwrap(),
        vec![first.clone()]
    );
    assert!(storage.select("label", &[], 0, 3).unwrap().is_empty());
    assert_eq!(storage.list_metrics().unwrap().len(), 1);
    assert_eq!(std::fs::read(wal.path()).unwrap(), before);
    assert_eq!(wal.current_highwater(), committed);
    assert_eq!(wal.current_durable_highwater(), committed);
    assert_eq!(wal.replay_committed_writes().unwrap().len(), 1);
    std::fs::remove_dir(&temp_path).unwrap();
    let retry = storage.insert_rows_impl(&batch).unwrap();
    assert_eq!(retry, WriteAcknowledgement::Durable);
    drop(storage);
    let recovered = new_wal_only_storage(&log, WalSyncMode::PerAppend);
    recovered
        .replay_from_wal(WalHighWatermark::default())
        .unwrap();
    assert_eq!(
        recovered.select("cpu", &[], 0, 3).unwrap(),
        vec![first, second]
    );
    assert_eq!(recovered.select("label", &[], 0, 3).unwrap(), vec![other]);
}

#[test]
fn failed_wal_directory_sync_reports_uncertain_commit_without_truncation() {
    let dir = TempDir::new().unwrap();
    let log = dir.path().join(WAL_DIR_NAME);
    let storage = new_wal_only_storage(&log, WalSyncMode::PerAppend);
    let row = Row::new("ts", DataPoint::new(10, 7_u64));
    let fault = crate::engine::fs_utils::fail_directory_sync_once(
        log.clone(),
        "injected marker sync failure",
    );
    let err = storage
        .insert_rows_impl(std::slice::from_ref(&row))
        .unwrap_err();
    drop(fault);
    assert!(matches!(err, TsinkError::CommitUncertain { .. }));
    let wal = storage.persisted.wal.as_ref().unwrap();
    assert!(wal.current_highwater() > wal.current_durable_highwater());
    assert_eq!(
        storage.select("ts", &[], 0, 11).unwrap(),
        vec![DataPoint::new(10, 7_u64)]
    );
    assert_eq!(wal.replay_committed_writes().unwrap().len(), 1);
    storage.sync().unwrap();
    assert_eq!(wal.current_highwater(), wal.current_durable_highwater());
    storage.insert_rows(&[row]).unwrap();
    drop(storage);

    for _ in 0..2 {
        let recovered = new_wal_only_storage(&log, WalSyncMode::PerAppend);
        recovered
            .replay_from_wal(WalHighWatermark::default())
            .unwrap();
        assert_eq!(
            recovered.select("ts", &[], 0, 11).unwrap(),
            vec![DataPoint::new(10, 7_u64)]
        );
    }
}

#[test]
fn prior_periodic_sync_failure_does_not_commit_the_waiting_operation() -> crate::Result<()> {
    use crate::engine::fs_utils::fail_directory_sync_once;
    let dir = TempDir::new()?;
    let log = dir.path().join(WAL_DIR_NAME);
    let mode = WalSyncMode::Periodic(Duration::from_secs(3600));
    let mut storage = new_wal_only_storage(&log, mode);
    storage.persisted.wal.as_mut().unwrap().rotate_each_batch();
    let first = DataPoint::new(10, 1_i64);
    storage.insert_rows(&[Row::new("first", first.clone())])?;
    let second = Row::new("second", DataPoint::new(11, 2_i64));
    let selection = SeriesSelection::new()
        .with_metric("first")
        .with_range(10..11);
    for delete in [false, true] {
        let _fault = fail_directory_sync_once(log.clone(), "sync previous periodic batch");
        let error = if delete {
            storage.mask_series(&selection).unwrap_err()
        } else {
            storage
                .insert_rows(std::slice::from_ref(&second))
                .unwrap_err()
        };
        assert!(matches!(error, TsinkError::Wal { .. }), "{error}");
        assert_eq!(storage.select("first", &[], 0, 20)?, vec![first.clone()]);
        assert!(storage.select("second", &[], 0, 20)?.is_empty());
    }

    storage.sync()?;
    drop(storage);
    let recovered = new_wal_only_storage(&log, mode);
    recovered.replay_from_wal(WalHighWatermark::default())?;
    assert_eq!(recovered.select("first", &[], 0, 20)?, vec![first]);
    assert!(recovered.select("second", &[], 0, 20)?.is_empty());
    // Both unpublished operations still need to be issued after sync.
    recovered.insert_rows(&[second])?;
    assert_eq!(recovered.mask_series(&selection)?.tombstones_applied, 1);
    assert!(recovered.select("first", &[], 0, 20)?.is_empty());
    assert_eq!(
        recovered.select("second", &[], 0, 20)?,
        vec![DataPoint::new(11, 2_i64)]
    );
    Ok(())
}
