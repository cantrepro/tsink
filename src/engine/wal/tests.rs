use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use tempfile::TempDir;

use super::{
    checksum32, collect_wal_segment_files, encode_series_definition, replay_from_path,
    segments::segment_path, FramedWal, ReplayFrame, SamplesBatchFrame, SeriesDefinitionFrame,
    WalSyncMode, FRAME_HEADER_LEN, FRAME_MAGIC, FRAME_TYPE_SERIES_DEF,
};
use crate::engine::binio::{write_u32_at, write_u64_at};
use crate::engine::chunk::{ChunkPoint, ValueLane};
use crate::engine::segment::WalHighWatermark;
use crate::{Label, TsinkError, Value};

fn series_def_frame_header(seq: u64, payload_len: usize, crc32: u32) -> [u8; FRAME_HEADER_LEN] {
    let mut header = [0u8; FRAME_HEADER_LEN];
    header[0..4].copy_from_slice(&FRAME_MAGIC);
    header[4] = FRAME_TYPE_SERIES_DEF;
    write_u64_at(&mut header, 8, seq).unwrap();
    write_u32_at(&mut header, 16, payload_len as u32).unwrap();
    write_u32_at(&mut header, 20, crc32).unwrap();
    header
}

fn next_u64(state: &mut u64) -> u64 {
    *state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
    *state
}

fn actual_wal_size_bytes(dir: &Path) -> u64 {
    collect_wal_segment_files(dir)
        .unwrap()
        .into_iter()
        .map(|segment| fs::metadata(segment.path).unwrap().len())
        .sum()
}

fn actual_wal_segment_count(dir: &Path) -> u64 {
    collect_wal_segment_files(dir).unwrap().len() as u64
}

fn actual_active_wal_segment_size_bytes(path: &Path) -> u64 {
    fs::metadata(path).unwrap().len()
}

fn assert_runtime_accounting_matches_disk(wal: &FramedWal, dir: &Path) {
    assert_eq!(wal.total_size_bytes(), actual_wal_size_bytes(dir));
    assert_eq!(wal.segment_count(), actual_wal_segment_count(dir));
    assert_eq!(
        wal.active_segment_size_bytes(),
        actual_active_wal_segment_size_bytes(&wal.path())
    );
}

#[test]
fn samples_batch_roundtrip_preserves_points() {
    let points = vec![
        ChunkPoint {
            ts: 1,
            value: Value::I64(10),
        },
        ChunkPoint {
            ts: 5,
            value: Value::I64(11),
        },
        ChunkPoint {
            ts: 8,
            value: Value::I64(20),
        },
    ];

    let batch = SamplesBatchFrame::from_points(42, ValueLane::Numeric, &points).unwrap();
    let decoded = batch.decode_points().unwrap();
    assert_eq!(decoded.len(), points.len());
    assert_eq!(decoded[0].ts, 1);
    assert_eq!(decoded[2].value, Value::I64(20));
}

#[test]
fn samples_batch_roundtrip_preserves_text_and_binary_points() {
    let points = vec![
        ChunkPoint {
            ts: 10,
            value: Value::Bytes(vec![0xff, 0]),
        },
        ChunkPoint {
            ts: 20,
            value: Value::from("µs"),
        },
    ];

    let batch = SamplesBatchFrame::from_points(42, ValueLane::Blob, &points).unwrap();
    let decoded = batch.decode_points().unwrap();
    assert_eq!(decoded.len(), points.len());
    for (actual, expected) in decoded.iter().zip(&points) {
        assert_eq!(actual.ts, expected.ts);
        assert_eq!(actual.value, expected.value);
    }
}

#[test]
fn wal_roundtrip_replays_series_defs_and_samples() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 7,
        metric: "cpu".to_string(),
        labels: vec![Label::new("host", "a")],
    })
    .unwrap();

    let batch = SamplesBatchFrame::from_points(
        7,
        ValueLane::Numeric,
        &[
            ChunkPoint {
                ts: 10,
                value: Value::F64(1.0),
            },
            ChunkPoint {
                ts: 20,
                value: Value::F64(2.0),
            },
        ],
    )
    .unwrap();

    wal.append_samples(&[batch]).unwrap();

    let replay = wal.replay_frames().unwrap();
    assert_eq!(replay.len(), 2);

    assert!(matches!(replay[0], ReplayFrame::SeriesDefinition(_)));
    assert!(matches!(replay[1], ReplayFrame::Samples(_)));
}

#[test]
fn committed_replay_discards_unpaired_series_definitions() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 1,
        metric: "phantom".to_string(),
        labels: vec![Label::new("host", "a")],
    })
    .unwrap();
    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 2,
        metric: "committed".to_string(),
        labels: vec![Label::new("host", "b")],
    })
    .unwrap();
    wal.append_samples(&[SamplesBatchFrame::from_points(
        2,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 10,
            value: Value::F64(1.0),
        }],
    )
    .unwrap()])
        .unwrap();
    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 3,
        metric: "trailing".to_string(),
        labels: vec![Label::new("host", "c")],
    })
    .unwrap();

    let writes = wal.replay_committed_writes().unwrap();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].series_definitions.len(), 1);
    assert_eq!(writes[0].series_definitions[0].series_id, 2);
    assert_eq!(writes[0].sample_batches.len(), 1);
    assert_eq!(writes[0].sample_batches[0].series_id, 2);

    let committed_series_defs = wal.replay_committed_series_definitions().unwrap();
    assert_eq!(committed_series_defs.len(), 1);
    assert_eq!(committed_series_defs[0].series_id, 2);
}

#[test]
fn wal_reopen_discards_persisted_writes_that_never_crossed_publish_boundary() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    let definition = SeriesDefinitionFrame {
        series_id: 7,
        metric: "staged".to_string(),
        labels: vec![Label::new("host", "a")],
    };
    let batch = SamplesBatchFrame::from_points(
        7,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 10,
            value: Value::F64(1.0),
        }],
    )
    .unwrap();
    let estimated_bytes = FramedWal::estimate_series_definition_frame_bytes(&definition)
        .unwrap()
        .saturating_add(
            FramedWal::estimate_samples_frame_bytes(std::slice::from_ref(&batch)).unwrap(),
        );
    let definition_payload =
        FramedWal::encode_series_definition_frame_payload(&definition).unwrap();
    let samples_payload =
        FramedWal::encode_samples_frame_payload(std::slice::from_ref(&batch)).unwrap();

    let mut logical = wal.begin_logical_write(estimated_bytes).unwrap();
    logical
        .append_series_definition_payload(&definition_payload)
        .unwrap();
    logical.append_samples_payload(&samples_payload).unwrap();
    assert_eq!(
        logical.persist_pending().unwrap(),
        WalHighWatermark {
            segment: 0,
            frame: 2,
        }
    );
    logical.abandon();
    drop(wal);

    let reopened = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    assert_eq!(
        reopened.current_published_highwater(),
        WalHighWatermark::default()
    );
    assert!(reopened.replay_frames().unwrap().is_empty());
    assert!(reopened.replay_committed_writes().unwrap().is_empty());
    assert!(reopened
        .replay_committed_series_definitions()
        .unwrap()
        .is_empty());

    let committed_definition = SeriesDefinitionFrame {
        series_id: 8,
        metric: "committed_after_recovery".to_string(),
        labels: vec![Label::new("host", "b")],
    };
    let committed_batch = SamplesBatchFrame::from_points(
        8,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 20,
            value: Value::F64(2.0),
        }],
    )
    .unwrap();
    reopened
        .append_series_definition(&committed_definition)
        .unwrap();
    reopened.append_samples(&[committed_batch]).unwrap();
    drop(reopened);

    let reopened_again = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    let committed_series_ids = reopened_again
        .replay_committed_writes()
        .unwrap()
        .into_iter()
        .flat_map(|write| write.sample_batches)
        .map(|batch| batch.series_id)
        .collect::<Vec<_>>();
    assert_eq!(committed_series_ids, vec![8]);
}

#[test]
fn wal_reopen_discards_unpublished_frames_from_a_later_segment() {
    let temp_dir = TempDir::new().unwrap();
    let baseline_definition = SeriesDefinitionFrame {
        series_id: 1,
        metric: "baseline".to_string(),
        labels: vec![],
    };
    let baseline_batch = SamplesBatchFrame::from_points(
        1,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 1,
            value: Value::F64(1.0),
        }],
    )
    .unwrap();
    let segment_max_bytes =
        FramedWal::estimate_series_definition_frame_bytes(&baseline_definition).unwrap();
    let wal = FramedWal::open_with_options(
        temp_dir.path(),
        WalSyncMode::PerAppend,
        128,
        segment_max_bytes,
    )
    .unwrap();
    wal.append_series_definition(&baseline_definition).unwrap();
    wal.append_samples(&[baseline_batch]).unwrap();
    let published_highwater = wal.current_published_highwater();

    let abandoned_definition = SeriesDefinitionFrame {
        series_id: 2,
        metric: "abandoned".to_string(),
        labels: vec![],
    };
    let abandoned_batch = SamplesBatchFrame::from_points(
        2,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 2,
            value: Value::F64(2.0),
        }],
    )
    .unwrap();
    let estimated_bytes = FramedWal::estimate_series_definition_frame_bytes(&abandoned_definition)
        .unwrap()
        .saturating_add(
            FramedWal::estimate_samples_frame_bytes(std::slice::from_ref(&abandoned_batch))
                .unwrap(),
        );
    let definition_payload =
        FramedWal::encode_series_definition_frame_payload(&abandoned_definition).unwrap();
    let samples_payload =
        FramedWal::encode_samples_frame_payload(std::slice::from_ref(&abandoned_batch)).unwrap();
    let mut abandoned = wal.begin_logical_write(estimated_bytes).unwrap();
    abandoned
        .append_series_definition_payload(&definition_payload)
        .unwrap();
    abandoned.append_samples_payload(&samples_payload).unwrap();
    let abandoned_highwater = abandoned.persist_pending().unwrap();
    assert!(abandoned_highwater.segment > published_highwater.segment);
    abandoned.abandon();
    drop(wal);

    let reopened = FramedWal::open_with_options(
        temp_dir.path(),
        WalSyncMode::PerAppend,
        128,
        segment_max_bytes,
    )
    .unwrap();
    assert_eq!(reopened.current_published_highwater(), published_highwater);
    let committed_series_ids = reopened
        .replay_committed_writes()
        .unwrap()
        .into_iter()
        .flat_map(|write| write.sample_batches)
        .map(|batch| batch.series_id)
        .collect::<Vec<_>>();
    assert_eq!(committed_series_ids, vec![1]);
    assert_eq!(reopened.active_segment(), published_highwater.segment);
    assert_runtime_accounting_matches_disk(&reopened, temp_dir.path());
    assert_eq!(reopened.replay_frames().unwrap().len(), 2);
}

#[test]
fn published_highwater_marker_persists_across_reopen_after_logical_publish() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    let definition = SeriesDefinitionFrame {
        series_id: 9,
        metric: "published".to_string(),
        labels: vec![Label::new("host", "a")],
    };
    let batch = SamplesBatchFrame::from_points(
        9,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 10,
            value: Value::F64(1.0),
        }],
    )
    .unwrap();
    let estimated_bytes = FramedWal::estimate_series_definition_frame_bytes(&definition)
        .unwrap()
        .saturating_add(
            FramedWal::estimate_samples_frame_bytes(std::slice::from_ref(&batch)).unwrap(),
        );
    let definition_payload =
        FramedWal::encode_series_definition_frame_payload(&definition).unwrap();
    let samples_payload =
        FramedWal::encode_samples_frame_payload(std::slice::from_ref(&batch)).unwrap();

    let mut logical = wal.begin_logical_write(estimated_bytes).unwrap();
    logical
        .append_series_definition_payload(&definition_payload)
        .unwrap();
    logical.append_samples_payload(&samples_payload).unwrap();
    let persisted_highwater = logical.persist_pending().unwrap();
    let published_highwater = logical.publish_persisted().unwrap();
    assert_eq!(published_highwater, persisted_highwater);
    assert_eq!(wal.current_published_highwater(), published_highwater);

    drop(wal);

    let reopened = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    assert_eq!(reopened.current_published_highwater(), published_highwater);
    let committed = reopened.replay_committed_writes().unwrap();
    assert_eq!(committed.len(), 1);
    assert_eq!(committed[0].highwater, published_highwater);
}

#[test]
fn committed_replay_rejects_corruption() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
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
        2,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 2,
            value: Value::F64(2.0),
        }],
    )
    .unwrap();
    let later_clean_batch = SamplesBatchFrame::from_points(
        3,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 3,
            value: Value::F64(3.0),
        }],
    )
    .unwrap();

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 1,
        metric: "cpu_a".to_string(),
        labels: vec![Label::new("host", "a")],
    })
    .unwrap();
    wal.append_samples(std::slice::from_ref(&first_batch))
        .unwrap();
    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 2,
        metric: "cpu_b".to_string(),
        labels: vec![Label::new("host", "b")],
    })
    .unwrap();
    wal.append_samples(std::slice::from_ref(&corrupt_batch))
        .unwrap();
    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 3,
        metric: "cpu_c".to_string(),
        labels: vec![Label::new("host", "c")],
    })
    .unwrap();
    wal.append_samples(std::slice::from_ref(&later_clean_batch))
        .unwrap();

    let first_definition_bytes =
        FramedWal::estimate_series_definition_frame_bytes(&SeriesDefinitionFrame {
            series_id: 1,
            metric: "cpu_a".to_string(),
            labels: vec![Label::new("host", "a")],
        })
        .unwrap();
    let first_batch_bytes =
        FramedWal::estimate_samples_frame_bytes(std::slice::from_ref(&first_batch)).unwrap();
    let second_definition_bytes =
        FramedWal::estimate_series_definition_frame_bytes(&SeriesDefinitionFrame {
            series_id: 2,
            metric: "cpu_b".to_string(),
            labels: vec![Label::new("host", "b")],
        })
        .unwrap();
    let checksum_offset = first_definition_bytes + first_batch_bytes + second_definition_bytes + 20;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(wal.path())
        .unwrap();
    file.seek(SeekFrom::Start(checksum_offset)).unwrap();
    let mut checksum = [0u8; 4];
    file.read_exact(&mut checksum).unwrap();
    checksum[0] ^= 0xff;
    file.seek(SeekFrom::Start(checksum_offset)).unwrap();
    file.write_all(&checksum).unwrap();
    file.flush().unwrap();

    for err in [
        wal.replay_committed_writes().unwrap_err(),
        wal.replay_committed_series_definitions().unwrap_err(),
    ] {
        assert!(matches!(
            err,
            TsinkError::DataCorruption(message)
                if message.contains("segment 0, frame 4")
                    && message.contains("checksum mismatch")
        ));
    }
}

#[test]
fn replay_frames_after_skips_checkpointed_frames() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 7,
        metric: "cpu".to_string(),
        labels: vec![Label::new("host", "a")],
    })
    .unwrap();

    let batch = SamplesBatchFrame::from_points(
        7,
        ValueLane::Numeric,
        &[
            ChunkPoint {
                ts: 10,
                value: Value::F64(1.0),
            },
            ChunkPoint {
                ts: 20,
                value: Value::F64(2.0),
            },
        ],
    )
    .unwrap();
    wal.append_samples(&[batch]).unwrap();

    let replay = wal
        .replay_frames_after(WalHighWatermark {
            segment: 0,
            frame: 1,
        })
        .unwrap();
    assert_eq!(replay.len(), 1);
    assert!(matches!(replay[0], ReplayFrame::Samples(_)));
    assert_eq!(
        wal.current_highwater(),
        WalHighWatermark {
            segment: 0,
            frame: 2
        }
    );
    assert_eq!(
        wal.current_durable_highwater(),
        WalHighWatermark {
            segment: 0,
            frame: 2
        }
    );
}

#[test]
fn wal_reset_clears_existing_frames() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 7,
        metric: "cpu".to_string(),
        labels: vec![Label::new("host", "a")],
    })
    .unwrap();

    assert_eq!(wal.replay_frames().unwrap().len(), 1);
    wal.reset().unwrap();
    assert!(wal.replay_frames().unwrap().is_empty());
}

#[test]
fn wal_reset_preserves_monotonic_sequence() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 7,
        metric: "cpu".to_string(),
        labels: vec![Label::new("host", "a")],
    })
    .unwrap();
    assert_eq!(wal.current_highwater().frame, 1);
    assert_eq!(wal.current_durable_highwater().frame, 1);

    wal.reset().unwrap();
    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 8,
        metric: "mem".to_string(),
        labels: vec![Label::new("host", "b")],
    })
    .unwrap();

    assert_eq!(
        wal.current_highwater(),
        WalHighWatermark {
            segment: 1,
            frame: 1
        }
    );
    assert_eq!(wal.current_durable_highwater(), wal.current_highwater());
}

#[test]
fn ensure_min_next_seq_sets_sequence_floor() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    wal.ensure_min_highwater(WalHighWatermark {
        segment: 0,
        frame: 4,
    })
    .unwrap();

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 7,
        metric: "cpu".to_string(),
        labels: vec![Label::new("host", "a")],
    })
    .unwrap();

    assert_eq!(wal.current_highwater().frame, 5);
    assert_eq!(wal.current_durable_highwater().frame, 5);
}

#[test]
fn wal_open_with_buffer_size_configures_writer_capacity() {
    let temp_dir = TempDir::new().unwrap();
    let wal =
        FramedWal::open_with_buffer_size(temp_dir.path(), WalSyncMode::PerAppend, 128).unwrap();
    assert_eq!(wal.writer.lock().file().unwrap().capacity(), 128);

    let wal_zero =
        FramedWal::open_with_buffer_size(temp_dir.path(), WalSyncMode::PerAppend, 0).unwrap();
    assert_eq!(wal_zero.writer.lock().file().unwrap().capacity(), 1);
}

#[test]
fn wal_rotates_segments_and_replays_across_them() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open_with_options(
        temp_dir.path(),
        WalSyncMode::PerAppend,
        128,
        (FRAME_HEADER_LEN as u64) + 40,
    )
    .unwrap();

    for series_id in 1..=10 {
        wal.append_series_definition(&SeriesDefinitionFrame {
            series_id,
            metric: format!("cpu_{series_id}"),
            labels: vec![Label::new("host", "a")],
        })
        .unwrap();
    }

    let segments = collect_wal_segment_files(temp_dir.path()).unwrap();
    assert!(
        segments.len() >= 2,
        "expected WAL rotation, got {segments:?}"
    );

    let replay = wal.replay_frames().unwrap();
    assert_eq!(replay.len(), 10);
}

#[test]
fn wal_runtime_accounting_tracks_rotation_and_reset() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open_with_options(
        temp_dir.path(),
        WalSyncMode::PerAppend,
        128,
        (FRAME_HEADER_LEN as u64) + 40,
    )
    .unwrap();

    assert_runtime_accounting_matches_disk(&wal, temp_dir.path());
    assert_eq!(wal.total_size_bytes(), 0);
    assert_eq!(wal.segment_count(), 1);

    for series_id in 1..=10 {
        wal.append_series_definition(&SeriesDefinitionFrame {
            series_id,
            metric: format!("cpu_{series_id}"),
            labels: vec![Label::new("host", "a")],
        })
        .unwrap();
    }

    assert_runtime_accounting_matches_disk(&wal, temp_dir.path());
    assert!(wal.segment_count() >= 2);
    assert!(wal.total_size_bytes() > 0);

    wal.reset().unwrap();

    assert_runtime_accounting_matches_disk(&wal, temp_dir.path());
    assert_eq!(wal.total_size_bytes(), 0);
    assert_eq!(wal.segment_count(), 1);
}

#[test]
fn logical_wal_write_runtime_accounting_tracks_commit_rotation() {
    let temp_dir = TempDir::new().unwrap();
    let definition = SeriesDefinitionFrame {
        series_id: 7,
        metric: "logical_cpu".to_string(),
        labels: vec![Label::new("host", "a")],
    };
    let batch = SamplesBatchFrame::from_points(
        7,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 10,
            value: Value::F64(1.0),
        }],
    )
    .unwrap();
    let estimated_bytes = FramedWal::estimate_series_definition_frame_bytes(&definition)
        .unwrap()
        .saturating_add(
            FramedWal::estimate_samples_frame_bytes(std::slice::from_ref(&batch)).unwrap(),
        );
    let wal = FramedWal::open_with_options(
        temp_dir.path(),
        WalSyncMode::PerAppend,
        128,
        estimated_bytes.saturating_sub(1).max(1),
    )
    .unwrap();

    let definition_payload =
        FramedWal::encode_series_definition_frame_payload(&definition).unwrap();
    let samples_payload =
        FramedWal::encode_samples_frame_payload(std::slice::from_ref(&batch)).unwrap();

    let mut logical = wal.begin_logical_write(estimated_bytes).unwrap();
    logical
        .append_series_definition_payload(&definition_payload)
        .unwrap();
    logical.flush_pending().unwrap();
    logical.append_samples_payload(&samples_payload).unwrap();
    let highwater = logical.commit().unwrap();

    assert_eq!(
        highwater,
        WalHighWatermark {
            segment: 0,
            frame: 2,
        }
    );
    // Rotation precedes the next write and never splits an oversized batch.
    assert_eq!(wal.active_segment(), 0);
    assert_eq!(wal.active_segment_size_bytes(), estimated_bytes);
    let mut next = wal.begin_logical_write(estimated_bytes).unwrap();
    next.append_series_definition_payload(&definition_payload)
        .unwrap();
    next.flush_pending().unwrap();
    next.abort().unwrap();
    assert_eq!(wal.active_segment(), 1);
    assert_eq!(wal.active_segment_size_bytes(), 0);
    assert_runtime_accounting_matches_disk(&wal, temp_dir.path());
    assert_eq!(wal.replay_frames().unwrap().len(), 2);
}

#[test]
fn logical_wal_write_abort_rolls_back_staged_frames() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    let definition = SeriesDefinitionFrame {
        series_id: 7,
        metric: "logical_abort".to_string(),
        labels: vec![Label::new("host", "a")],
    };
    let batch = SamplesBatchFrame::from_points(
        7,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 10,
            value: Value::F64(1.0),
        }],
    )
    .unwrap();
    let estimated_bytes = FramedWal::estimate_series_definition_frame_bytes(&definition)
        .unwrap()
        .saturating_add(
            FramedWal::estimate_samples_frame_bytes(std::slice::from_ref(&batch)).unwrap(),
        );
    let definition_payload =
        FramedWal::encode_series_definition_frame_payload(&definition).unwrap();
    let samples_payload =
        FramedWal::encode_samples_frame_payload(std::slice::from_ref(&batch)).unwrap();

    let mut logical = wal.begin_logical_write(estimated_bytes).unwrap();
    logical
        .append_series_definition_payload(&definition_payload)
        .unwrap();
    logical.append_samples_payload(&samples_payload).unwrap();
    logical.abort().unwrap();

    assert!(wal.replay_frames().unwrap().is_empty());
    assert_eq!(wal.current_highwater(), WalHighWatermark::default());
    assert_eq!(
        wal.current_published_highwater(),
        WalHighWatermark::default()
    );
    assert_eq!(wal.current_durable_highwater(), WalHighWatermark::default());
    assert_eq!(wal.progress.lock().published.bytes, 0);
    assert_eq!(std::fs::metadata(wal.path()).unwrap().len(), 0);
}

#[test]
fn logical_wal_write_sync_failure_restores_runtime_accounting() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    let definition = SeriesDefinitionFrame {
        series_id: 7,
        metric: "logical_sync_failure".to_string(),
        labels: vec![Label::new("host", "a")],
    };
    let payload = FramedWal::encode_series_definition_frame_payload(&definition).unwrap();
    let estimated_bytes = FramedWal::frame_size_bytes_for_payload_len(payload.len());
    let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let failed_hook = Arc::clone(&failed);
    wal.set_append_sync_hook(move || {
        if failed_hook.swap(true, Ordering::SeqCst) {
            return Ok(());
        }

        Err(TsinkError::Other(
            "injected logical WAL sync failure".to_string(),
        ))
    });

    let mut logical = wal.begin_logical_write(estimated_bytes).unwrap();
    logical.append_series_definition_payload(&payload).unwrap();
    let err = logical.commit().unwrap_err();

    assert!(matches!(
        err,
        TsinkError::Other(message) if message.contains("injected logical WAL sync failure")
    ));
    assert!(failed.load(Ordering::SeqCst));
    assert_runtime_accounting_matches_disk(&wal, temp_dir.path());
    assert_eq!(wal.active_segment_size_bytes(), 0);
    assert!(wal.replay_frames().unwrap().is_empty());
    assert_eq!(wal.current_highwater(), WalHighWatermark::default());
    assert_eq!(wal.current_durable_highwater(), WalHighWatermark::default());
    assert_eq!(wal.progress.lock().published.bytes, 0);
}

#[test]
fn wal_reopen_and_highwater_floor_bootstrap_runtime_accounting() {
    let temp_dir = TempDir::new().unwrap();
    {
        let wal = FramedWal::open_with_options(
            temp_dir.path(),
            WalSyncMode::PerAppend,
            128,
            (FRAME_HEADER_LEN as u64) + 40,
        )
        .unwrap();

        for series_id in 1..=6 {
            wal.append_series_definition(&SeriesDefinitionFrame {
                series_id,
                metric: format!("cpu_{series_id}"),
                labels: vec![Label::new("host", "a")],
            })
            .unwrap();
        }

        assert_runtime_accounting_matches_disk(&wal, temp_dir.path());
    }

    let reopened = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    assert_runtime_accounting_matches_disk(&reopened, temp_dir.path());

    let size_before = reopened.total_size_bytes();
    let count_before = reopened.segment_count();
    reopened
        .ensure_min_highwater(WalHighWatermark {
            segment: reopened.active_segment().saturating_add(3),
            frame: 8,
        })
        .unwrap_err();

    assert_runtime_accounting_matches_disk(&reopened, temp_dir.path());
    assert_eq!(reopened.total_size_bytes(), size_before);
    assert_eq!(reopened.segment_count(), count_before);

    drop(reopened);

    let reopened_again = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    assert_runtime_accounting_matches_disk(&reopened_again, temp_dir.path());
}

#[test]
fn replay_stream_after_skips_checkpointed_frames() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 1,
        metric: "cpu".to_string(),
        labels: vec![Label::new("host", "a")],
    })
    .unwrap();
    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 2,
        metric: "mem".to_string(),
        labels: vec![Label::new("host", "b")],
    })
    .unwrap();

    let mut stream = wal
        .replay_stream_after(WalHighWatermark {
            segment: 0,
            frame: 1,
        })
        .unwrap();
    let first = stream.next_frame().unwrap();
    assert!(matches!(first, Some(ReplayFrame::SeriesDefinition(_))));
    assert!(stream.next_frame().unwrap().is_none());
}

#[test]
fn ensure_min_highwater_moves_active_segment_floor() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    wal.ensure_min_highwater(WalHighWatermark {
        segment: 3,
        frame: 8,
    })
    .unwrap();

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 7,
        metric: "cpu".to_string(),
        labels: vec![Label::new("host", "a")],
    })
    .unwrap();

    assert_eq!(
        wal.current_highwater(),
        WalHighWatermark {
            segment: 3,
            frame: 9
        }
    );
}

#[test]
fn replay_default_mode_errors_at_truncated_tail_frame() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 1,
        metric: "m".to_string(),
        labels: vec![],
    })
    .unwrap();

    {
        let mut file = OpenOptions::new().append(true).open(wal.path()).unwrap();
        file.write_all(b"W2FR\x02\x00\x00\x00\x00").unwrap();
        file.flush().unwrap();
    }

    let err = replay_from_path(&wal.path(), WalHighWatermark::default()).unwrap_err();
    assert!(
        matches!(err, TsinkError::DataCorruption(message) if message.contains("truncated frame header"))
    );
}

// Start with a real commit marker so open reaches the damaged frame.
fn corrupt_middle_frame(dir: &Path) -> std::path::PathBuf {
    let wal = FramedWal::open(dir, WalSyncMode::PerAppend).unwrap();
    wal.append_series_definition(&definition(1)).unwrap();
    let second = wal.total_size_bytes() as usize;
    wal.append_series_definition(&definition(2)).unwrap();
    wal.append_series_definition(&definition(3)).unwrap();
    let path = wal.path();
    drop(wal);
    let mut bytes = fs::read(&path).unwrap();
    bytes[second + FRAME_HEADER_LEN] ^= 1;
    fs::write(&path, bytes).unwrap();
    path
}

#[test]
fn replay_rejects_checksum_mismatch_before_later_frames() {
    let temp_dir = TempDir::new().unwrap();
    let wal_path = corrupt_middle_frame(temp_dir.path());

    let default_err = replay_from_path(&wal_path, WalHighWatermark::default()).unwrap_err();
    assert!(matches!(
        default_err,
        TsinkError::DataCorruption(message)
            if message.contains("segment 0, frame 2")
                && message.contains("checksum mismatch")
    ));
}

#[test]
fn wal_open_preserves_corrupt_active_segment_and_refuses_new_appends() {
    let temp_dir = TempDir::new().unwrap();
    let wal_path = corrupt_middle_frame(temp_dir.path());
    let original = fs::read(&wal_path).unwrap();
    for _ in 0..2 {
        assert!(matches!(
            FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend),
            Err(TsinkError::DataCorruption(_))
        ));
        assert_eq!(fs::read(&wal_path).unwrap(), original);
        assert_eq!(collect_wal_segment_files(temp_dir.path()).unwrap().len(), 1);
    }
}

#[test]
fn replay_strict_mode_errors_at_truncated_tail_frame() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 1,
        metric: "m".to_string(),
        labels: vec![],
    })
    .unwrap();

    {
        let mut file = OpenOptions::new().append(true).open(wal.path()).unwrap();
        file.write_all(b"W2FR\x02\x00\x00\x00\x00").unwrap();
        file.flush().unwrap();
    }

    let err = replay_from_path(&wal.path(), WalHighWatermark::default()).unwrap_err();
    assert!(
        matches!(err, TsinkError::DataCorruption(message) if message.contains("truncated frame header"))
    );
}

#[test]
fn replay_rejects_frame_with_magic_mismatch() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 1,
        metric: "m".to_string(),
        labels: vec![],
    })
    .unwrap();

    {
        let mut file = OpenOptions::new().append(true).open(wal.path()).unwrap();
        let mut header = [0u8; FRAME_HEADER_LEN];
        header[0..4].copy_from_slice(b"BAD!");
        file.write_all(&header).unwrap();
        file.flush().unwrap();
    }

    assert!(
        matches!(replay_from_path(&wal.path(), WalHighWatermark::default()), Err(TsinkError::DataCorruption(message)) if message.contains("magic mismatch"))
    );
}

#[test]
fn replay_rejects_random_truncated_tails_but_open_discards_unpublished_bytes() {
    for seed in 0u64..32 {
        let temp_dir = TempDir::new().unwrap();
        let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
        wal.append_series_definition(&SeriesDefinitionFrame {
            series_id: 1,
            metric: "cpu".to_string(),
            labels: vec![Label::new("host", "a")],
        })
        .unwrap();

        let mut state = seed.wrapping_mul(17).wrapping_add(3);
        let noise_len = ((next_u64(&mut state) % (FRAME_HEADER_LEN as u64 - 1)) + 1) as usize;
        let mut noise = Vec::with_capacity(noise_len);
        for _ in 0..noise_len {
            noise.push((next_u64(&mut state) & 0xff) as u8);
        }

        {
            let mut file = OpenOptions::new().append(true).open(wal.path()).unwrap();
            file.write_all(&noise).unwrap();
            file.flush().unwrap();
        }

        assert!(
            matches!(replay_from_path(&wal.path(), WalHighWatermark::default()), Err(TsinkError::DataCorruption(message)) if message.contains("truncated frame header")),
            "seed {seed}"
        );
        drop(wal);
        let reopened = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
        assert_eq!(reopened.replay_frames().unwrap().len(), 1);
    }
}

#[test]
fn replay_rejects_corrupt_segment_tail_before_later_segments() {
    let temp_dir = TempDir::new().unwrap();
    let definition = SeriesDefinitionFrame {
        series_id: 1,
        metric: "cpu".to_string(),
        labels: vec![Label::new("host", "a")],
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
    let second_batch = SamplesBatchFrame::from_points(
        1,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 2,
            value: Value::F64(2.0),
        }],
    )
    .unwrap();
    let third_batch = SamplesBatchFrame::from_points(
        1,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 3,
            value: Value::F64(3.0),
        }],
    )
    .unwrap();
    let segment_max_bytes =
        FramedWal::estimate_samples_frame_bytes(std::slice::from_ref(&first_batch)).unwrap();
    let wal = FramedWal::open_with_options(
        temp_dir.path(),
        WalSyncMode::PerAppend,
        128,
        segment_max_bytes,
    )
    .unwrap();

    wal.append_series_definition(&definition).unwrap();
    wal.append_samples(&[first_batch]).unwrap();
    wal.append_samples(&[second_batch]).unwrap();
    wal.append_samples(&[third_batch]).unwrap();

    let segments = collect_wal_segment_files(temp_dir.path()).unwrap();
    assert!(
        segments.len() >= 4,
        "expected one segment per append, got {segments:?}"
    );
    let corrupt_segment_id = segments[2].id;
    {
        let mut file = OpenOptions::new()
            .append(true)
            .open(&segments[2].path)
            .unwrap();
        file.write_all(b"TSFR\x02\x00\x00\x00\x00").unwrap();
        file.flush().unwrap();
    }

    let err = wal
        .replay_committed_writes_after(WalHighWatermark::default())
        .unwrap_err();
    assert!(matches!(
        err,
        TsinkError::DataCorruption(message)
            if message.contains(&format!("segment {corrupt_segment_id}"))
                && message.contains("truncated frame header")
    ));
}

#[test]
fn open_rejects_out_of_order_frames() {
    let temp = TempDir::new().unwrap();
    let wal = FramedWal::open(temp.path(), WalSyncMode::PerAppend).unwrap();
    wal.append_series_definition(&definition(1)).unwrap();
    let second = wal.total_size_bytes() as usize;
    wal.append_series_definition(&definition(2)).unwrap();
    let path = wal.path();
    drop(wal);
    let mut bytes = fs::read(&path).unwrap();
    write_u64_at(&mut bytes, second + 8, 1).unwrap();
    fs::write(&path, &bytes).unwrap();
    assert!(matches!(
        FramedWal::open(temp.path(), WalSyncMode::PerAppend),
        Err(TsinkError::DataCorruption(reason)) if reason.contains("invalid frame sequence")
    ));
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn open_rejects_frame_with_checksum_mismatch() {
    let temp = TempDir::new().unwrap();
    let wal = FramedWal::open(temp.path(), WalSyncMode::PerAppend).unwrap();
    wal.append_series_definition(&definition(1)).unwrap();
    let path = wal.path();
    drop(wal);
    let mut bytes = fs::read(&path).unwrap();
    bytes[20] ^= 1;
    fs::write(&path, &bytes).unwrap();
    assert!(matches!(
        FramedWal::open(temp.path(), WalSyncMode::PerAppend),
        Err(TsinkError::DataCorruption(reason)) if reason.contains("checksum mismatch")
    ));
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn opening_without_a_marker_never_commits_unpublished_frames() {
    let temp = TempDir::new().unwrap();
    let wal = FramedWal::open(temp.path(), WalSyncMode::PerAppend).unwrap();
    wal.append_series_definition(&definition(1)).unwrap();
    let path = wal.path();
    drop(wal);
    let marker = temp.path().join(super::WAL_PUBLISHED_HIGHWATER_FILE_NAME);
    let bytes = fs::read(&path).unwrap();
    fs::remove_file(&marker).unwrap();
    assert!(matches!(
        FramedWal::open(temp.path(), WalSyncMode::PerAppend),
        Err(TsinkError::DataCorruption(reason)) if reason.contains("without a commit marker")
    ));
    assert_eq!(fs::read(path).unwrap(), bytes);
    assert!(!marker.exists());
}

#[test]
fn failed_append_does_not_advance_next_seq() {
    let temp_dir = TempDir::new().unwrap();
    let wal_path = segment_path(temp_dir.path(), 0);
    std::fs::File::create(&wal_path).unwrap();

    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    let writer_file = OpenOptions::new().read(true).open(&wal_path).unwrap();
    wal.writer.lock().file = Some(std::io::BufWriter::new(writer_file));
    let err = wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 11,
        metric: "cpu".to_string(),
        labels: vec![Label::new("host", "a")],
    });

    assert!(err.is_err());
    assert_eq!(wal.current_highwater(), WalHighWatermark::default());
    assert!(
        wal.writer.lock().file.is_none(),
        "failed rollback must disable writes"
    );
    assert!(wal.begin_logical_write(1).is_err());
    assert!(wal.sync().is_err());
}

#[test]
fn sync_failure_after_flush_rolls_back_frame_and_preserves_replay_bookkeeping() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(temp_dir.path(), WalSyncMode::PerAppend).unwrap();
    let failed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let failed_hook = std::sync::Arc::clone(&failed);
    wal.set_append_sync_hook(move || {
        if failed_hook.swap(true, Ordering::SeqCst) {
            return Ok(());
        }

        Err(TsinkError::Other("injected WAL sync failure".to_string()))
    });

    let err = wal
        .append_series_definition(&SeriesDefinitionFrame {
            series_id: 7,
            metric: "cpu".to_string(),
            labels: vec![Label::new("host", "a")],
        })
        .unwrap_err();
    assert!(
        matches!(err, TsinkError::Other(message) if message.contains("injected WAL sync failure"))
    );
    assert!(failed.load(Ordering::SeqCst));
    assert!(wal.replay_frames().unwrap().is_empty());
    assert_eq!(wal.current_highwater(), WalHighWatermark::default());
    assert_eq!(wal.current_durable_highwater(), WalHighWatermark::default());
    assert_eq!(wal.progress.lock().published.bytes, 0);
}

#[test]
fn publication_holds_the_writer_until_the_memory_handoff() -> crate::Result<()> {
    let root = TempDir::new()?;
    let wal = FramedWal::open(
        root.path(),
        WalSyncMode::Periodic(std::time::Duration::from_secs(3600)),
    )?;
    let payload = encode_series_definition(&definition(1))?;
    let bytes = FramedWal::frame_size_bytes_for_payload_len(payload.len());
    let mut write = wal.begin_logical_write(bytes)?;
    write.append_series_definition_payload(&payload)?;
    let staged = write.persist_pending()?;
    assert_eq!(write.publish()?, staged);

    // Progress can be observed here, but even a woken sync worker must
    // acquire the writer before it can advance the durable boundary.
    std::thread::scope(|scope| {
        scope.spawn(|| {
            assert!(wal.writer.try_lock().is_none());
            assert_eq!(wal.current_published_highwater(), staged);
            assert!(wal.current_durable_highwater() < staged);
        });
    });
    drop(write);
    wal.sync()?;
    assert_eq!(wal.current_durable_highwater(), staged);
    Ok(())
}

#[test]
fn periodic_append_skips_sync_until_interval_boundary() {
    let temp_dir = TempDir::new().unwrap();
    let wal = FramedWal::open(
        temp_dir.path(),
        WalSyncMode::Periodic(std::time::Duration::from_secs(3600)),
    )
    .unwrap();
    wal.set_append_sync_hook(|| {
        Err(TsinkError::Other(
            "periodic append should not sync immediately".to_string(),
        ))
    });

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 7,
        metric: "cpu".to_string(),
        labels: vec![Label::new("host", "a")],
    })
    .unwrap();

    let replay = wal.replay_frames().unwrap();
    assert_eq!(replay.len(), 1);
    assert_eq!(
        wal.current_highwater(),
        WalHighWatermark {
            segment: 0,
            frame: 1,
        }
    );
    assert_eq!(wal.current_durable_highwater(), WalHighWatermark::default());
}

#[test]
fn rollback_partial_append_clears_buffered_bytes_and_preserves_next_frame() {
    let temp_dir = TempDir::new().unwrap();
    let wal =
        FramedWal::open_with_buffer_size(temp_dir.path(), WalSyncMode::PerAppend, 4096).unwrap();

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 1,
        metric: "cpu".to_string(),
        labels: vec![Label::new("host", "a")],
    })
    .unwrap();

    let len_before_failure = std::fs::metadata(wal.path()).unwrap().len();

    {
        let mut writer = wal.writer.lock();
        let file = writer.file().unwrap();
        file.write_all(b"TSFR").unwrap();
        file.flush().unwrap();
        file.write_all(b"partial").unwrap();
        assert!(!file.buffer().is_empty());
        writer.rollback(len_before_failure).unwrap();
        assert!(writer.file().unwrap().buffer().is_empty());
    }

    assert_eq!(
        std::fs::metadata(wal.path()).unwrap().len(),
        len_before_failure
    );

    wal.append_series_definition(&SeriesDefinitionFrame {
        series_id: 2,
        metric: "mem".to_string(),
        labels: vec![Label::new("host", "b")],
    })
    .unwrap();

    let replay = wal.replay_frames().unwrap();
    assert_eq!(replay.len(), 2);

    let first = match &replay[0] {
        ReplayFrame::SeriesDefinition(frame) => frame,
        _ => panic!("expected series definition frame"),
    };
    let second = match &replay[1] {
        ReplayFrame::SeriesDefinition(frame) => frame,
        _ => panic!("expected series definition frame"),
    };

    assert_eq!(first.series_id, 1);
    assert_eq!(second.series_id, 2);
}

fn definition(id: u64) -> SeriesDefinitionFrame {
    SeriesDefinitionFrame {
        series_id: id,
        metric: format!("cpu_{id}"),
        labels: vec![],
    }
}

#[test]
fn retirement_retains_the_whole_checkpoint_file_and_later_rotations() -> crate::Result<()> {
    let root = TempDir::new()?;
    let dir = root.path();
    let frame_bytes = FramedWal::estimate_series_definition_frame_bytes(&definition(1))?;
    let wal = FramedWal::open_with_options(dir, WalSyncMode::PerAppend, 128, 2 * frame_bytes)?;
    wal.append_series_definition(&definition(1))?;
    let partial = wal.current_highwater();
    wal.append_series_definition(&definition(2))?;
    // An aborted first write leaves an empty rotated file for the retry.
    let payload = encode_series_definition(&definition(9))?;
    let mut rejected = wal.begin_logical_write(frame_bytes)?;
    rejected.append_series_definition_payload(&payload)?;
    rejected.abort()?;
    wal.append_series_definition(&definition(3))?;
    let checkpoint = wal.current_highwater();
    for id in 4..=7 {
        wal.append_series_definition(&definition(id))?;
    }
    let latest = wal.current_highwater();
    wal.retire_through(partial)?;
    assert_eq!(wal.total_size_bytes(), 7 * frame_bytes);
    wal.retire_through(checkpoint)?;
    assert_eq!(wal.total_size_bytes(), 5 * frame_bytes);
    assert_runtime_accounting_matches_disk(&wal, dir);
    drop(wal);

    let wal = FramedWal::open(dir, WalSyncMode::PerAppend)?;
    assert_eq!(wal.current_durable_highwater(), latest);
    let ids: Vec<_> = wal
        .replay_frames()?
        .into_iter()
        .map(|frame| match frame {
            ReplayFrame::SeriesDefinition(def) => def.series_id,
            _ => panic!("expected series definition frame"),
        })
        .collect();
    assert_eq!(ids, [3, 4, 5, 6, 7]);
    wal.append_series_definition(&definition(8))?;
    assert!(wal.current_highwater() > latest);
    // Recovery also rebuilt the suffix, so another retirement can proceed
    // without waiting for a fresh rotation.
    wal.retire_through(latest)?;
    assert_eq!(wal.total_size_bytes(), 2 * frame_bytes);
    assert_runtime_accounting_matches_disk(&wal, dir);
    wal.reset()?;
    assert_runtime_accounting_matches_disk(&wal, dir);
    Ok(())
}

#[test]
fn uncertain_retirement_leaves_both_wal_ranges_recoverable() -> crate::Result<()> {
    let root = TempDir::new()?;
    let dir = root.path();
    let wal = FramedWal::open_with_options(dir, WalSyncMode::PerAppend, 128, 1)?;
    wal.append_series_definition(&definition(1))?;
    let first = wal.path();
    wal.append_series_definition(&definition(2))?;
    let checkpoint = wal.current_highwater();
    wal.append_series_definition(&definition(3))?;
    let latest = wal.current_highwater();
    let fault = crate::engine::fs_utils::fail_directory_sync_once(
        dir.to_owned(),
        "injected retirement sync failure",
    );
    assert!(matches!(
        wal.retire_through(checkpoint),
        Err(TsinkError::CommitUncertain { .. })
    ));
    drop(fault);
    assert!(first.exists());
    assert_runtime_accounting_matches_disk(&wal, dir);
    drop(wal);

    // The rename survived. Reopening confirms it before removing old files.
    let reopened = FramedWal::open(dir, WalSyncMode::PerAppend)?;
    assert!(!first.exists());
    assert_eq!(reopened.current_highwater(), latest);
    assert_eq!(reopened.replay_frames()?.len(), 2);
    assert_runtime_accounting_matches_disk(&reopened, dir);
    Ok(())
}

#[test]
fn retirement_preserves_the_sync_boundary_of_a_new_periodic_tail() -> crate::Result<()> {
    let mode = WalSyncMode::Periodic(std::time::Duration::from_secs(3600));
    let frame = FramedWal::estimate_series_definition_frame_bytes(&definition(1))?;
    for (per_file, sync_tail) in [(1, false), (1, true), (2, false), (2, true)] {
        let root = TempDir::new()?;
        let dir = root.path();
        let wal = FramedWal::open_with_options(dir, mode, 128, per_file * frame)?;
        for _ in 0..per_file {
            wal.append_series_definition(&definition(1))?;
        }
        wal.append_series_definition(&definition(2))?;
        wal.sync_before_flush()?;
        let checkpoint = wal.current_highwater();
        wal.append_series_definition(&definition(3))?;
        let latest = wal.current_highwater();
        assert_eq!(latest.segment == checkpoint.segment, per_file == 2);
        let bytes = wal.total_size_bytes();

        // The new batch may share the checkpoint file or start a new file.
        // Trimming must neither force a sync nor publish unsynchronized data.
        wal.set_append_sync_hook(|| Err(TsinkError::Other("unexpected data sync".into())));
        wal.retire_through(checkpoint)?;
        assert_eq!(wal.current_durable_highwater(), checkpoint);
        assert_eq!(wal.current_highwater(), latest);
        assert!(wal.total_size_bytes() < bytes);
        assert_runtime_accounting_matches_disk(&wal, dir);
        assert!(wal.sync().is_err());
        wal.clear_append_sync_hook();
        if sync_tail {
            wal.sync()?;
        }
        drop(wal);

        let wal = FramedWal::open(dir, mode)?;
        assert_eq!(
            wal.current_highwater(),
            if sync_tail { latest } else { checkpoint }
        );
        assert_eq!(wal.replay_frames()?.len(), if sync_tail { 2 } else { 1 });
        assert_runtime_accounting_matches_disk(&wal, dir);
    }
    Ok(())
}

#[test]
fn retirement_does_not_rewind_an_uncertain_periodic_marker() -> crate::Result<()> {
    let root = TempDir::new()?;
    let dir = root.path();
    let mode = WalSyncMode::Periodic(std::time::Duration::from_secs(3600));
    let wal = FramedWal::open_with_options(dir, mode, 128, 1)?;
    wal.append_series_definition(&definition(1))?;
    wal.append_series_definition(&definition(2))?;
    let checkpoint = wal.current_highwater();
    wal.append_series_definition(&definition(3))?;
    let latest = wal.current_highwater();
    let fault = crate::engine::fs_utils::fail_directory_sync_once(
        dir.to_owned(),
        "injected periodic sync failure",
    );
    assert!(matches!(
        wal.sync(),
        Err(TsinkError::CommitUncertain { .. })
    ));
    drop(fault);
    assert_eq!(wal.current_durable_highwater(), checkpoint);
    wal.retire_through(checkpoint)?;
    assert_eq!(wal.segment_count(), 3);
    drop(wal);

    let reopened = FramedWal::open(dir, mode)?;
    assert_eq!(reopened.current_highwater(), latest);
    assert_eq!(reopened.replay_frames()?.len(), 3);
    Ok(())
}

#[test]
fn open_rejects_every_shorter_committed_prefix_without_repairing_it() {
    let root = TempDir::new().unwrap();
    let dir = root.path();
    let wal = FramedWal::open(dir, WalSyncMode::PerAppend).unwrap();
    for id in 1..=2 {
        wal.append_series_definition(&definition(id)).unwrap();
    }
    let path = wal.path();
    drop(wal);
    let data = fs::read(&path).unwrap();
    let marker = fs::read(dir.join("wal.published")).unwrap();
    for len in 0..data.len() {
        fs::write(&path, &data[..len]).unwrap();
        let result = FramedWal::open(dir, WalSyncMode::PerAppend);
        assert!(
            matches!(result, Err(TsinkError::DataCorruption(_))),
            "length {len}"
        );
        assert_eq!(fs::read(&path).unwrap(), &data[..len]);
        assert_eq!(fs::read(dir.join("wal.published")).unwrap(), marker);
    }
    fs::write(&path, &data).unwrap();
    assert!(FramedWal::open(dir, WalSyncMode::PerAppend).is_ok());
}

#[test]
fn missing_committed_segment_is_detected_before_unpublished_bytes_are_removed() {
    for missing in 0..3 {
        let root = TempDir::new().unwrap();
        let dir = root.path();
        let wal = FramedWal::open_with_options(dir, WalSyncMode::PerAppend, 128, 1).unwrap();
        for id in 1..=3 {
            wal.append_series_definition(&definition(id)).unwrap();
        }
        let files = collect_wal_segment_files(dir).unwrap();
        assert_eq!(files.len(), 3);
        drop(wal);
        fs::remove_file(&files[missing].path).unwrap();
        let extra = super::segments::segment_path(dir, 3);
        fs::write(&extra, b"TSFRpending").unwrap();
        for _ in 0..2 {
            assert!(matches!(
                FramedWal::open(dir, WalSyncMode::PerAppend),
                Err(TsinkError::DataCorruption(_))
            ));
            assert!(!files[missing].path.exists());
            assert_eq!(fs::read(&extra).unwrap(), b"TSFRpending");
        }
    }
}

#[test]
fn wal_detects_changed_headers_even_if_frame_payload_crc_matches() {
    let root = TempDir::new().unwrap();
    let dir = root.path();
    let wal = FramedWal::open(dir, WalSyncMode::PerAppend).unwrap();
    wal.append_series_definition(&definition(1)).unwrap();
    let path = wal.path();
    drop(wal);
    let replaced = encode_series_definition(&definition(2)).unwrap();
    let header = series_def_frame_header(1, replaced.len(), checksum32(&replaced));
    fs::write(path, [header.as_slice(), &replaced].concat()).unwrap();
    assert!(matches!(
        FramedWal::open(dir, WalSyncMode::PerAppend),
        Err(TsinkError::DataCorruption(_))
    ));
}

#[test]
fn interrupted_periodic_append_preserves_last_synced_group() {
    let root = TempDir::new().unwrap();
    let dir = root.path();
    let wal = FramedWal::open(
        dir,
        WalSyncMode::Periodic(std::time::Duration::from_secs(3600)),
    )
    .unwrap();
    wal.append_series_definition(&definition(1)).unwrap();
    wal.sync().unwrap();
    let durable = wal.current_durable_highwater();
    let bytes = fs::read(wal.path()).unwrap();
    wal.append_series_definition(&definition(2)).unwrap();
    assert!(wal.current_highwater() > durable);
    let path = wal.path();
    drop(wal);
    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(bytes.len() as u64 + 7)
        .unwrap();
    let reopened = FramedWal::open(dir, WalSyncMode::PerAppend).unwrap();
    assert_eq!(reopened.current_highwater(), durable);
    assert_eq!(fs::read(path).unwrap(), bytes);

    // Both a repaired log and a clean log must resume after the last retained frame.
    reopened.append_series_definition(&definition(3)).unwrap();
    drop(reopened);
    let wal = FramedWal::open(dir, WalSyncMode::PerAppend).unwrap();
    wal.append_series_definition(&definition(4)).unwrap();
    assert_runtime_accounting_matches_disk(&wal, dir);
    let ids: Vec<_> = wal
        .replay_frames()
        .unwrap()
        .into_iter()
        .map(|frame| match frame {
            ReplayFrame::SeriesDefinition(def) => def.series_id,
            _ => panic!("expected series definition frame"),
        })
        .collect();
    assert_eq!(ids, [1, 3, 4]);
}

#[test]
fn interrupted_reset_keeps_old_log_until_new_empty_boundary_is_durable() {
    use std::sync::atomic::AtomicUsize;
    let root = TempDir::new().unwrap();
    let dir = root.path().to_owned();
    let wal = FramedWal::open(&dir, WalSyncMode::PerAppend).unwrap();
    wal.append_series_definition(&definition(1)).unwrap();
    let path = wal.path();
    let bytes = fs::read(&path).unwrap();
    let count = AtomicUsize::new(0);
    let target = dir.clone();
    let fault = crate::engine::fs_utils::fail_directory_sync_matching_once(
        move |p| p == target && count.fetch_add(1, Ordering::Relaxed) == 1,
        "injected checkpoint sync failure",
    );
    assert!(matches!(
        wal.reset(),
        Err(TsinkError::CommitUncertain { .. })
    ));
    drop(fault);
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert!(wal.replay_frames().unwrap().is_empty());
    drop(wal);
    let reopened = FramedWal::open(&dir, WalSyncMode::PerAppend).unwrap();
    assert!(reopened.replay_frames().unwrap().is_empty());
    assert!(!path.exists());
    reopened.append_series_definition(&definition(2)).unwrap();
    assert_eq!(reopened.replay_frames().unwrap().len(), 1);
}

#[test]
fn checkpoint_within_a_batch_preserves_definitions_needed_by_later_samples() {
    let root = TempDir::new().unwrap();
    let wal = FramedWal::open(root.path(), WalSyncMode::PerAppend).unwrap();
    wal.append_series_definition(&definition(1)).unwrap();
    let checkpoint = wal.current_highwater();
    let batch = SamplesBatchFrame::from_points(
        1,
        ValueLane::Numeric,
        &[ChunkPoint {
            ts: 1,
            value: Value::I64(2),
        }],
    )
    .unwrap();
    wal.append_samples(&[batch]).unwrap();
    let writes = wal.replay_committed_writes_after(checkpoint).unwrap();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].series_definitions.len(), 1);
    assert_eq!(writes[0].series_definitions[0].series_id, 1);
}

#[test]
fn sample_group_fields_and_expansion_are_checked_before_replay() {
    use super::codec::{decode_samples_payload, encode_samples_payload};
    let group =
        SamplesBatchFrame::from_points(1, ValueLane::Blob, &[(4, &Value::Bytes(vec![0; 1024]))])
            .unwrap();
    let encoded = encode_samples_payload(std::slice::from_ref(&group)).unwrap();
    for end in 0..encoded.len() {
        assert!(decode_samples_payload(&encoded[..end]).is_err(), "{end}");
    }
    // Two count bytes, then series id, lane, time/value codec and reserved byte.
    for (at, bytes) in [
        (0, &[0, 0][..]),
        (0, &[255, 255]),
        (2, &[0; 8]),
        (2, &[255; 8]),
        (10, &[2]),
        (11, &[255]),
        (12, &[255]),
        (13, &[1]),
        (14, &[0, 0]),
        (16, &i64::MAX.to_le_bytes()),
        (24, &[0; 4]),
        (28, &[255; 4]),
    ] {
        let mut bad = encoded.clone();
        bad[at..at + bytes.len()].copy_from_slice(bytes);
        assert!(
            decode_samples_payload(&bad).is_err(),
            "invalid header at {at}"
        );
    }
    let mut pair = encode_samples_payload(&[group.clone(), group]).unwrap();
    for start in [2, encoded.len()] {
        pair[start + 12..start + 14].copy_from_slice(&u16::MAX.to_le_bytes());
    }
    assert!(decode_samples_payload(&pair).is_err());
}

#[test]
fn invalid_series_ids_do_not_round_trip_through_wal() {
    use super::codec::decode_series_definition;
    for id in [0, u64::MAX] {
        assert!(encode_series_definition(&definition(id)).is_err());
        let mut bad = encode_series_definition(&definition(1)).unwrap();
        bad[..8].copy_from_slice(&id.to_le_bytes());
        assert!(decode_series_definition(&bad).is_err());
    }
}

#[test]
fn frame_reads_retry_interruptions_and_distinguish_eof_from_io_errors() {
    use std::io::{self, ErrorKind};
    struct Fragmented<'a> {
        data: &'a [u8],
        interrupt: bool,
        eof: Option<ErrorKind>,
    }
    impl Read for Fragmented<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.interrupt = !self.interrupt;
            if self.interrupt {
                return Err(ErrorKind::Interrupted.into());
            }
            if self.data.is_empty() {
                if let Some(kind) = self.eof {
                    return Err(kind.into());
                }
                return Ok(0);
            }
            let len = buf.len().min(1);
            self.data.read(&mut buf[..len])
        }
    }

    let data = encode_series_definition(&SeriesDefinitionFrame {
        series_id: 2,
        metric: "cpu".into(),
        labels: vec![],
    })
    .unwrap();
    let header = series_def_frame_header(1, data.len(), checksum32(&data));
    let bytes = [&header[..], &data].concat();
    let read = |len, eof| {
        let mut source = Fragmented {
            data: &bytes[..len],
            interrupt: false,
            eof,
        };
        super::replay::read_frame(&mut source, 1, &mut Vec::new())
    };
    assert!(
        matches!(read(bytes.len(), None), Ok(Some((1,ReplayFrame::SeriesDefinition(s),_))) if s.series_id == 2 && s.metric == "cpu")
    );
    assert!(read(0, None).unwrap().is_none());
    for len in 0..bytes.len() {
        if len > 0 {
            assert!(
                matches!(read(len, None), Err(TsinkError::DataCorruption(_))),
                "cut at {len}"
            );
        }
        assert!(
            matches!(read(len, Some(ErrorKind::PermissionDenied)), Err(TsinkError::Io(e)) if e.kind() == ErrorKind::PermissionDenied),
            "denied at {len}"
        );
    }
}
