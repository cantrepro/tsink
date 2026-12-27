use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use tempfile::TempDir;

use super::*;
use crate::engine::chunk::ChunkHeader;
use crate::engine::tombstone;

fn default_future_skew_window(precision: TimestampPrecision) -> i64 {
    super::super::duration_to_timestamp_units(super::super::LEGACY_FUTURE_SKEW_ALLOWANCE, precision)
}

fn test_options(current_time_override: Option<i64>) -> ChunkStorageOptions {
    ChunkStorageOptions {
        timestamp_precision: TimestampPrecision::Nanoseconds,
        retention_window: i64::MAX,
        future_skew_window: default_future_skew_window(TimestampPrecision::Nanoseconds),
        retention_enforced: false,
        partition_window: i64::MAX,
        max_active_partition_heads_per_series:
            crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
        reject_late_writes: false,
        max_writers: 2,
        write_timeout: Duration::from_secs(2),
        memory_budget_bytes: u64::MAX,
        cardinality_limit: usize::MAX,
        wal_size_limit_bytes: u64::MAX,
        admission_poll_interval: DEFAULT_ADMISSION_POLL_INTERVAL,
        compaction_interval: DEFAULT_COMPACTION_INTERVAL,
        background_threads_enabled: false,
        background_fail_fast: false,
        #[cfg(test)]
        current_time_override,
    }
}

fn live_storage(chunk_point_cap: usize) -> ChunkStorage {
    ChunkStorage::new_with_data_path_and_options(
        chunk_point_cap,
        None,
        None,
        None,
        1,
        test_options(None),
    )
    .unwrap()
}

fn persistent_numeric_storage(path: &std::path::Path, chunk_point_cap: usize) -> ChunkStorage {
    ChunkStorage::new_with_data_path_and_options(
        chunk_point_cap,
        None,
        Some(path.join(NUMERIC_LANE_ROOT)),
        None,
        1,
        test_options(None),
    )
    .unwrap()
}

fn unsorted_chunk(series_id: SeriesId, points: &[(i64, f64)]) -> Arc<Chunk> {
    let chunk_points = points
        .iter()
        .map(|(ts, value)| ChunkPoint {
            ts: *ts,
            value: Value::F64(*value),
        })
        .collect::<Vec<_>>();
    let min_ts = points.iter().map(|(ts, _)| *ts).min().unwrap_or(i64::MIN);
    let max_ts = points.iter().map(|(ts, _)| *ts).max().unwrap_or(i64::MAX);
    Arc::new(Chunk {
        header: ChunkHeader {
            series_id,
            lane: ValueLane::Numeric,
            value_family: Some(SeriesValueFamily::F64),
            point_count: u16::try_from(points.len()).unwrap_or(u16::MAX),
            min_ts,
            max_ts,
            ts_codec: crate::engine::chunk::TimestampCodecId::DeltaOfDeltaVarint,
            value_codec: crate::engine::chunk::ValueCodecId::GorillaXorF64,
        },
        points: chunk_points,
        encoded_payload: Vec::new(),
    })
}

#[test]
fn unsorted_sealed_data_is_ordered_and_filtered() {
    let storage = live_storage(4);
    let mut snapshot = storage.snapshot_series_read_sources(7, 0, 10).unwrap();
    snapshot
        .sealed_chunks
        .push(unsorted_chunk(7, &[(2, 2.0), (1, 1.0)]));
    let mut cursor = SeriesCursor::new(snapshot);
    assert_eq!(cursor.next_visible().unwrap(), Some(DataPoint::new(1, 1.0)));
    assert_eq!(cursor.next_visible().unwrap(), Some(DataPoint::new(2, 2.0)));
    assert_eq!(cursor.next_visible().unwrap(), None);
}

#[test]
fn overlapping_runs_and_active_points_use_the_same_order() {
    let storage = live_storage(4);
    storage
        .insert_rows(&[
            Row::new("counter", DataPoint::new(1, 30.0)),
            Row::new("counter", DataPoint::new(3, 30.5)),
        ])
        .unwrap();
    let id = storage
        .catalog
        .registry
        .read()
        .resolve_existing("counter", &[])
        .unwrap()
        .series_id;
    let mut snapshot = storage.snapshot_series_read_sources(id, 0, 10).unwrap();
    snapshot
        .sealed_chunks
        .push(unsorted_chunk(id, &[(1, 20.0), (4, 40.0)]));
    snapshot
        .sealed_chunks
        .push(unsorted_chunk(id, &[(1, 10.0), (5, 50.0)]));
    let mut cursor = SeriesCursor::new(snapshot);
    let merged: Vec<_> = std::iter::from_fn(|| cursor.next_visible().unwrap()).collect();
    assert_eq!(
        merged,
        vec![
            DataPoint::new(1, 10.0),
            DataPoint::new(1, 20.0),
            DataPoint::new(1, 30.0),
            DataPoint::new(3, 30.5),
            DataPoint::new(4, 40.0),
            DataPoint::new(5, 50.0)
        ]
    );
}

#[test]
fn pagination_follows_retention_tombstones_and_exact_deduplication() {
    let storage = live_storage(4);
    let mut snapshot = storage.snapshot_series_read_sources(7, 0, 20).unwrap();
    snapshot.sealed_chunks.push(unsorted_chunk(
        7,
        &[
            (10, 10.0),
            (11, 11.0),
            (11, 11.5),
            (11, 11.0),
            (12, 12.0),
            (13, 13.0),
        ],
    ));
    snapshot.range.start = 11;
    snapshot
        .range
        .tombstones
        .push(tombstone::TombstoneRange { start: 12, end: 13 });
    let mut cursor = SeriesCursor::new(snapshot);
    let page: Vec<_> = std::iter::from_fn(|| cursor.next_visible().unwrap())
        .skip(1)
        .take(2)
        .collect();
    assert_eq!(page, [DataPoint::new(11, 11.5), DataPoint::new(13, 13.0)]);
}

#[test]
fn snapshot_in_memory_series_sources_release_shard_locks_without_select_wrapper() {
    let storage = Arc::new(live_storage(512));

    let query_metric = "snapshot_query_metric";
    let query_labels = vec![Label::new("host", "query")];
    let rows = (0..192i64)
        .map(|ts| {
            Row::with_labels(
                query_metric,
                query_labels.clone(),
                DataPoint::new(ts, ts as f64),
            )
        })
        .collect::<Vec<_>>();
    storage.insert_rows(&rows).unwrap();

    let query_series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing(query_metric, &query_labels)
        .unwrap()
        .series_id;
    let target_shard = ChunkStorage::series_shard_idx(query_series_id);

    let writer_metric = "snapshot_writer_metric";
    let writer_labels = (0..1024usize)
        .find_map(|idx| {
            let labels = vec![Label::new("host", format!("writer-{idx}"))];
            storage
                .insert_rows(&[Row::with_labels(
                    writer_metric,
                    labels.clone(),
                    DataPoint::new(10_000, 10_000.0),
                )])
                .unwrap();
            let series_id = storage
                .catalog
                .registry
                .read()
                .resolve_existing(writer_metric, &labels)
                .unwrap()
                .series_id;
            (ChunkStorage::series_shard_idx(series_id) == target_shard).then_some(labels)
        })
        .expect("expected same-shard writer series");

    let snapshot_storage = Arc::clone(&storage);
    let (snapshot_ready_tx, snapshot_ready_rx) = mpsc::channel();
    let (snapshot_release_tx, snapshot_release_rx) = mpsc::channel();
    let snapshot_thread = thread::spawn(move || {
        let snapshot = snapshot_storage
            .snapshot_in_memory_series_sources(
                query_series_id,
                &ReadRange::new(0, 256),
                &mut Default::default(),
            )
            .unwrap();
        snapshot_ready_tx
            .send(snapshot.active_point_count())
            .unwrap();
        snapshot_release_rx.recv().unwrap();
    });

    let point_count = snapshot_ready_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("snapshot did not complete");
    assert_eq!(point_count, 192);
    assert_eq!(
        storage
            .observability_snapshot()
            .query
            .merge_path_shard_snapshots_total,
        1
    );

    let writer_storage = Arc::clone(&storage);
    let (writer_tx, writer_rx) = mpsc::channel();
    let writer_thread = thread::spawn(move || {
        let result = (|| -> Result<()> {
            for offset in 1..=32i64 {
                writer_storage.insert_rows(&[Row::with_labels(
                    writer_metric,
                    writer_labels.clone(),
                    DataPoint::new(10_000 + offset, (10_000 + offset) as f64),
                )])?;
            }
            Ok(())
        })();
        writer_tx.send(result).unwrap();
    });

    let writer_result = writer_rx
        .recv_timeout(Duration::from_millis(500))
        .expect("writer should progress after snapshot creation");
    assert!(writer_result.is_ok());

    snapshot_release_tx.send(()).unwrap();
    writer_thread.join().unwrap();
    snapshot_thread.join().unwrap();
}

#[test]
fn iterated_and_full_reads_match_for_persisted_and_active_exact_duplicates() {
    let temp_dir = TempDir::new().unwrap();
    let storage = persistent_numeric_storage(temp_dir.path(), 4);
    let labels = vec![Label::new("host", "equivalent")];

    storage
        .insert_rows(&[
            Row::with_labels("cpu", labels.clone(), DataPoint::new(1, 1.0)),
            Row::with_labels("cpu", labels.clone(), DataPoint::new(2, 2.0)),
        ])
        .unwrap();
    storage.flush_all_active().unwrap();
    assert!(storage.persist_segment().unwrap());

    storage
        .insert_rows(&[
            Row::with_labels("cpu", labels.clone(), DataPoint::new(2, 2.0)),
            Row::with_labels("cpu", labels.clone(), DataPoint::new(3, 3.0)),
        ])
        .unwrap();

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing("cpu", &labels)
        .unwrap()
        .series_id;

    let mut cursor = storage.series_cursor(series_id, 0, 10).unwrap();
    let mut merge_points = Vec::new();
    while let Some(point) = cursor.next_visible().unwrap() {
        merge_points.push(point);
    }
    let iterated = storage
        .query_iter("cpu", crate::QueryOptions::new(0, 10).with_labels(labels))
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(iterated, merge_points);
    assert_eq!(
        merge_points,
        vec![
            DataPoint::new(1, 1.0),
            DataPoint::new(2, 2.0),
            DataPoint::new(3, 3.0),
        ]
    );

    storage.close().unwrap();
}
