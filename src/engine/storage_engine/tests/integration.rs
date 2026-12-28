//! Integration tests for tsink.

use crate::engine::wal::{FramedWal, SeriesDefinitionFrame};
use crate::{
    Config, DataPoint, Label, MetricSeries, QueryOptions, Row, SeriesMatcher, SeriesSelection,
    TimestampPrecision, TsinkError, WalSyncMode, WriteAcknowledgement,
};
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tempfile::TempDir;

#[test]
fn test_basic_insert_and_select() {
    let storage = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    let rows = vec![
        Row::new("metric1", DataPoint::new(1000, 1.0)),
        Row::new("metric1", DataPoint::new(1001, 2.0)),
        Row::new("metric1", DataPoint::new(1002, 3.0)),
    ];

    storage.insert_rows(&rows).unwrap();

    let points = storage.select("metric1", &[], 1000, 1003).unwrap();
    assert_eq!(points.len(), 3);
    assert_eq!(points[0].value_as_f64().unwrap_or(f64::NAN), 1.0);
    assert_eq!(points[1].value_as_f64().unwrap_or(f64::NAN), 2.0);
    assert_eq!(points[2].value_as_f64().unwrap_or(f64::NAN), 3.0);
}

#[test]
fn test_labeled_metrics() {
    let storage = Config::new().build().unwrap();

    let labels1 = vec![Label::new("host", "server1")];
    let labels2 = vec![Label::new("host", "server2")];

    let rows = vec![
        Row::with_labels("cpu", labels1.clone(), DataPoint::new(1000, 10.0)),
        Row::with_labels("cpu", labels2.clone(), DataPoint::new(1000, 20.0)),
    ];

    storage.insert_rows(&rows).unwrap();

    let points1 = storage.select("cpu", &labels1, 999, 1001).unwrap();
    assert_eq!(points1.len(), 1);
    assert_eq!(points1[0].value_as_f64().unwrap_or(f64::NAN), 10.0);

    let points2 = storage.select("cpu", &labels2, 999, 1001).unwrap();
    assert_eq!(points2.len(), 1);
    assert_eq!(points2[0].value_as_f64().unwrap_or(f64::NAN), 20.0);
}

#[test]
fn test_no_data_points_error() {
    let storage = Config::new().build().unwrap();

    let result = storage.select("nonexistent", &[], 1000, 2000);
    assert!(result.is_ok());
    assert_eq!(result.unwrap().len(), 0);
}

#[test]
fn test_invalid_time_range() {
    let storage = Config::new().build().unwrap();

    let result = storage.select("metric", &[], 2000, 1000);
    assert!(matches!(result, Err(TsinkError::InvalidTimeRange { .. })));
}

#[test]
fn test_empty_metric_name() {
    let storage = Config::new().build().unwrap();

    let result = storage.select("", &[], 1000, 2000);
    assert!(matches!(result, Err(TsinkError::MetricRequired)));
}

#[test]
fn test_insert_rejects_empty_metric_name() {
    let storage = Config::new().build().unwrap();

    let result = storage.insert_rows(&[Row::new("", DataPoint::new(1000, 1.0))]);
    assert!(matches!(result, Err(TsinkError::MetricRequired)));
}

#[test]
fn test_insert_rejects_overlong_metric_name() {
    let storage = Config::new().build().unwrap();
    let metric = "m".repeat(u16::MAX as usize + 1);

    let result = storage.insert_rows(&[Row::new(metric.clone(), DataPoint::new(1000, 1.0))]);
    assert!(matches!(result, Err(TsinkError::InvalidMetricName(_))));

    let result = storage.select(&metric, &[], 0, 2000);
    assert!(matches!(result, Err(TsinkError::InvalidMetricName(_))));
}

#[test]
fn test_persistence() {
    let temp_dir = TempDir::new().unwrap();
    let data_path = temp_dir.path();

    {
        let storage = Config::new().with_data_path(data_path).build().unwrap();

        let rows = vec![
            Row::new("persistent_metric", DataPoint::new(1000, 100.0)),
            Row::new("persistent_metric", DataPoint::new(1001, 101.0)),
        ];

        storage.insert_rows(&rows).unwrap();
        storage.close().unwrap();
    }

    {
        let storage = Config::new().with_data_path(data_path).build().unwrap();

        let points = storage.select("persistent_metric", &[], 999, 1002).unwrap();
        assert_eq!(points.len(), 2);
        assert_eq!(points[0].value_as_f64().unwrap_or(f64::NAN), 100.0);
        assert_eq!(points[1].value_as_f64().unwrap_or(f64::NAN), 101.0);
    }
}

#[test]
fn test_snapshot_and_restore_recover_live_data() {
    let temp_dir = TempDir::new().unwrap();
    let source_path = temp_dir.path().join("source");
    let snapshot_path = temp_dir.path().join("snapshot");
    let restore_path = temp_dir.path().join("restore");

    {
        let storage = Config::new()
            .with_data_path(&source_path)
            .with_chunk_points(4096)
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .build()
            .unwrap();

        storage
            .insert_rows(&[
                Row::new("snapshot_metric", DataPoint::new(1, 11.0)),
                Row::new("snapshot_metric", DataPoint::new(2, 22.0)),
            ])
            .unwrap();

        storage.snapshot(&snapshot_path).unwrap();
        storage.close().unwrap();
    }

    Config::restore_from_snapshot(&snapshot_path, &restore_path).unwrap();

    let restored = Config::new()
        .with_data_path(&restore_path)
        .with_chunk_points(4096)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    let points = restored.select("snapshot_metric", &[], 0, 10).unwrap();
    assert_eq!(
        points,
        vec![DataPoint::new(1, 11.0), DataPoint::new(2, 22.0)]
    );
    restored.close().unwrap();
}

#[test]
fn test_restore_from_snapshot_preserves_existing_target_contents() {
    let temp_dir = TempDir::new().unwrap();
    let source_path = temp_dir.path().join("source");
    let snapshot_path = temp_dir.path().join("snapshot");
    let target_path = temp_dir.path().join("target");

    {
        let storage = Config::new()
            .with_data_path(&source_path)
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .build()
            .unwrap();
        storage
            .insert_rows(&[Row::new("restored_metric", DataPoint::new(1, 1.0))])
            .unwrap();
        storage.snapshot(&snapshot_path).unwrap();
        storage.close().unwrap();
    }

    {
        let storage = Config::new()
            .with_data_path(&target_path)
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .build()
            .unwrap();
        storage
            .insert_rows(&[Row::new("old_metric", DataPoint::new(1, 9.0))])
            .unwrap();
        storage.close().unwrap();
    }

    let err = Config::restore_from_snapshot(&snapshot_path, &target_path).unwrap_err();
    assert!(matches!(err, TsinkError::InvalidConfiguration(_)));
    let existing = Config::new()
        .with_data_path(&target_path)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();
    assert_eq!(
        existing.select("old_metric", &[], 0, 10).unwrap(),
        [DataPoint::new(1, 9.0)]
    );
    existing.close().unwrap();
    let target_path = temp_dir.path().join("fresh");
    Config::restore_from_snapshot(&snapshot_path, &target_path).unwrap();

    let restored = Config::new()
        .with_data_path(&target_path)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    let restored_points = restored.select("restored_metric", &[], 0, 10).unwrap();
    assert_eq!(restored_points, vec![DataPoint::new(1, 1.0)]);
    let old_points = restored.select("old_metric", &[], 0, 10).unwrap();
    assert!(old_points.is_empty());

    restored.close().unwrap();
}

#[test]
fn test_snapshot_and_restore_preserve_blob_types() {
    let temp_dir = TempDir::new().unwrap();
    let source_path = temp_dir.path().join("source");
    let snapshot_path = temp_dir.path().join("snapshot");
    let restore_path = temp_dir.path().join("restore");

    {
        let storage = Config::new()
            .with_data_path(&source_path)
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .build()
            .unwrap();

        storage
            .insert_rows(&[
                Row::new("mixed_blobs", DataPoint::new(1, vec![0, 0xff, 1])),
                Row::new("mixed_blobs", DataPoint::new(2, "ok")),
            ])
            .unwrap();

        storage.snapshot(&snapshot_path).unwrap();
        storage.close().unwrap();
    }

    Config::restore_from_snapshot(&snapshot_path, &restore_path).unwrap();

    let restored = Config::new()
        .with_data_path(&restore_path)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    let points = restored.select("mixed_blobs", &[], 0, 10).unwrap();
    assert_eq!(
        points,
        vec![DataPoint::new(1, vec![0, 0xff, 1]), DataPoint::new(2, "ok")]
    );
    restored.close().unwrap();
}

#[test]
fn test_snapshot_requires_persistent_storage() {
    let storage = Config::new().build().unwrap();
    let temp_dir = TempDir::new().unwrap();
    let snapshot_path = temp_dir.path().join("snapshot");

    let err = storage.snapshot(&snapshot_path).unwrap_err();
    assert!(matches!(err, TsinkError::InvalidConfiguration(_)));
}

#[cfg(unix)]
#[test]
fn test_snapshot_rejects_dangling_symlink_destination() {
    let temp_dir = TempDir::new().unwrap();
    let data_path = temp_dir.path().join("data");
    let snapshot_path = temp_dir.path().join("snapshot-link");
    symlink(
        temp_dir.path().join("missing-snapshot-target"),
        &snapshot_path,
    )
    .unwrap();

    let storage = Config::new().with_data_path(&data_path).build().unwrap();
    let err = storage.snapshot(&snapshot_path).unwrap_err();

    assert!(matches!(err, TsinkError::InvalidConfiguration(_)));
}

#[cfg(unix)]
#[test]
fn test_restore_rejects_symlink_snapshot_path() {
    let temp_dir = TempDir::new().unwrap();
    let real_snapshot = temp_dir.path().join("real-snapshot");
    let snapshot_link = temp_dir.path().join("snapshot-link");
    let restore_path = temp_dir.path().join("restore");

    fs::create_dir_all(&real_snapshot).unwrap();
    symlink(&real_snapshot, &snapshot_link).unwrap();

    let err = Config::restore_from_snapshot(&snapshot_link, &restore_path).unwrap_err();

    assert!(matches!(err, TsinkError::InvalidConfiguration(_)));
}

#[test]
fn test_out_of_order_inserts() {
    let storage = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    let rows = vec![
        Row::new("metric", DataPoint::new(1002, 3.0)),
        Row::new("metric", DataPoint::new(1000, 1.0)),
        Row::new("metric", DataPoint::new(1001, 2.0)),
    ];

    storage.insert_rows(&rows).unwrap();

    let points = storage.select("metric", &[], 999, 1003).unwrap();
    assert_eq!(points.len(), 3);

    assert_eq!(points[0].timestamp, 1000);
    assert_eq!(points[1].timestamp, 1001);
    assert_eq!(points[2].timestamp, 1002);
}

#[test]
fn test_future_data_is_not_expired_by_partition_age() {
    let storage = Config::new()
        .with_retention(Duration::from_secs(1))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let future_ts = now + 24 * 3600;
    storage
        .insert_rows(&[Row::new("future_metric", DataPoint::new(future_ts, 1.0))])
        .unwrap();

    thread::sleep(Duration::from_secs(2));

    let points = storage.select("future_metric", &[], 0, i64::MAX).unwrap();
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].timestamp, future_ts);
}

#[test]
fn test_far_future_write_does_not_reject_current_data_or_hide_history() {
    let storage = Config::new()
        .with_retention(Duration::from_secs(12 * 3600))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let current = now;
    let older = now - 60;
    let future = now + 30 * 24 * 3600;

    storage
        .insert_rows(&[Row::new("future_skew_metric", DataPoint::new(future, 3.0))])
        .unwrap();
    storage
        .insert_rows(&[
            Row::new("future_skew_metric", DataPoint::new(older, 1.0)),
            Row::new("future_skew_metric", DataPoint::new(current, 2.0)),
        ])
        .unwrap();

    assert_eq!(
        storage
            .select("future_skew_metric", &[], older - 1, future + 1)
            .unwrap(),
        vec![
            DataPoint::new(older, 1.0),
            DataPoint::new(current, 2.0),
            DataPoint::new(future, 3.0),
        ]
    );

    let snapshot = storage.observability_snapshot();
    assert_eq!(snapshot.retention.max_observed_timestamp, Some(future));
    assert_eq!(
        snapshot.retention.recency_reference_timestamp,
        Some(current)
    );
    assert_eq!(snapshot.retention.future_skew_points_total, 1);
    assert_eq!(snapshot.retention.future_skew_max_timestamp, Some(future));
}

#[test]
fn test_full_delete_recomputes_retention_reference_across_series() {
    let storage = Config::new()
        .with_retention_future_skew(Duration::from_secs(900))
        .with_retention(Duration::from_secs(60))
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .build()
        .unwrap();

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let hidden = now - 30;
    let anchor = now + 31;
    let hidden_labels = vec![Label::new("host", "hidden")];
    let anchor_labels = vec![Label::new("host", "anchor")];

    storage
        .insert_rows(&[Row::with_labels(
            "delete_retention_metric",
            hidden_labels.clone(),
            DataPoint::new(hidden, 1.0),
        )])
        .unwrap();
    storage
        .insert_rows(&[Row::with_labels(
            "delete_retention_metric",
            anchor_labels.clone(),
            DataPoint::new(anchor, 2.0),
        )])
        .unwrap();

    assert!(storage
        .select(
            "delete_retention_metric",
            &hidden_labels,
            hidden - 1,
            anchor + 1
        )
        .unwrap()
        .is_empty());
    assert_eq!(
        storage
            .observability_snapshot()
            .retention
            .recency_reference_timestamp,
        Some(anchor)
    );

    storage
        .mask_series(
            &SeriesSelection::new()
                .with_metric("delete_retention_metric")
                .with_matcher(SeriesMatcher::equal("host", "anchor")),
        )
        .unwrap();

    assert!(storage
        .observability_snapshot()
        .retention
        .recency_reference_timestamp
        .is_some_and(|ts| ts < anchor));
    assert_eq!(
        storage
            .select(
                "delete_retention_metric",
                &hidden_labels,
                hidden - 1,
                anchor + 1
            )
            .unwrap(),
        vec![DataPoint::new(hidden, 1.0)]
    );
    assert!(storage
        .select(
            "delete_retention_metric",
            &anchor_labels,
            hidden - 1,
            anchor + 1
        )
        .unwrap()
        .is_empty());
}

#[test]
fn test_concurrent_writes() {
    let storage = Arc::new(
        Config::new()
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .build()
            .unwrap(),
    );

    let test_timestamp = 1_000_000;
    let test_row = vec![Row::new(
        "test_metric",
        DataPoint::new(test_timestamp, 42.0),
    )];
    storage.insert_rows(&test_row).unwrap();

    let test_points = storage
        .select("test_metric", &[], test_timestamp - 1, test_timestamp + 1)
        .unwrap();
    assert_eq!(test_points.len(), 1);
    assert_eq!(test_points[0].value_as_f64().unwrap_or(f64::NAN), 42.0);

    let mut handles = vec![];
    let base_timestamp = 2_000_000;

    for i in 0..10 {
        let storage = storage.clone();
        let handle = thread::spawn(move || {
            let rows = vec![Row::new(
                "concurrent_metric",
                DataPoint::new(base_timestamp + i as i64, i as f64),
            )];
            storage.insert_rows(&rows).unwrap();
        });
        handles.push(handle);
    }

    for handle in handles {
        handle.join().unwrap();
    }

    let points = storage
        .select(
            "concurrent_metric",
            &[],
            base_timestamp - 1,
            base_timestamp + 20,
        )
        .unwrap_or_else(|e| {
            panic!("Failed to find data for concurrent_metric: {:?}", e);
        });

    assert_eq!(points.len(), 10, "Expected 10 points for concurrent_metric");

    let mut values: Vec<f64> = points
        .iter()
        .map(|p| p.value_as_f64().unwrap_or(f64::NAN))
        .collect();
    values.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let expected: Vec<f64> = (0..10).map(|i| i as f64).collect();
    assert_eq!(values, expected);
}

#[test]
fn test_with_max_writers_zero_allows_writes() {
    let storage = Config::new()
        .with_max_writers(0)
        .with_write_timeout(Duration::from_millis(5))
        .build()
        .unwrap();

    let result = storage.insert_rows(&[Row::new("auto_workers", DataPoint::new(1, 1.0))]);
    assert!(
        result.is_ok(),
        "with_max_writers(0) should auto-detect workers instead of timing out"
    );
}

#[test]
fn test_operations_after_close_return_storage_closed() {
    let storage = Config::new().build().unwrap();
    storage
        .insert_rows(&[Row::new("closed_metric", DataPoint::new(1, 1.0))])
        .unwrap();
    storage.close().unwrap();

    assert!(matches!(
        storage.insert_rows(&[Row::new("closed_metric", DataPoint::new(2, 2.0))]),
        Err(TsinkError::StorageClosed)
    ));
    assert!(matches!(
        storage.select("closed_metric", &[], 0, 10),
        Err(TsinkError::StorageClosed)
    ));
    assert!(matches!(
        storage.select_all("closed_metric", 0, 10),
        Err(TsinkError::StorageClosed)
    ));
    assert!(matches!(
        storage.select_with_options("closed_metric", QueryOptions::new(0, 10)),
        Err(TsinkError::StorageClosed)
    ));
    assert!(matches!(
        storage.list_metrics(),
        Err(TsinkError::StorageClosed)
    ));
    assert!(matches!(storage.close(), Err(TsinkError::StorageClosed)));
}

#[test]
fn test_select_returns_sorted_points() {
    let storage = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_partition_duration(Duration::from_secs(2))
        .with_durability(crate::Durability::NoWal)
        .build()
        .unwrap();

    let rows = vec![
        Row::new("sorted_metric", DataPoint::new(5, 1.0)),
        Row::new("sorted_metric", DataPoint::new(1, 2.0)),
        Row::new("sorted_metric", DataPoint::new(3, 3.0)),
    ];

    storage.insert_rows(&rows).unwrap();

    let points = storage
        .select("sorted_metric", &[], 0, 10)
        .expect("select should succeed");

    assert_eq!(points.len(), 3);
    assert!(points.windows(2).all(|w| w[0].timestamp <= w[1].timestamp));
}

#[test]
fn test_persistence_with_existing_partitions_still_allows_writes() {
    let temp_dir = TempDir::new().unwrap();

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_partition_duration(Duration::from_secs(1))
            .build()
            .unwrap();

        storage
            .insert_rows(&[
                Row::new("persist", DataPoint::new(0, 1.0)),
                Row::new("persist", DataPoint::new(2, 2.0)),
            ])
            .unwrap();
        storage.close().unwrap();
    }

    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_partition_duration(Duration::from_secs(1))
        .build()
        .unwrap();

    storage
        .insert_rows(&[Row::new("persist", DataPoint::new(3, 3.0))])
        .unwrap();

    let mut live_points = storage.select("persist", &[], 0, 10).unwrap();
    live_points.sort_by_key(|p| p.timestamp);
    assert!(
        live_points
            .iter()
            .any(|p| p.timestamp == 3 && (p.value_as_f64().unwrap_or(f64::NAN) - 3.0).abs() < 1e-12),
        "newly inserted point should be present before close"
    );
    storage.close().unwrap();

    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_partition_duration(Duration::from_secs(1))
        .with_durability(crate::Durability::NoWal)
        .build()
        .unwrap();

    let points = storage.select("persist", &[], 0, 10).unwrap();
    assert!(
        points
            .iter()
            .any(|p| p.timestamp == 3 && (p.value_as_f64().unwrap_or(f64::NAN) - 3.0).abs() < 1e-12),
        "newly inserted point should survive close/reopen even with existing disk partitions"
    );
}

#[test]
fn test_list_metrics_deduplicates_across_disk_memory_and_wal() {
    let temp_dir = TempDir::new().unwrap();

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_partition_duration(Duration::from_secs(1))
            .build()
            .unwrap();

        storage
            .insert_rows(&[
                Row::new("cpu", DataPoint::new(10, 1.0)),
                Row::with_labels(
                    "http_requests",
                    vec![Label::new("status", "200"), Label::new("method", "GET")],
                    DataPoint::new(11, 2.0),
                ),
            ])
            .unwrap();
        storage.close().unwrap();
    }

    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_partition_duration(Duration::from_secs(1))
        .build()
        .unwrap();

    storage
        .insert_rows(&[
            Row::new("cpu", DataPoint::new(12, 3.0)),
            Row::with_labels(
                "queue_depth",
                vec![Label::new("queue", "critical")],
                DataPoint::new(13, 4.0),
            ),
        ])
        .unwrap();

    let metrics = storage.list_metrics().unwrap();
    let expected = vec![
        MetricSeries {
            name: "cpu".to_string(),
            labels: Vec::new(),
        },
        MetricSeries {
            name: "http_requests".to_string(),
            labels: vec![Label::new("method", "GET"), Label::new("status", "200")],
        },
        MetricSeries {
            name: "queue_depth".to_string(),
            labels: vec![Label::new("queue", "critical")],
        },
    ];

    assert_eq!(metrics, expected);
}

#[test]
fn test_list_metrics_ignores_runtime_wal_only_series() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let wal_only_metric = "wal_only_metric";
    let wal_only_labels = vec![Label::new("source", "wal")];

    {
        let wal = FramedWal::open(temp_dir.path().join("wal"), WalSyncMode::PerAppend).unwrap();
        wal.append_series_definition(&SeriesDefinitionFrame {
            series_id: 4242,
            metric: wal_only_metric.to_string(),
            labels: wal_only_labels.clone(),
        })
        .unwrap();
    }

    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_partition_duration(Duration::from_secs(1))
        .build()
        .unwrap();

    let metrics = storage.list_metrics().unwrap();
    assert!(metrics.is_empty());

    storage.close().unwrap();
}

#[test]
fn listing_ignores_uncommitted_series_definitions() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Seconds);
    let wal_only_metric = "wal_only_metric";
    let wal_only_labels = vec![Label::new("source", "wal")];

    {
        let wal = FramedWal::open(temp_dir.path().join("wal"), WalSyncMode::PerAppend).unwrap();
        wal.append_series_definition(&SeriesDefinitionFrame {
            series_id: 4242,
            metric: wal_only_metric.to_string(),
            labels: wal_only_labels.clone(),
        })
        .unwrap();
    }

    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_partition_duration(Duration::from_secs(1))
        .build()
        .unwrap();

    let metrics = storage.list_metrics().unwrap();
    assert!(metrics.is_empty());

    storage.close().unwrap();
}

#[test]
fn test_build_with_new_data_path_and_wal_disabled() {
    let temp_dir = TempDir::new().unwrap();
    let data_path = temp_dir.path().join("fresh-data-path");

    let storage = Config::new()
        .with_data_path(&data_path)
        .with_durability(crate::Durability::NoWal)
        .build()
        .unwrap();

    storage
        .insert_rows(&[Row::new("fresh_metric", DataPoint::new(1, 1.0))])
        .unwrap();
    let points = storage.select("fresh_metric", &[], 0, 10).unwrap();
    assert_eq!(points.len(), 1);
}

#[test]
fn disabling_wal_requires_clean_recovery_before_reenable() {
    let temp_dir = TempDir::new().unwrap();
    super::identify_fixture(temp_dir.path(), TimestampPrecision::Nanoseconds);
    let dir = temp_dir.path().join("wal");
    {
        let wal = FramedWal::open(&dir, WalSyncMode::PerAppend).unwrap();
        wal.append_series_definition(&SeriesDefinitionFrame {
            series_id: 1,
            metric: "pending".into(),
            labels: vec![],
        })
        .unwrap();
    }
    let result = Config::new()
        .with_durability(crate::Durability::NoWal)
        .open(temp_dir.path());
    assert!(matches!(result, Err(TsinkError::InvalidConfiguration(_))));
    let db = Config::new().open(temp_dir.path()).unwrap();
    db.insert("fresh_metric", 6, 6.0).unwrap();
    db.close().unwrap();
    let storage = Config::new()
        .with_durability(crate::Durability::NoWal)
        .open(temp_dir.path())
        .unwrap();
    assert_eq!(
        storage.query("fresh_metric").collect().unwrap(),
        vec![DataPoint::new(6, 6.0)]
    );
    storage.close().unwrap();
    let reopened = Config::new().open(temp_dir.path()).unwrap();
    assert!(reopened.query("pending").collect().unwrap().is_empty());
    assert_eq!(
        reopened.query("fresh_metric").collect().unwrap(),
        vec![DataPoint::new(6, 6.0)]
    );
}

#[test]
fn test_insert_rejects_oversized_labels_even_with_struct_literal() {
    let storage = Config::new().build().unwrap();
    let oversized = Label {
        name: "k".to_string(),
        value: "x".repeat(crate::label::MAX_LABEL_VALUE_LEN + 1),
    };

    let err = storage
        .insert_rows(&[Row::with_labels(
            "oversized_label_metric",
            vec![oversized],
            DataPoint::new(1, 1.0),
        )])
        .unwrap_err();
    assert!(matches!(err, TsinkError::InvalidLabel(_)));
}

#[test]
fn test_wal_buffer_size_zero_still_recovers() {
    let temp_dir = TempDir::new().unwrap();

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_wal_buffer_size(0)
            .build()
            .unwrap();

        storage
            .insert_rows(&[Row::new("zero_buf_wal", DataPoint::new(1, 1.0))])
            .unwrap();
    }

    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_wal_buffer_size(0)
        .build()
        .unwrap();

    let points = storage.select("zero_buf_wal", &[], 0, 10).unwrap();
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].timestamp, 1);
    assert!((points[0].value_as_f64().unwrap_or(f64::NAN) - 1.0).abs() < 1e-12);
}

#[test]
fn test_drop_without_close_persists_when_wal_disabled() {
    let temp_dir = TempDir::new().unwrap();

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_durability(crate::Durability::NoWal)
            .build()
            .unwrap();

        storage
            .insert_rows(&[Row::new("drop_persist_metric", DataPoint::new(1, 1.0))])
            .unwrap();
    }

    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_durability(crate::Durability::NoWal)
        .build()
        .unwrap();

    let points = storage.select("drop_persist_metric", &[], 0, 10).unwrap();
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].timestamp, 1);
    assert!((points[0].value_as_f64().unwrap_or(f64::NAN) - 1.0).abs() < 1e-12);
    storage.close().unwrap();
}

#[test]
fn test_wal_sync_mode_can_be_switched() {
    for mode in [
        crate::Durability::Periodic(Duration::from_millis(250)),
        crate::Durability::Sync,
    ] {
        let temp_dir = TempDir::new().unwrap();

        {
            let storage = Config::new()
                .with_data_path(temp_dir.path())
                .with_durability(mode)
                .build()
                .unwrap();

            storage
                .insert_rows(&[Row::new("sync_mode_metric", DataPoint::new(1, 1.0))])
                .unwrap();
            storage.close().unwrap();
        }

        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_durability(mode)
            .build()
            .unwrap();

        let points = storage.select("sync_mode_metric", &[], 0, 10).unwrap();
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].timestamp, 1);
        assert!((points[0].value_as_f64().unwrap_or(f64::NAN) - 1.0).abs() < 1e-12);
    }
}

#[test]
fn writes_are_volatile_without_wal() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_durability(crate::Durability::NoWal)
        .build()
        .unwrap();

    let result = storage
        .insert_rows_impl(&[Row::new("volatile_write", DataPoint::new(1, 1.0))])
        .unwrap();

    assert_eq!(result, WriteAcknowledgement::Volatile);
}

#[test]
fn wal_acknowledgement_matches_sync_policy() {
    for (mode, expected) in [
        (crate::Durability::Sync, WriteAcknowledgement::Durable),
        (
            crate::Durability::Periodic(Duration::from_secs(3600)),
            WriteAcknowledgement::Appended,
        ),
    ] {
        let temp_dir = TempDir::new().unwrap();
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_durability(mode)
            .build()
            .unwrap();

        let result = storage
            .insert_rows_impl(&[Row::new("ack_write", DataPoint::new(1, 1.0))])
            .unwrap();

        assert_eq!(result, expected);
    }
}

#[test]
fn concurrent_writers_report_the_boundary_of_each_batch() -> crate::Result<()> {
    for (mode, expected) in [
        (crate::Durability::NoWal, WriteAcknowledgement::Volatile),
        (crate::Durability::Sync, WriteAcknowledgement::Durable),
        (
            crate::Durability::Periodic(Duration::from_secs(3600)),
            WriteAcknowledgement::Appended,
        ),
    ] {
        let root = TempDir::new()?;
        let storage = Config::new()
            .with_data_path(root.path())
            .with_max_writers(4)
            .with_durability(mode)
            .build()?;
        let start = std::sync::Barrier::new(4);
        thread::scope(|scope| {
            for writer in 0..4 {
                let storage = &storage;
                let start = &start;
                scope.spawn(move || {
                    let metric = format!("ack_{writer}");
                    start.wait();
                    for ts in 0..8_i64 {
                        let row = Row::new(&metric, DataPoint::new(ts, ts));
                        assert_eq!(
                            storage.insert_rows_impl(&[row]).unwrap(),
                            expected,
                            "{mode:?}"
                        );
                    }
                });
            }
        });

        // An empty batch has no work to synchronize, even with a pending tail.
        assert_eq!(
            storage.insert_rows_impl(&[])?,
            WriteAcknowledgement::Durable
        );
        if let Some(wal) = &storage.persisted.wal {
            assert_eq!(
                wal.sync_pending(),
                expected == WriteAcknowledgement::Appended
            );
        }
        storage.sync()?;
        storage.close()?;
        let reopened = Config::new()
            .with_data_path(root.path())
            .with_durability(mode)
            .build()?;
        let points: Vec<_> = (0..8_i64).map(|ts| DataPoint::new(ts, ts)).collect();
        for writer in 0..4 {
            assert_eq!(
                reopened.select(&format!("ack_{writer}"), &[], 0, 8)?,
                points
            );
        }
    }
    Ok(())
}

#[test]
fn close_preserves_unrelated_files_in_the_database_root() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .build()
        .unwrap();

    storage
        .insert_rows(&[Row::new("close_flush", DataPoint::new(1, 1.0))])
        .unwrap();

    let note = temp_dir.path().join("notes.txt");
    fs::write(&note, b"keep").unwrap();
    storage.close().unwrap();
    assert_eq!(fs::read(note).unwrap(), b"keep");
}

#[test]
fn test_close_failure_can_be_retried_on_same_handle() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .build()
        .unwrap();

    storage
        .insert_rows(&[Row::new("close_retry", DataPoint::new(1, 1.0))])
        .unwrap();

    let numeric_lane_root = temp_dir.path().join("lane_numeric");
    // Preserve committed metadata while denying access to the lane.
    let parked = temp_dir.path().join("parked");
    {
        let _gate = storage.compaction_gate();
        fs::rename(&numeric_lane_root, &parked).unwrap();
        fs::write(&numeric_lane_root, b"conflict").unwrap();
    }

    let first_close_err = storage.close().unwrap_err();
    super::assert_io_error(first_close_err, std::io::ErrorKind::NotADirectory);

    // Failed close wakes the flush worker with a sealed row. Exclude
    // segment publication while the lane is missing during each swap.
    {
        let _gate = storage.compaction_gate();
        fs::remove_file(&numeric_lane_root).unwrap();
        fs::rename(&parked, &numeric_lane_root).unwrap();
    }
    storage.close().unwrap();

    let reopened = Config::new()
        .with_data_path(temp_dir.path())
        .build()
        .unwrap();
    let points = reopened.select("close_retry", &[], 0, 10).unwrap();
    assert_eq!(points, vec![DataPoint::new(1, 1.0)]);
}

#[test]
fn test_select_across_multiple_partitions_persistent() {
    let temp_dir = TempDir::new().unwrap();

    let storage = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_partition_duration(Duration::from_secs(2))
        .with_data_path(temp_dir.path())
        .build()
        .unwrap();

    let rows = vec![
        Row::new("multi_part", DataPoint::new(10, 1.0)),
        Row::new("multi_part", DataPoint::new(13, 2.0)),
        Row::new("multi_part", DataPoint::new(11, 3.0)),
    ];
    storage.insert_rows(&rows).unwrap();
    storage.close().unwrap();

    let storage = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_partition_duration(Duration::from_secs(2))
        .with_data_path(temp_dir.path())
        .build()
        .unwrap();

    let points = storage.select("multi_part", &[], 0, 20).unwrap();
    assert_eq!(
        points.len(),
        3,
        "should read all points across partitions, got {:?}",
        points
    );
    assert!(points.windows(2).all(|w| w[0].timestamp <= w[1].timestamp));
}

#[test]
fn test_close_persists_partitions_with_same_time_bounds_without_overwrite() {
    let temp_dir = TempDir::new().unwrap();

    {
        let storage = Config::new()
            .with_data_path(temp_dir.path())
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_partition_duration(Duration::from_secs(1))
            .with_durability(crate::Durability::NoWal)
            .build()
            .unwrap();

        storage
            .insert_rows(&[Row::new("collision_metric", DataPoint::new(10, 1.0))])
            .unwrap();
        storage
            .insert_rows(&[Row::new("collision_metric", DataPoint::new(10, 2.0))])
            .unwrap();
        storage.close().unwrap();
    }

    let count_segments_in_level = |level: &str| -> usize {
        fs::read_dir(
            temp_dir
                .path()
                .join("lane_numeric")
                .join("segments")
                .join(level),
        )
        .ok()
        .map(|entries| {
            entries
                .filter_map(|entry| entry.ok())
                .filter(|entry| {
                    entry
                        .file_name()
                        .to_str()
                        .map(|name| name.starts_with("seg-"))
                        .unwrap_or(false)
                })
                .count()
        })
        .unwrap_or(0)
    };
    let l0_segment_dirs = count_segments_in_level("L0");
    let l1_segment_dirs = count_segments_in_level("L1");
    let l2_segment_dirs = count_segments_in_level("L2");
    let segment_dirs = l0_segment_dirs + l1_segment_dirs + l2_segment_dirs;
    assert!(
        segment_dirs >= 1,
        "expected at least one segment directory across levels, got {segment_dirs} (L0={l0_segment_dirs}, L1={l1_segment_dirs}, L2={l2_segment_dirs})"
    );

    let storage = Config::new()
        .with_data_path(temp_dir.path())
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_partition_duration(Duration::from_secs(1))
        .with_durability(crate::Durability::NoWal)
        .build()
        .unwrap();

    let points = storage.select("collision_metric", &[], 0, 20).unwrap();
    assert_eq!(points.len(), 2);
    assert!(points
        .iter()
        .any(|p| (p.value_as_f64().unwrap_or(f64::NAN) - 1.0).abs() < 1e-12));
    assert!(points
        .iter()
        .any(|p| (p.value_as_f64().unwrap_or(f64::NAN) - 2.0).abs() < 1e-12));
}

#[test]
fn read_many_and_read_metric_capture_before_decoding_any_series() -> crate::Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};

    for by_metric in [false, true] {
        let dir = TempDir::new()?;
        let storage = Config::new().with_data_path(dir.path()).build()?;
        let pair = |t: i64| {
            ["a", "b"].map(|room| {
                Row::with_labels(
                    "temperature",
                    vec![Label::new("room", room)],
                    DataPoint::new(t, t),
                )
            })
        };
        storage.insert_rows(&pair(1))?;
        storage.flush()?;
        let keys = storage.list_metrics()?;
        let writer = Arc::downgrade(&storage);
        let fired = Arc::new(AtomicBool::new(false));
        let once = Arc::clone(&fired);
        storage.set_query_persisted_chunk_decode_hook(move || {
            if !once.swap(true, Ordering::SeqCst) {
                writer.upgrade().unwrap().insert_rows(&pair(2)).unwrap();
            }
        });
        let results: Vec<_> = if by_metric {
            storage
                .select_all("temperature", 0, 3)?
                .into_iter()
                .map(|s| s.points)
                .collect()
        } else {
            storage
                .select_many(&keys, 0, 3)?
                .into_iter()
                .map(|s| s.points)
                .collect()
        };
        storage.clear_query_persisted_chunk_decode_hook();
        assert!(fired.load(Ordering::SeqCst));
        assert_eq!(results, vec![vec![DataPoint::new(1, 1_i64)]; 2]);
        assert!(storage
            .select_many(&keys, 0, 3)?
            .iter()
            .all(|s| s.points.len() == 2));
        storage.close()?;
    }
    Ok(())
}

#[test]
fn default_retention_ignores_a_fast_sensor_even_in_the_same_batch() -> crate::Result<()> {
    let db = Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_current_time_override_for_tests(1000)
        .with_retention(Duration::from_secs(60))
        .in_memory()?;
    assert_eq!(db.stats().retention_cutoff, Some(940));
    db.insert_batch(&[
        Row::new("lab", DataPoint::new(940, 20.0)),
        Row::new("hall", DataPoint::new(1120, 21.0)),
    ])?;
    assert_eq!(db.stats().retention_cutoff, Some(940));
    assert_eq!(db.series(&SeriesSelection::new())?.len(), 2);
    assert_eq!(db.delete(&SeriesSelection::new())?.matched_series, 2);
    assert!(db.series(&SeriesSelection::new())?.is_empty());
    db.close()
}

#[test]
fn periodic_wal_sync_commits_idle_writes_before_a_head_flush() -> crate::Result<()> {
    use std::time::Instant;
    let dir = TempDir::new()?;
    let db = Config::new()
        .with_durability(crate::Durability::Periodic(Duration::from_millis(100)))
        .with_data_path(dir.path())
        .build()?;
    for n in 1..=2_i64 {
        db.insert_rows(&[Row::new("sensor", DataPoint::new(n, n))])?;
        let deadline = Instant::now() + Duration::from_secs(3);
        while db.stats().wal_sync_pending {
            assert!(Instant::now() < deadline, "idle write was not synchronized");
            std::thread::sleep(Duration::from_millis(5));
        }
        let wal = db.persisted.wal.as_ref().unwrap();
        assert_eq!(
            wal.current_durable_highwater(),
            wal.current_published_highwater()
        );
        assert_eq!(db.stats().segments, 0);
    }
    // Do not let normal close or a later append be the durability boundary.
    db.stop_workers_and_release()?;
    let reopened = crate::Database::open(dir.path())?;
    assert_eq!(
        reopened.query("sensor").collect()?,
        [DataPoint::new(1, 1_i64), DataPoint::new(2, 2_i64)]
    );
    reopened.close()
}
