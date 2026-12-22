use std::fs;
use tempfile::TempDir;
use tsink::{Config, DataPoint, Row};

#[test]
fn test_memory_mapped_bounds_checking() {
    let temp_dir = TempDir::new().unwrap();
    {
        let storage = Config::new().open(temp_dir.path()).unwrap();

        let rows = vec![
            Row::new("test_metric", DataPoint::new(1000, 1.0)),
            Row::new("test_metric", DataPoint::new(2000, 2.0)),
            Row::new("test_metric", DataPoint::new(3000, 3.0)),
        ];
        storage.insert_batch(&rows).unwrap();
        storage.close().unwrap();
    }

    let segments_root = temp_dir
        .path()
        .canonicalize()
        .unwrap()
        .join("lane_numeric")
        .join("segments")
        .join("L0");
    let segment_dir = fs::read_dir(segments_root)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .find(|path| {
            path.is_dir()
                && path
                    .file_name()
                    .and_then(|s| s.to_str())
                    .map(|name| name.starts_with("seg-"))
                    .unwrap_or(false)
        })
        .expect("expected at least one persisted segment");

    let chunks_file = segment_dir.join("chunks.bin");
    let good = fs::read(&chunks_file).unwrap();
    for size in [0, 1, good.len() - 1] {
        fs::write(&chunks_file, &good[..size]).unwrap();
        let error = Config::new().open(temp_dir.path()).err().unwrap();
        assert!(
            matches!(error, tsink::TsinkError::DataCorruption(_)),
            "{error}"
        );
        assert!(
            error
                .to_string()
                .contains(&segment_dir.display().to_string()),
            "{error}"
        );
        assert_eq!(fs::read(&chunks_file).unwrap(), &good[..size]);
    }
    fs::write(&chunks_file, good).unwrap();
    let storage = Config::new().open(temp_dir.path()).unwrap();
    assert_eq!(
        storage
            .query("test_metric")
            .range(0..4000)
            .collect()
            .unwrap(),
        vec![
            DataPoint::new(1000, 1.0),
            DataPoint::new(2000, 2.0),
            DataPoint::new(3000, 3.0)
        ]
    );
    storage.close().unwrap();
}

#[test]
fn test_large_offset_bounds_check() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Config::new()
        .with_partition_duration(std::time::Duration::from_secs(1))
        .open(temp_dir.path())
        .unwrap();

    let mut rows = Vec::new();
    for i in 0..200 {
        rows.push(Row::new(
            format!("metric_{}", i % 10),
            DataPoint::new(i as i64 * 1000, i as f64),
        ));
    }
    storage.insert_batch(&rows).unwrap();

    let result = storage
        .query("metric_0")
        .range(i64::MIN..i64::MAX)
        .collect();
    assert!(result.is_ok());
}

#[test]
fn test_empty_partition_handling() {
    let temp_dir = TempDir::new().unwrap();

    let data_dir = temp_dir.path().join("p-0-1000");
    fs::create_dir_all(&data_dir).unwrap();
    fs::write(data_dir.join("data"), []).unwrap();

    let meta = r#"{
        "min_timestamp": 0,
        "max_timestamp": 1000,
        "num_data_points": 0,
        "metrics": {},
        "timestamp_precision": "Nanoseconds",
        "created_at": {"secs_since_epoch": 0, "nanos_since_epoch": 0}
    }"#;
    fs::write(data_dir.join("meta.json"), meta).unwrap();

    assert!(matches!(
        Config::default().open(temp_dir.path()),
        Err(tsink::TsinkError::UnsupportedFormat(_))
    ));
    assert_eq!(
        fs::read_to_string(data_dir.join("meta.json")).unwrap(),
        meta
    );
    assert_eq!(fs::read_dir(temp_dir.path()).unwrap().count(), 1);
}

#[test]
fn test_malformed_metadata_handling() {
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().join("p-0-1000");
    fs::create_dir_all(&data_dir).unwrap();

    fs::write(data_dir.join("meta.json"), b"not valid json").unwrap();
    fs::write(data_dir.join("data"), vec![0u8; 100]).unwrap();

    let storage = Config::new().open(temp_dir.path());

    assert!(matches!(
        storage,
        Err(tsink::TsinkError::UnsupportedFormat(_))
    ));
    assert_eq!(fs::read(data_dir.join("data")).unwrap(), vec![0; 100]);
    assert_eq!(fs::read_dir(temp_dir.path()).unwrap().count(), 1);
}
