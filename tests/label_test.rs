use tempfile::TempDir;
use tsink::{Config, DataPoint, Label, Row};

#[test]
fn test_select_all_with_multiple_labels() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Config::new().open(temp_dir.path()).unwrap();

    let rows1 = vec![
        Row::with_labels(
            "cpu_usage",
            vec![
                Label::new("host", "server1"),
                Label::new("region", "us-west"),
            ],
            DataPoint::new(1000, 10.0),
        ),
        Row::with_labels(
            "cpu_usage",
            vec![
                Label::new("host", "server1"),
                Label::new("region", "us-west"),
            ],
            DataPoint::new(2000, 20.0),
        ),
    ];
    storage.insert_batch(&rows1).unwrap();

    let rows2 = vec![
        Row::with_labels(
            "cpu_usage",
            vec![
                Label::new("host", "server2"),
                Label::new("region", "us-east"),
            ],
            DataPoint::new(1500, 15.0),
        ),
        Row::with_labels(
            "cpu_usage",
            vec![
                Label::new("host", "server2"),
                Label::new("region", "us-east"),
            ],
            DataPoint::new(2500, 25.0),
        ),
    ];
    storage.insert_batch(&rows2).unwrap();

    let rows3 = vec![Row::with_labels(
        "cpu_usage",
        vec![Label::new("host", "server3")],
        DataPoint::new(1200, 12.0),
    )];
    storage.insert_batch(&rows3).unwrap();

    let all_results = select_all(&storage, "cpu_usage", 0, 3000).unwrap();

    assert_eq!(
        all_results.len(),
        3,
        "Should have 3 different label combinations"
    );

    let total_points: usize = all_results.iter().map(|(_, points)| points.len()).sum();
    assert_eq!(total_points, 5, "Should have 5 total data points");

    let mut found_server1 = false;
    let mut found_server2 = false;
    let mut found_server3 = false;

    for (labels, points) in &all_results {
        if labels
            .iter()
            .any(|l| l.name == "host" && l.value == "server1")
        {
            found_server1 = true;
            assert_eq!(points.len(), 2);
            assert!(labels
                .iter()
                .any(|l| l.name == "region" && l.value == "us-west"));
        } else if labels
            .iter()
            .any(|l| l.name == "host" && l.value == "server2")
        {
            found_server2 = true;
            assert_eq!(points.len(), 2);
            assert!(labels
                .iter()
                .any(|l| l.name == "region" && l.value == "us-east"));
        } else if labels
            .iter()
            .any(|l| l.name == "host" && l.value == "server3")
        {
            found_server3 = true;
            assert_eq!(points.len(), 1);
            assert_eq!(labels.len(), 1);
        }
    }

    assert!(found_server1, "Should find server1 data");
    assert!(found_server2, "Should find server2 data");
    assert!(found_server3, "Should find server3 data");
}

#[test]
fn test_select_all_no_labels() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Config::new().open(temp_dir.path()).unwrap();

    let rows = vec![
        Row::new("temperature", DataPoint::new(1000, 20.0)),
        Row::new("temperature", DataPoint::new(2000, 22.0)),
        Row::new("temperature", DataPoint::new(3000, 21.0)),
    ];
    storage.insert_batch(&rows).unwrap();

    let all_results = select_all(&storage, "temperature", 0, 4000).unwrap();

    assert_eq!(
        all_results.len(),
        1,
        "Should have 1 label combination (no labels)"
    );

    let (labels, points) = &all_results[0];
    assert!(labels.is_empty(), "Should have no labels");
    assert_eq!(points.len(), 3, "Should have 3 data points");
}

#[test]
fn test_select_all_mixed_labels_and_no_labels() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Config::new().open(temp_dir.path()).unwrap();

    let rows1 = vec![
        Row::new("requests", DataPoint::new(1000, 100.0)),
        Row::new("requests", DataPoint::new(2000, 110.0)),
    ];
    storage.insert_batch(&rows1).unwrap();

    let rows2 = vec![Row::with_labels(
        "requests",
        vec![Label::new("endpoint", "/api/core")],
        DataPoint::new(1500, 150.0),
    )];
    storage.insert_batch(&rows2).unwrap();

    let all_results = select_all(&storage, "requests", 0, 3000).unwrap();

    assert_eq!(
        all_results.len(),
        2,
        "Should have 2 different label combinations"
    );

    let mut found_unlabeled = false;
    let mut found_labeled = false;

    for (labels, points) in &all_results {
        if labels.is_empty() {
            found_unlabeled = true;
            assert_eq!(points.len(), 2);
        } else {
            found_labeled = true;
            assert_eq!(points.len(), 1);
            assert_eq!(labels[0].name, "endpoint");
            assert_eq!(labels[0].value, "/api/core");
        }
    }

    assert!(found_unlabeled, "Should find unlabeled data");
    assert!(found_labeled, "Should find labeled data");
}

#[test]
fn test_select_with_empty_labels_returns_only_unlabeled_series() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Config::new().open(temp_dir.path()).unwrap();

    storage
        .insert_batch(&[
            Row::new("requests", DataPoint::new(1000, 100.0)),
            Row::new("requests", DataPoint::new(2000, 110.0)),
            Row::with_labels(
                "requests",
                vec![Label::new("endpoint", "/api/core")],
                DataPoint::new(1500, 150.0),
            ),
        ])
        .unwrap();

    let unlabeled = storage.query("requests").range(0..3000).collect().unwrap();
    assert_eq!(unlabeled.len(), 2);
    assert_eq!(unlabeled[0].timestamp, 1000);
    assert_eq!(unlabeled[1].timestamp, 2000);

    let labeled = storage
        .query("requests")
        .labels(&[Label::new("endpoint", "/api/core")])
        .range(0..3000)
        .collect()
        .unwrap();
    assert_eq!(labeled.len(), 1);
    assert_eq!(labeled[0].timestamp, 1500);
}

#[test]
fn test_select_with_empty_labels_returns_empty_when_only_labeled_series_exist() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Config::new().open(temp_dir.path()).unwrap();

    storage
        .insert_batch(&[
            Row::with_labels(
                "requests",
                vec![Label::new("endpoint", "/api/core")],
                DataPoint::new(1000, 100.0),
            ),
            Row::with_labels(
                "requests",
                vec![Label::new("endpoint", "/api/admin")],
                DataPoint::new(2000, 200.0),
            ),
        ])
        .unwrap();

    let unlabeled = storage.query("requests").range(0..3000).collect().unwrap();
    assert!(unlabeled.is_empty());
}

#[test]
fn test_select_all_nonexistent_metric() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Config::new().open(temp_dir.path()).unwrap();

    let rows = vec![Row::new("existing_metric", DataPoint::new(1000, 1.0))];
    storage.insert_batch(&rows).unwrap();

    let all_results = select_all(&storage, "nonexistent", 0, 2000).unwrap();

    assert!(
        all_results.is_empty(),
        "Should return empty results for non-existent metric"
    );
}

#[test]
fn test_select_all_time_range_filtering() {
    let temp_dir = TempDir::new().unwrap();
    let storage = Config::new().open(temp_dir.path()).unwrap();

    let rows = vec![
        Row::with_labels(
            "metric",
            vec![Label::new("type", "A")],
            DataPoint::new(1000, 10.0),
        ),
        Row::with_labels(
            "metric",
            vec![Label::new("type", "A")],
            DataPoint::new(2000, 20.0),
        ),
        Row::with_labels(
            "metric",
            vec![Label::new("type", "A")],
            DataPoint::new(3000, 30.0),
        ),
        Row::with_labels(
            "metric",
            vec![Label::new("type", "B")],
            DataPoint::new(1500, 15.0),
        ),
        Row::with_labels(
            "metric",
            vec![Label::new("type", "B")],
            DataPoint::new(2500, 25.0),
        ),
    ];
    storage.insert_batch(&rows).unwrap();

    let all_results = select_all(&storage, "metric", 1200, 2700).unwrap();

    assert_eq!(all_results.len(), 2, "Should have both label sets");

    for (labels, points) in &all_results {
        if labels.iter().any(|l| l.value == "A") {
            assert_eq!(points.len(), 1);
            assert_eq!(points[0].timestamp, 2000);
        } else if labels.iter().any(|l| l.value == "B") {
            assert_eq!(points.len(), 2);
            assert_eq!(points[0].timestamp, 1500);
            assert_eq!(points[1].timestamp, 2500);
        }
    }
}

// Discover only series with a point in range, then read them in the same order.
fn select_all(
    db: &tsink::Database,
    metric: &str,
    start: i64,
    end: i64,
) -> tsink::Result<Vec<(Vec<Label>, Vec<DataPoint>)>> {
    let series = db.series(
        &tsink::SeriesSelection::new()
            .with_metric(metric)
            .with_time_range(start, end),
    )?;
    db.read_many(&series, start..end).map(|rows| {
        rows.into_iter()
            .map(|row| (row.series.labels, row.points))
            .collect()
    })
}
