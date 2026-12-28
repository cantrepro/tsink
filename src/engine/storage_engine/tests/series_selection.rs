use super::*;

mod postings;
mod reads;
mod time_range;

#[test]
fn select_uses_exact_label_match_with_postings_candidates() {
    let storage = ChunkStorage::new(2, None);
    let short = vec![Label::new("host", "a")];
    let long = vec![Label::new("host", "a"), Label::new("region", "us")];

    storage
        .insert_rows(&[
            Row::with_labels("cpu", short.clone(), DataPoint::new(1, 1.0)),
            Row::with_labels("cpu", long.clone(), DataPoint::new(1, 10.0)),
        ])
        .unwrap();

    let points_short = storage.select("cpu", &short, 0, 10).unwrap();
    let points_long = storage.select("cpu", &long, 0, 10).unwrap();

    assert_eq!(points_short, vec![DataPoint::new(1, 1.0)]);
    assert_eq!(points_long, vec![DataPoint::new(1, 10.0)]);
}

#[test]
fn select_series_supports_matcher_intersections() {
    let storage = ChunkStorage::new(2, None);
    storage
        .insert_rows(&[
            Row::with_labels(
                "cpu",
                vec![Label::new("host", "a"), Label::new("region", "use1")],
                DataPoint::new(1, 1.0),
            ),
            Row::with_labels(
                "cpu",
                vec![Label::new("host", "b"), Label::new("region", "usw2")],
                DataPoint::new(1, 2.0),
            ),
            Row::with_labels(
                "memory",
                vec![Label::new("host", "a"), Label::new("region", "use1")],
                DataPoint::new(1, 3.0),
            ),
        ])
        .unwrap();

    let selected = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("host", "a"))
                .with_matcher(SeriesMatcher::regex_match("region", "use.*")),
        )
        .unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].name, "cpu");
    assert_eq!(
        selected[0].labels,
        vec![Label::new("host", "a"), Label::new("region", "use1")]
    );

    let not_equal = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::not_equal("host", "a")),
        )
        .unwrap();
    assert_eq!(not_equal.len(), 1);
    assert_eq!(
        not_equal[0].labels,
        vec![Label::new("host", "b"), Label::new("region", "usw2")]
    );
}

#[test]
fn select_series_racing_revival_write_does_not_prune_materialized_series() {
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::thread;

    let temp_dir = TempDir::new().unwrap();
    let storage = Arc::new(live_numeric_storage_with_config(
        temp_dir.path(),
        TimestampPrecision::Seconds,
        8,
        20,
        Duration::from_secs(5),
    ));
    let metric = "select_series_revival_race";
    let labels = vec![Label::new("host", "a")];
    storage
        .insert_rows(&[Row::with_labels(
            metric,
            labels.clone(),
            DataPoint::new(20, 1.0),
        )])
        .unwrap();
    storage.set_current_time_override(30);

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing(metric, &labels)
        .unwrap()
        .series_id;
    assert_eq!(storage.materialized_series_snapshot(), vec![series_id]);

    let entered_hook = Arc::new(Barrier::new(2));
    let release_hook = Arc::new(Barrier::new(2));
    storage.set_metadata_live_series_pre_prune_hook({
        let entered_hook = Arc::clone(&entered_hook);
        let release_hook = Arc::clone(&release_hook);
        move || {
            entered_hook.wait();
            release_hook.wait();
        }
    });

    let reader_storage = Arc::clone(&storage);
    let reader_metric = metric.to_string();
    let reader = thread::spawn(move || {
        reader_storage.select_series(
            &SeriesSelection::new()
                .with_metric(&reader_metric)
                .with_matcher(SeriesMatcher::equal("host", "a")),
        )
    });

    entered_hook.wait();
    storage
        .insert_rows(&[Row::with_labels(
            metric,
            labels.clone(),
            DataPoint::new(30, 2.0),
        )])
        .unwrap();
    release_hook.wait();

    let reader_result = reader.join().unwrap();
    assert!(reader_result.is_ok());
    storage.clear_metadata_live_series_pre_prune_hook();

    assert_eq!(storage.materialized_series_snapshot(), vec![series_id]);
    assert_eq!(
        storage
            .select_series(
                &SeriesSelection::new()
                    .with_metric(metric)
                    .with_matcher(SeriesMatcher::equal("host", "a")),
            )
            .unwrap(),
        vec![MetricSeries {
            name: metric.to_string(),
            labels,
        }],
    );
}

#[test]
fn select_series_treats_missing_labels_as_empty_strings() {
    let storage = ChunkStorage::new(2, None);
    let missing_zone = vec![Label::new("host", "a")];
    let with_zone = vec![Label::new("host", "b"), Label::new("zone", "use1")];

    storage
        .insert_rows(&[
            Row::with_labels("cpu", missing_zone.clone(), DataPoint::new(1, 1.0)),
            Row::with_labels("cpu", with_zone.clone(), DataPoint::new(1, 2.0)),
        ])
        .unwrap();

    let equal_empty = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("zone", "")),
        )
        .unwrap();
    assert_eq!(equal_empty.len(), 1);
    assert_eq!(equal_empty[0].labels, missing_zone);

    let not_equal_empty = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::not_equal("zone", "")),
        )
        .unwrap();
    assert_eq!(not_equal_empty.len(), 1);
    assert_eq!(not_equal_empty[0].labels, with_zone);
}

#[test]
fn select_series_handles_regex_matchers_that_match_or_reject_empty_labels() {
    let storage = ChunkStorage::new(2, None);
    let missing_zone = vec![Label::new("host", "a")];
    let with_zone = vec![Label::new("host", "b"), Label::new("zone", "use1")];

    storage
        .insert_rows(&[
            Row::with_labels("cpu", missing_zone.clone(), DataPoint::new(1, 1.0)),
            Row::with_labels("cpu", with_zone.clone(), DataPoint::new(1, 2.0)),
        ])
        .unwrap();

    let regex_matches_empty = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_match("zone", ".*")),
        )
        .unwrap();
    assert_eq!(regex_matches_empty.len(), 2);

    let regex_rejects_empty = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_no_match("zone", ".*")),
        )
        .unwrap();
    assert!(regex_rejects_empty.is_empty());

    let regex_requires_present_value = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_match("zone", ".+")),
        )
        .unwrap();
    assert_eq!(regex_requires_present_value.len(), 1);
    assert_eq!(regex_requires_present_value[0].labels, with_zone);

    let regex_keeps_missing = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_no_match("zone", ".+")),
        )
        .unwrap();
    assert_eq!(regex_keeps_missing.len(), 1);
    assert_eq!(regex_keeps_missing[0].labels, missing_zone);
}

fn seeded_cpu_rows(
    count: usize,
    target: usize,
    target_labels: &[Label],
    jobs: usize,
    tenants: usize,
) -> Vec<Row> {
    (0..count)
        .map(|idx| {
            let labels = if idx == target {
                target_labels.to_vec()
            } else {
                vec![
                    Label::new("instance", format!("instance-{idx:04}")),
                    Label::new("job", format!("job-{:02}", idx % jobs)),
                    Label::new("tenant", format!("tenant-{:02}", idx % tenants)),
                ]
            };
            Row::with_labels("cpu", labels, DataPoint::new(idx as i64, idx as f64))
        })
        .collect()
}

#[test]
fn select_series_exact_seeded_regex_filter_avoids_live_series_snapshot() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let storage = ChunkStorage::new(2, None);
    let target_labels = vec![
        Label::new("instance", "instance-0128"),
        Label::new("job", "job-08"),
        Label::new("tenant", "tenant-00"),
    ];

    let rows = seeded_cpu_rows(256, 128, &target_labels, 32, 8);
    storage.insert_rows(&rows).unwrap();

    let snapshots = Arc::new(AtomicUsize::new(0));
    let all_series_postings = Arc::new(AtomicUsize::new(0));
    storage.set_metadata_live_series_snapshot_hook(count_calls(&snapshots));
    storage.set_metadata_all_series_postings_hook(count_calls(&all_series_postings));

    let selected = storage
        .select_series(
            &SeriesSelection::new()
                .with_matcher(SeriesMatcher::regex_match("job", "job-(08|09)"))
                .with_matcher(SeriesMatcher::equal("instance", "instance-0128")),
        )
        .unwrap();

    assert_eq!(
        selected,
        vec![MetricSeries {
            name: "cpu".to_string(),
            labels: target_labels,
        }],
    );
    assert_eq!(
        snapshots.load(Ordering::SeqCst),
        0,
        "exact postings seeds should avoid snapshotting all live series for regex refinements",
    );

    assert_eq!(all_series_postings.load(Ordering::SeqCst), 0);
    storage.clear_metadata_live_series_snapshot_hook();
    storage.clear_metadata_all_series_postings_hook();
}

#[test]
fn select_series_exact_seeded_negative_filter_avoids_live_series_snapshot() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let storage = ChunkStorage::new(2, None);
    let target_labels = vec![
        Label::new("instance", "instance-0064"),
        Label::new("job", "job-07"),
        Label::new("tenant", "tenant-00"),
    ];

    let rows = seeded_cpu_rows(192, 64, &target_labels, 24, 6);
    storage.insert_rows(&rows).unwrap();

    let snapshots = Arc::new(AtomicUsize::new(0));
    let all_series_postings = Arc::new(AtomicUsize::new(0));
    storage.set_metadata_live_series_snapshot_hook(count_calls(&snapshots));
    storage.set_metadata_all_series_postings_hook(count_calls(&all_series_postings));

    let selected = storage
        .select_series(
            &SeriesSelection::new()
                .with_matcher(SeriesMatcher::equal("instance", "instance-0064"))
                .with_matcher(SeriesMatcher::not_equal("job", "job-99")),
        )
        .unwrap();

    assert_eq!(
        selected,
        vec![MetricSeries {
            name: "cpu".to_string(),
            labels: target_labels,
        }],
    );
    assert_eq!(
        snapshots.load(Ordering::SeqCst),
        0,
        "exact postings seeds should avoid snapshotting all live series for negative refinements",
    );

    assert_eq!(all_series_postings.load(Ordering::SeqCst), 0);
    storage.clear_metadata_live_series_snapshot_hook();
    storage.clear_metadata_all_series_postings_hook();
}

#[test]
fn select_series_broad_regex_filter_avoids_live_series_snapshot() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let storage = ChunkStorage::new(2, None);
    let rows = (0..128usize)
        .map(|idx| {
            Row::with_labels(
                "cpu",
                vec![
                    Label::new("instance", format!("instance-{idx:04}")),
                    Label::new("job", format!("job-{:02}", idx % 32)),
                    Label::new("tenant", format!("tenant-{:02}", idx % 4)),
                ],
                DataPoint::new(1_000 + idx as i64, idx as f64),
            )
        })
        .collect::<Vec<_>>();
    storage.insert_rows(&rows).unwrap();

    let snapshots = Arc::new(AtomicUsize::new(0));
    let all_series_postings = Arc::new(AtomicUsize::new(0));
    storage.set_metadata_live_series_snapshot_hook(count_calls(&snapshots));
    storage.set_metadata_all_series_postings_hook(count_calls(&all_series_postings));

    let selected = storage
        .select_series(
            &SeriesSelection::new().with_matcher(SeriesMatcher::regex_match("job", "job-(08|09)")),
        )
        .unwrap();

    assert_eq!(selected.len(), 8);
    assert!(selected.iter().all(|series| {
        series
            .labels
            .iter()
            .find(|label| label.name == "job")
            .is_some_and(|label| label.value == "job-08" || label.value == "job-09")
    }));
    assert_eq!(
        snapshots.load(Ordering::SeqCst),
        0,
        "broad regex selectors should seed from indexed label presence instead of snapshotting all live series",
    );
    assert_eq!(
        all_series_postings.load(Ordering::SeqCst),
        0,
        "broad regex selectors should not materialize the global all-series bitmap",
    );

    storage.clear_metadata_live_series_snapshot_hook();
    storage.clear_metadata_all_series_postings_hook();
}

#[test]
fn select_series_broad_negative_regex_filter_avoids_live_series_snapshot() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let storage = ChunkStorage::new(2, None);
    let rows = (0..64usize)
        .map(|idx| {
            let mut labels = vec![Label::new("instance", format!("instance-{idx:04}"))];
            if idx % 2 == 0 {
                labels.push(Label::new("job", format!("job-{:02}", idx % 8)));
            }
            Row::with_labels(
                "cpu",
                labels,
                DataPoint::new(1_000 + idx as i64, idx as f64),
            )
        })
        .collect::<Vec<_>>();
    storage.insert_rows(&rows).unwrap();

    let snapshots = Arc::new(AtomicUsize::new(0));
    let all_series_seeds = Arc::new(AtomicUsize::new(0));
    let all_series_postings = Arc::new(AtomicUsize::new(0));
    storage.set_metadata_live_series_snapshot_hook(count_calls(&snapshots));
    storage.set_metadata_all_series_seed_hook(count_calls(&all_series_seeds));
    storage.set_metadata_all_series_postings_hook(count_calls(&all_series_postings));

    let selected = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_no_match("job", "job-(03|04)")),
        )
        .unwrap();

    assert_eq!(selected.len(), 56);
    assert!(selected.iter().all(|series| {
        series
            .labels
            .iter()
            .find(|label| label.name == "job")
            .is_none_or(|label| label.value != "job-03" && label.value != "job-04")
    }));
    assert_eq!(
        snapshots.load(Ordering::SeqCst),
        0,
        "broad negative selectors should use indexed candidates instead of snapshotting all live series",
    );
    assert_eq!(
        all_series_seeds.load(Ordering::SeqCst),
        0,
        "broad negative selectors should not fall back to an all-series seed",
    );
    assert_eq!(
        all_series_postings.load(Ordering::SeqCst),
        0,
        "broad negative selectors should stay on indexed rejection paths instead of materializing all-series postings",
    );

    storage.clear_metadata_live_series_snapshot_hook();
    storage.clear_metadata_all_series_seed_hook();
    storage.clear_metadata_all_series_postings_hook();
}

#[test]
fn all_series_lookup_and_seed_reporting_have_distinct_lock_boundaries() -> crate::Result<()> {
    use std::sync::mpsc;

    let storage = Arc::new(ChunkStorage::new(2, None));
    storage.insert_rows(&[Row::new("cpu", DataPoint::new(1, 1.0))])?;
    let (sender, events) = mpsc::channel();
    let weak = Arc::downgrade(&storage);
    let lookup = sender.clone();
    storage.set_metadata_all_series_postings_hook(move || {
        let storage = weak.upgrade().unwrap();
        assert!(storage.catalog.registry.try_write().is_none());
        assert!(storage.persisted.persisted_index.try_write().is_none());
        lookup.send("lookup").unwrap();
    });
    let weak = Arc::downgrade(&storage);
    storage.set_metadata_all_series_seed_hook(move || {
        let storage = weak.upgrade().unwrap();
        assert!(storage.persisted.persisted_index.try_write().is_some());
        assert!(storage.catalog.registry.try_write().is_some());
        sender.send("seed").unwrap();
    });

    // An unknown label matches every key here, but the seed is the matcher.
    let absent = SeriesSelection::new().with_matcher(SeriesMatcher::equal("absent", ""));
    assert_eq!(storage.select_series(&absent)?.len(), 1);
    assert_eq!(events.try_iter().collect::<Vec<_>>(), ["lookup"]);
    assert_eq!(storage.select_series(&SeriesSelection::new())?.len(), 1);
    assert_eq!(events.try_iter().collect::<Vec<_>>(), ["lookup", "seed"]);
    storage.clear_metadata_all_series_postings_hook();
    storage.clear_metadata_all_series_seed_hook();
    Ok(())
}

#[test]
fn select_series_without_metric_or_matchers_reports_all_series_seed() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let storage = ChunkStorage::new(2, None);
    storage
        .insert_rows(&[
            Row::with_labels(
                "cpu",
                vec![Label::new("instance", "instance-0000")],
                DataPoint::new(1_000, 1.0),
            ),
            Row::with_labels(
                "mem",
                vec![Label::new("instance", "instance-0001")],
                DataPoint::new(1_001, 2.0),
            ),
            Row::with_labels(
                "disk",
                vec![Label::new("instance", "instance-0002")],
                DataPoint::new(1_002, 3.0),
            ),
        ])
        .unwrap();

    let all_series_seeds = Arc::new(AtomicUsize::new(0));
    storage.set_metadata_all_series_seed_hook(count_calls(&all_series_seeds));

    let selected = storage.select_series(&SeriesSelection::new()).unwrap();

    assert_eq!(selected.len(), 3);
    assert_eq!(
        all_series_seeds.load(Ordering::SeqCst),
        1,
        "unseeded selectors should report the all-series metadata fallback",
    );

    storage.clear_metadata_all_series_seed_hook();
}

#[test]
fn list_metrics_high_cardinality_avoids_live_series_snapshot() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let storage = ChunkStorage::new(2, None);
    let series_count = 8_192usize;
    let rows = (0..series_count)
        .map(|idx| {
            let mut labels = vec![
                Label::new("instance", format!("instance-{idx:06}")),
                Label::new("tenant", format!("tenant-{:02}", idx % 8)),
            ];
            if idx % 3 != 0 {
                labels.push(Label::new("job", format!("job-{:02}", idx % 32)));
            }
            Row::with_labels(
                "cpu",
                labels,
                DataPoint::new(1_000 + idx as i64, idx as f64),
            )
        })
        .collect::<Vec<_>>();
    storage.insert_rows(&rows).unwrap();

    let snapshots = Arc::new(AtomicUsize::new(0));
    storage.set_metadata_live_series_snapshot_hook(count_calls(&snapshots));

    let listed = storage.list_metrics().unwrap();

    assert_eq!(listed.len(), series_count);
    assert_eq!(
        snapshots.load(Ordering::SeqCst),
        0,
        "list_metrics should page through materialized metadata instead of snapshotting all live series",
    );

    storage.clear_metadata_live_series_snapshot_hook();
}

#[test]
fn select_series_broad_empty_matching_regex_avoids_all_series_seed() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let storage = ChunkStorage::new(2, None);
    let rows = (0..96usize)
        .map(|idx| {
            let mut labels = vec![Label::new("instance", format!("instance-{idx:04}"))];
            if idx % 3 != 0 {
                labels.push(Label::new("job", format!("job-{:02}", idx % 12)));
            }
            Row::with_labels(
                "cpu",
                labels,
                DataPoint::new(1_000 + idx as i64, idx as f64),
            )
        })
        .collect::<Vec<_>>();
    storage.insert_rows(&rows).unwrap();

    let all_series_seeds = Arc::new(AtomicUsize::new(0));
    let all_series_postings = Arc::new(AtomicUsize::new(0));
    storage.set_metadata_all_series_seed_hook(count_calls(&all_series_seeds));
    storage.set_metadata_all_series_postings_hook(count_calls(&all_series_postings));

    let selected = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_match("job", ".*")),
        )
        .unwrap();

    assert_eq!(selected.len(), rows.len());
    assert_eq!(
        all_series_seeds.load(Ordering::SeqCst),
        0,
        "empty-matching broad regex selectors should seed from indexed postings instead of all-series fallback",
    );
    assert_eq!(
        all_series_postings.load(Ordering::SeqCst),
        0,
        "empty-matching broad regex selectors should not materialize the global all-series bitmap",
    );

    storage.clear_metadata_all_series_seed_hook();
    storage.clear_metadata_all_series_postings_hook();
}

#[test]
fn select_series_literal_name_label_negative_regex_stays_on_indexed_metadata_path() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let storage = ChunkStorage::new(2, None);
    storage
        .insert_rows(&[
            Row::with_labels(
                "cpu",
                vec![Label::new("__name__", "instance-0000")],
                DataPoint::new(1_000, 1.0),
            ),
            Row::with_labels(
                "mem",
                vec![Label::new("__name__", "instance-0001")],
                DataPoint::new(1_001, 2.0),
            ),
            Row::with_labels(
                "disk",
                vec![Label::new("__name__", "instance-0002")],
                DataPoint::new(1_002, 3.0),
            ),
            Row::with_labels(
                "io",
                vec![Label::new("__name__", "instance-0003")],
                DataPoint::new(1_003, 4.0),
            ),
        ])
        .unwrap();

    let all_series_seeds = Arc::new(AtomicUsize::new(0));
    storage.set_metadata_all_series_seed_hook(count_calls(&all_series_seeds));

    let selected = storage
        .select_series(
            &SeriesSelection::new().with_matcher(SeriesMatcher::regex_no_match(
                "__name__",
                "instance-0000|instance-0001",
            )),
        )
        .unwrap();

    let mut selected_metrics = selected
        .iter()
        .map(|series| series.name.clone())
        .collect::<Vec<_>>();
    selected_metrics.sort();

    assert_eq!(selected_metrics, vec!["disk".to_string(), "io".to_string()]);
    assert_eq!(
        all_series_seeds.load(Ordering::SeqCst),
        0,
        "label negative-regex selectors should stay on indexed metadata paths",
    );

    storage.clear_metadata_all_series_seed_hook();
}

#[test]
fn select_series_high_cardinality_broad_empty_and_negative_matchers_preserve_empty_label_semantics()
{
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);
    let series_count = 8_192usize;
    let rows = (0..series_count)
        .map(|idx| {
            let mut labels = vec![
                Label::new("instance", format!("instance-{idx:06}")),
                Label::new("tenant", format!("tenant-{:02}", idx % 8)),
            ];
            if idx % 4 != 0 {
                labels.push(Label::new("job", format!("job-{idx:04}")));
            }
            Row::with_labels(
                "cpu",
                labels,
                DataPoint::new(1_000 + idx as i64, idx as f64),
            )
        })
        .collect::<Vec<_>>();
    storage.insert_rows(&rows).unwrap();

    let snapshots = Arc::new(AtomicUsize::new(0));
    let all_series_seeds = Arc::new(AtomicUsize::new(0));
    let all_series_postings = Arc::new(AtomicUsize::new(0));
    storage.set_metadata_live_series_snapshot_hook(count_calls(&snapshots));
    storage.set_metadata_all_series_seed_hook(count_calls(&all_series_seeds));
    storage.set_metadata_all_series_postings_hook(count_calls(&all_series_postings));

    let missing_selected = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("job", "")),
        )
        .unwrap();
    let broad_exact_selected = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("tenant", "tenant-03")),
        )
        .unwrap();
    let regex_selected = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_match("job", "job-2[0-9][0-9][0-9]")),
        )
        .unwrap();
    let empty_regex_selected = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_match("job", ".*")),
        )
        .unwrap();
    let negative_selected = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_no_match("job", "job-1[0-9][0-9][0-9]")),
        )
        .unwrap();

    let missing_count = rows.iter().filter(|row| row.labels().len() == 2).count();
    let broad_exact_count = rows
        .iter()
        .filter(|row| {
            row.labels()
                .iter()
                .find(|label| label.name == "tenant")
                .is_some_and(|label| label.value == "tenant-03")
        })
        .count();
    let regex_match_count = rows
        .iter()
        .filter(|row| {
            row.labels()
                .iter()
                .find(|label| label.name == "job")
                .is_some_and(|label| label.value.starts_with("job-2"))
        })
        .count();
    let excluded_present_count = rows
        .iter()
        .filter(|row| {
            row.labels()
                .iter()
                .find(|label| label.name == "job")
                .is_some_and(|label| label.value.starts_with("job-1"))
        })
        .count();

    assert_eq!(missing_selected.len(), missing_count);
    assert!(missing_selected
        .iter()
        .all(|series| { series.labels.iter().all(|label| label.name != "job") }));
    assert_eq!(broad_exact_selected.len(), broad_exact_count);
    assert!(broad_exact_selected.iter().all(|series| {
        series
            .labels
            .iter()
            .find(|label| label.name == "tenant")
            .is_some_and(|label| label.value == "tenant-03")
    }));
    assert_eq!(regex_selected.len(), regex_match_count);
    assert!(regex_selected.iter().all(|series| {
        series
            .labels
            .iter()
            .find(|label| label.name == "job")
            .is_some_and(|label| label.value.starts_with("job-2"))
    }));
    assert_eq!(empty_regex_selected.len(), series_count);
    assert_eq!(
        negative_selected.len(),
        series_count - excluded_present_count
    );
    assert!(negative_selected.iter().all(|series| {
        series
            .labels
            .iter()
            .find(|label| label.name == "job")
            .is_none_or(|label| !label.value.starts_with("job-1"))
    }));
    assert_eq!(
        snapshots.load(Ordering::SeqCst),
        0,
        "high-cardinality broad regex and negative selectors should stay on indexed metadata paths",
    );
    assert_eq!(
        all_series_seeds.load(Ordering::SeqCst),
        0,
        "high-cardinality broad selectors should not fall back to an all-series seed",
    );
    assert_eq!(
        all_series_postings.load(Ordering::SeqCst),
        0,
        "high-cardinality broad selectors should not materialize the global all-series bitmap",
    );

    storage.clear_metadata_live_series_snapshot_hook();
    storage.clear_metadata_all_series_seed_hook();
    storage.clear_metadata_all_series_postings_hook();
}

#[test]
fn select_series_metric_broad_negative_regex_uses_bounded_candidate_scan() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let storage = ChunkStorage::new(2, None);
    let series_count = 8_192usize;
    let rows = (0..series_count)
        .map(|idx| {
            let mut labels = vec![Label::new("instance", format!("instance-{idx:06}"))];
            if idx % 4 != 0 {
                labels.push(Label::new("job", format!("job-{idx:04}")));
            }
            Row::with_labels(
                "cpu",
                labels,
                DataPoint::new(1_000 + idx as i64, idx as f64),
            )
        })
        .collect::<Vec<_>>();
    storage.insert_rows(&rows).unwrap();

    let direct_candidate_scans = Arc::new(AtomicUsize::new(0));
    storage.set_metadata_direct_candidate_scan_hook(count_calls(&direct_candidate_scans));

    let selected = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_no_match("job", "job-1[0-9][0-9][0-9]")),
        )
        .unwrap();

    let excluded_present_count = rows
        .iter()
        .filter(|row| {
            row.labels()
                .iter()
                .find(|label| label.name == "job")
                .is_some_and(|label| label.value.starts_with("job-1"))
        })
        .count();
    assert_eq!(selected.len(), series_count - excluded_present_count);
    assert!(selected.iter().all(|series| {
        series
            .labels
            .iter()
            .find(|label| label.name == "job")
            .is_none_or(|label| !label.value.starts_with("job-1"))
    }));
    assert!(
        direct_candidate_scans.load(Ordering::SeqCst) > 0,
        "metric-seeded broad negative selectors should fall back to bounded candidate scans instead of scanning every postings bucket",
    );

    storage.clear_metadata_direct_candidate_scan_hook();
}

#[test]
fn select_series_rejects_invalid_regex() {
    let storage = ChunkStorage::new(2, None);
    let err = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_match("host", "(")),
        )
        .unwrap_err();
    assert!(matches!(err, TsinkError::InvalidConfiguration(_)));
}

#[test]
fn retention_sweep_reconciles_live_metadata_indexes() {
    let temp_dir = TempDir::new().unwrap();
    let expired_labels = vec![Label::new("host", "expired")];
    let live_labels = vec![Label::new("host", "live")];

    let storage = ChunkStorage::new_with_data_path_and_options(
        1,
        None,
        Some(temp_dir.path().join(NUMERIC_LANE_ROOT)),
        None,
        1,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Seconds,
            retention_window: 5,
            future_skew_window: default_future_skew_window(TimestampPrecision::Seconds),
            retention_enforced: true,
            partition_window: i64::MAX,
            max_active_partition_heads_per_series:
                crate::storage::DEFAULT_MAX_ACTIVE_PARTITION_HEADS_PER_SERIES,
            reject_late_writes: false,
            max_writers: 2,
            write_timeout: Duration::from_secs(1),
            memory_budget_bytes: u64::MAX,
            cardinality_limit: usize::MAX,
            wal_size_limit_bytes: u64::MAX,
            admission_poll_interval: DEFAULT_ADMISSION_POLL_INTERVAL,
            compaction_interval: DEFAULT_COMPACTION_INTERVAL,
            background_threads_enabled: false,
            background_fail_fast: false,
            #[cfg(test)]
            current_time_override: Some(10),
        },
    )
    .unwrap();

    storage
        .insert_rows(&[Row::with_labels(
            "cpu",
            expired_labels.clone(),
            DataPoint::new(10, 1.0),
        )])
        .unwrap();
    storage.flush_all_active().unwrap();
    assert!(storage.persist_segment().unwrap());

    storage.set_current_time_override(40);
    storage
        .insert_rows(&[Row::with_labels(
            "cpu",
            live_labels.clone(),
            DataPoint::new(40, 2.0),
        )])
        .unwrap();

    storage.flush_all_active().unwrap();
    assert!(storage.persist_segment().unwrap());

    assert_eq!(storage.materialized_series_snapshot().len(), 2);
    assert_eq!(storage.sweep_expired_persisted_segments().unwrap(), 1);
    assert_eq!(storage.materialized_series_snapshot().len(), 1);

    assert_eq!(
        storage.list_metrics().unwrap(),
        vec![MetricSeries {
            name: "cpu".to_string(),
            labels: live_labels.clone(),
        }]
    );
    assert_eq!(
        storage
            .select_series(&SeriesSelection::new().with_metric("cpu"))
            .unwrap(),
        vec![MetricSeries {
            name: "cpu".to_string(),
            labels: live_labels,
        }]
    );
}

#[test]
fn deleting_the_retention_anchor_restores_discovery() -> crate::Result<()> {
    let db = builder_at_time(100)
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .with_retention(Duration::from_secs(10))
        .in_memory()?;
    let all = SeriesSelection::new();
    let anchor = SeriesSelection::new().with_metric("ahead");
    db.insert("current", 100, 1)?;
    let expected = db.series(&all)?;
    assert_eq!(expected.len(), 1);

    db.insert("ahead", 120, 2)?;
    assert_eq!(db.stats().retention_cutoff, Some(110));
    assert_eq!(db.series(&all)?, db.series(&anchor)?);
    assert_eq!(db.delete(&anchor)?.matched_series, 1);
    assert_eq!(db.stats().retention_cutoff, Some(90));
    assert_eq!(db.query("current").latest()?, Some(DataPoint::new(100, 1)));
    let preview = db.series(&all)?;
    assert_eq!(preview, expected);
    assert_eq!(db.delete(&all)?.matched_series, preview.len() as u64);
    db.close()
}

#[test]
fn selection_pins_membership_sources_masks_and_cutoff_while_writers_progress() -> crate::Result<()>
{
    use std::sync::{mpsc, Mutex};
    use std::thread;

    for disk in [false, true] {
        for change in ["insert", "delete", "replace", "mask", "expire"] {
            let dir = TempDir::new()?;
            let mut cfg = Config::new()
                .with_current_time_override_for_tests(300)
                .with_timestamp_precision(TimestampPrecision::Seconds)
                .with_retention(Duration::from_secs(300))
                .with_cardinality_limit(4)
                .with_query_memory_budget(1 << 20);
            if disk {
                cfg = cfg.with_data_path(dir.path());
            }
            let storage = super::super::bootstrap::open(cfg, false)?;
            let db = crate::Database::from_storage(Arc::clone(&storage));
            let row = |host: &str, t: i64| {
                Row::with_labels("load", vec![Label::new("host", host)], DataPoint::new(t, t))
            };
            db.insert_batch(&[
                row("C", 50),
                row("C", 200),
                row("B", 150),
                row("A", 50),
                row("A", 150),
                row("A", 250),
            ])?;
            db.flush()?;
            db.insert_batch(&[row("A", 55), row("B", 51)])?;
            let all = SeriesSelection::new().with_metric("load");
            db.mask(&all.clone().with_range(51..52))?;
            let filter = all.clone().with_range(100..200);
            let before = db.read_many(&db.series(&filter)?, 0..100)?;
            assert_eq!(before.len(), 2);
            assert_eq!(
                before[0].points,
                [DataPoint::new(50, 50), DataPoint::new(55, 55)]
            );
            assert!(before[1].points.is_empty());

            let (entered, captured) = mpsc::channel();
            let (resume, waiting) = mpsc::channel();
            let pause = Mutex::new(Some(waiting));
            let hook = move || {
                if let Some(rx) = pause.lock().unwrap().take() {
                    entered.send(()).unwrap();
                    rx.recv_timeout(Duration::from_secs(10))
                        .expect("writer blocked during decoding");
                }
            };
            if disk {
                storage.set_query_persisted_chunk_decode_hook(hook);
            } else {
                storage.set_query_merge_in_memory_source_snapshot_hook(hook);
            }
            let reader = db.clone();
            let selection = filter.clone();
            let read = thread::spawn(move || reader.read_selection(&selection, 0..100));
            captured
                .recv_timeout(Duration::from_secs(10))
                .expect("read should reach decode");
            match change {
                "insert" => db.insert_batch(&[row("B", 60), row("C", 160), row("D", 170)])?,
                "delete" => {
                    db.delete(&all)?;
                }
                "replace" => {
                    db.replace_range(&all, &[row("A", 70), row("A", 160), row("C", 170)])?;
                }
                "mask" => {
                    db.mask(&all.clone().with_range(0..160))?;
                }
                "expire" => {
                    storage.set_current_time_override(510);
                    assert_eq!(db.stats().retention_cutoff, Some(210));
                    db.flush()?;
                }
                _ => unreachable!(),
            }
            resume.send(()).unwrap();
            assert_eq!(read.join().unwrap()?, before, "{disk} {change}");
            storage.clear_query_merge_in_memory_source_snapshot_hook();
            storage.clear_query_persisted_chunk_decode_hook();
            let after = db.read_many(&db.series(&filter)?, 0..100)?;
            assert_ne!(before, after, "{disk} {change}");
            assert_eq!(db.read_selection(&filter, 0..100)?, after);
            assert_eq!(db.stats().query_memory_bytes, 0);
            db.close()?;
        }
    }
    Ok(())
}
