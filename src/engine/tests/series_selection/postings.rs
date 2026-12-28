use super::*;

fn runtime_metadata_delta_series_ids(storage: &ChunkStorage) -> Vec<u64> {
    storage
        .persisted
        .persisted_index
        .read()
        .runtime_metadata_delta_series_ids
        .iter()
        .collect()
}

#[test]
fn mixed_runtime_high_cardinality_broad_negative_regex_uses_persisted_postings_with_bounded_candidate_scan(
) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let series_count = 8_192usize;

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);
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
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);
    reopened
        .insert_rows(&[
            Row::with_labels(
                "cpu",
                vec![
                    Label::new("instance", "live-a"),
                    Label::new("job", "job-live"),
                ],
                DataPoint::new(20_000, 1.0),
            ),
            Row::with_labels(
                "cpu",
                vec![
                    Label::new("instance", "live-b"),
                    Label::new("job", "job-1999"),
                ],
                DataPoint::new(20_001, 2.0),
            ),
            Row::with_labels(
                "cpu",
                vec![Label::new("instance", "live-c")],
                DataPoint::new(20_002, 3.0),
            ),
        ])
        .unwrap();

    let persisted_postings_uses = Arc::new(AtomicUsize::new(0));
    let direct_candidate_scans = Arc::new(AtomicUsize::new(0));
    let all_series_seeds = Arc::new(AtomicUsize::new(0));
    let live_series_snapshots = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_persisted_postings_hook(count_calls(&persisted_postings_uses));
    reopened.set_metadata_direct_candidate_scan_hook(count_calls(&direct_candidate_scans));
    reopened.set_metadata_all_series_seed_hook(count_calls(&all_series_seeds));
    reopened.set_metadata_live_series_snapshot_hook(count_calls(&live_series_snapshots));

    let selected = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_no_match("job", "job-1[0-9][0-9][0-9]")),
        )
        .unwrap();

    let excluded_present_count = (0..series_count)
        .filter(|idx| idx % 4 != 0 && (1000..2000).contains(idx))
        .count();
    assert_eq!(selected.len(), series_count - excluded_present_count + 2);
    assert!(selected.iter().all(|series| {
        series
            .labels
            .iter()
            .find(|label| label.name == "job")
            .is_none_or(|label| !label.value.starts_with("job-1"))
    }));
    assert!(selected.iter().any(|series| {
        series
            .labels
            .iter()
            .find(|label| label.name == "instance")
            .is_some_and(|label| label.value == "live-a")
    }));
    assert!(selected.iter().any(|series| {
        series
            .labels
            .iter()
            .find(|label| label.name == "instance")
            .is_some_and(|label| label.value == "live-c")
    }));
    assert!(!selected.iter().any(|series| {
        series
            .labels
            .iter()
            .find(|label| label.name == "instance")
            .is_some_and(|label| label.value == "live-b")
    }));
    assert!(
        persisted_postings_uses.load(Ordering::SeqCst) > 0,
        "mixed persisted+live broad selectors should keep using persisted postings for the persisted majority",
    );
    assert!(
        direct_candidate_scans.load(Ordering::SeqCst) > 0,
        "mixed persisted+live broad selectors should use bounded candidate scans instead of scanning every postings bucket",
    );
    assert_eq!(
        all_series_seeds.load(Ordering::SeqCst),
        0,
        "mixed persisted+live broad selectors should not fall back to an all-series seed",
    );
    assert_eq!(
        live_series_snapshots.load(Ordering::SeqCst),
        0,
        "mixed persisted+live broad selectors should not snapshot all live metadata series",
    );

    reopened.clear_metadata_persisted_postings_hook();
    reopened.clear_metadata_direct_candidate_scan_hook();
    reopened.clear_metadata_all_series_seed_hook();
    reopened.clear_metadata_live_series_snapshot_hook();
    let _ = reopened.close();
}

#[test]
fn reopened_storage_high_cardinality_broad_matchers_use_persisted_postings_without_all_series_seed()
{
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let series_count = 8_192usize;

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);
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
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);
    let persisted_postings_uses = Arc::new(AtomicUsize::new(0));
    let all_series_seeds = Arc::new(AtomicUsize::new(0));
    let live_series_snapshots = Arc::new(AtomicUsize::new(0));
    let all_series_postings = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_persisted_postings_hook(count_calls(&persisted_postings_uses));
    reopened.set_metadata_all_series_seed_hook(count_calls(&all_series_seeds));
    reopened.set_metadata_live_series_snapshot_hook(count_calls(&live_series_snapshots));
    reopened.set_metadata_all_series_postings_hook(count_calls(&all_series_postings));

    let regex_selected = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_match("job", "job-2[0-9][0-9][0-9]")),
        )
        .unwrap();
    let empty_regex_selected = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_match("job", ".*")),
        )
        .unwrap();
    let negative_selected = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_no_match("job", "job-1[0-9][0-9][0-9]")),
        )
        .unwrap();

    let missing_count = (0..series_count).filter(|idx| idx % 4 == 0).count();
    let regex_match_count = (0..series_count)
        .filter(|idx| idx % 4 != 0 && (2000..3000).contains(idx))
        .count();
    let excluded_present_count = (0..series_count)
        .filter(|idx| idx % 4 != 0 && (1000..2000).contains(idx))
        .count();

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
    assert!(
        negative_selected.len() > missing_count,
        "negative matcher should include missing-label series as empty-string matches",
    );
    assert!(
        persisted_postings_uses.load(Ordering::SeqCst) > 0,
        "reopened high-cardinality broad selectors should keep using persisted postings",
    );
    assert_eq!(
        all_series_seeds.load(Ordering::SeqCst),
        0,
        "reopened high-cardinality broad selectors should not fall back to all-series seeds",
    );
    assert_eq!(
        live_series_snapshots.load(Ordering::SeqCst),
        0,
        "reopened high-cardinality broad selectors should not need live-series snapshots",
    );
    assert_eq!(
        all_series_postings.load(Ordering::SeqCst),
        0,
        "reopened high-cardinality broad selectors should not materialize global all-series postings",
    );

    reopened.clear_metadata_persisted_postings_hook();
    reopened.clear_metadata_all_series_seed_hook();
    reopened.clear_metadata_live_series_snapshot_hook();
    reopened.clear_metadata_all_series_postings_hook();
    let _ = reopened.close();
}

#[test]
fn reopened_storage_high_cardinality_exact_and_missing_matchers_stay_on_indexed_paths() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();
    let series_count = 8_192usize;
    let target_instance = "instance-004096";

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);
        let rows = (0..series_count)
            .map(|idx| {
                let mut labels = vec![
                    Label::new("instance", format!("instance-{idx:06}")),
                    Label::new("tenant", format!("tenant-{:02}", idx % 8)),
                ];
                if idx % 4 != 0 {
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
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);
    let persisted_postings_uses = Arc::new(AtomicUsize::new(0));
    let all_series_seeds = Arc::new(AtomicUsize::new(0));
    let live_series_snapshots = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_persisted_postings_hook(count_calls(&persisted_postings_uses));
    reopened.set_metadata_all_series_seed_hook(count_calls(&all_series_seeds));
    reopened.set_metadata_live_series_snapshot_hook(count_calls(&live_series_snapshots));

    let exact_selected = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("instance", target_instance)),
        )
        .unwrap();
    let broad_exact_selected = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("tenant", "tenant-03")),
        )
        .unwrap();
    let missing_selected = reopened
        .select_series(&SeriesSelection::new().with_matcher(SeriesMatcher::equal("job", "")))
        .unwrap();

    let missing_count = (0..series_count).filter(|idx| idx % 4 == 0).count();
    let broad_exact_count = (0..series_count).filter(|idx| idx % 8 == 3).count();
    assert_eq!(exact_selected.len(), 1);
    assert_eq!(
        exact_selected[0]
            .labels
            .iter()
            .find(|label| label.name == "instance")
            .map(|label| label.value.as_str()),
        Some(target_instance),
    );
    assert_eq!(broad_exact_selected.len(), broad_exact_count);
    assert!(broad_exact_selected.iter().all(|series| {
        series
            .labels
            .iter()
            .find(|label| label.name == "tenant")
            .is_some_and(|label| label.value == "tenant-03")
    }));
    assert_eq!(missing_selected.len(), missing_count);
    assert!(missing_selected
        .iter()
        .all(|series| series.labels.iter().all(|label| label.name != "job")));
    assert!(
        persisted_postings_uses.load(Ordering::SeqCst) > 0,
        "reopened high-cardinality exact and missing-label selectors should keep using persisted postings",
    );
    assert_eq!(
        all_series_seeds.load(Ordering::SeqCst),
        0,
        "reopened high-cardinality exact and missing-label selectors should not fall back to all-series seeds",
    );
    assert_eq!(
        live_series_snapshots.load(Ordering::SeqCst),
        0,
        "reopened high-cardinality exact and missing-label selectors should not need live-series snapshots",
    );

    reopened.clear_metadata_persisted_postings_hook();
    reopened.clear_metadata_all_series_seed_hook();
    reopened.clear_metadata_live_series_snapshot_hook();
    let _ = reopened.close();
}

#[test]
fn reopened_storage_uses_merged_persisted_postings_for_runtime_metadata_selection() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);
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
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);
    assert!(
        !reopened
            .persisted
            .persisted_index
            .read()
            .merged_postings
            .metric_postings
            .is_empty(),
        "reopened storage should retain the merged persisted planner index after load",
    );

    let persisted_postings_uses = Arc::new(AtomicUsize::new(0));
    let all_series_seeds = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_persisted_postings_hook(count_calls(&persisted_postings_uses));
    reopened.set_metadata_all_series_seed_hook(count_calls(&all_series_seeds));

    let selected = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_match("job", "job-(08|09)")),
        )
        .unwrap();

    assert_eq!(selected.len(), 8);
    assert!(
        persisted_postings_uses.load(Ordering::SeqCst) > 0,
        "reopened metadata selection should consult retained persisted postings",
    );
    assert_eq!(
        all_series_seeds.load(Ordering::SeqCst),
        0,
        "retained persisted postings should avoid falling back to all-series seeds after reopen",
    );

    reopened.clear_metadata_persisted_postings_hook();
    reopened.clear_metadata_all_series_seed_hook();
    let _ = reopened.close();
}

#[test]
fn mixed_runtime_metadata_selection_keeps_persisted_postings_during_ingest() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);
        let rows = (0..32usize)
            .map(|idx| {
                Row::with_labels(
                    "cpu",
                    vec![
                        Label::new("instance", format!("instance-{idx:04}")),
                        Label::new("job", format!("job-{:02}", idx % 8)),
                        Label::new("tenant", format!("tenant-{:02}", idx % 4)),
                    ],
                    DataPoint::new(1_000 + idx as i64, idx as f64),
                )
            })
            .collect::<Vec<_>>();
        storage.insert_rows(&rows).unwrap();
    }

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);

    reopened
        .mask_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("instance", "instance-0011")),
        )
        .unwrap();

    reopened
        .insert_rows(&[
            Row::with_labels(
                "cpu",
                vec![
                    Label::new("instance", "live-a"),
                    Label::new("job", "job-03"),
                    Label::new("tenant", "tenant-live"),
                ],
                DataPoint::new(10_000, 100.0),
            ),
            Row::with_labels(
                "cpu",
                vec![
                    Label::new("instance", "live-b"),
                    Label::new("job", "job-03"),
                    Label::new("tenant", "tenant-live"),
                ],
                DataPoint::new(10_001, 101.0),
            ),
            Row::with_labels(
                "cpu",
                vec![
                    Label::new("instance", "live-c"),
                    Label::new("job", "job-04"),
                    Label::new("tenant", "tenant-live"),
                ],
                DataPoint::new(10_002, 102.0),
            ),
        ])
        .unwrap();

    let persisted_postings_uses = Arc::new(AtomicUsize::new(0));
    let all_series_seeds = Arc::new(AtomicUsize::new(0));
    let live_series_snapshots = Arc::new(AtomicUsize::new(0));
    reopened.set_metadata_persisted_postings_hook(count_calls(&persisted_postings_uses));
    reopened.set_metadata_all_series_seed_hook(count_calls(&all_series_seeds));
    reopened.set_metadata_live_series_snapshot_hook(count_calls(&live_series_snapshots));

    let exact_selected = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("job", "job-03")),
        )
        .unwrap();
    let regex_selected = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_match("job", "job-(03|04)")),
        )
        .unwrap();
    let negative_selected = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::not_equal("job", "job-03")),
        )
        .unwrap();

    fn label_value<'a>(series: &'a MetricSeries, name: &str) -> Option<&'a str> {
        series
            .labels
            .iter()
            .find(|label| label.name == name)
            .map(|label| label.value.as_str())
    }

    assert_eq!(exact_selected.len(), 5);
    assert!(exact_selected
        .iter()
        .all(|series| label_value(series, "job") == Some("job-03")));
    assert!(exact_selected
        .iter()
        .any(|series| label_value(series, "instance") == Some("live-a")));
    assert!(exact_selected
        .iter()
        .any(|series| label_value(series, "instance") == Some("live-b")));
    assert!(!exact_selected
        .iter()
        .any(|series| label_value(series, "instance") == Some("instance-0011")));

    assert_eq!(regex_selected.len(), 10);
    assert!(regex_selected
        .iter()
        .all(|series| { matches!(label_value(series, "job"), Some("job-03") | Some("job-04")) }));
    assert!(regex_selected
        .iter()
        .any(|series| label_value(series, "instance") == Some("live-c")));

    assert_eq!(negative_selected.len(), 29);
    assert!(negative_selected
        .iter()
        .all(|series| label_value(series, "job") != Some("job-03")));
    assert!(!negative_selected
        .iter()
        .any(|series| label_value(series, "instance") == Some("instance-0011")));

    assert!(
        persisted_postings_uses.load(Ordering::SeqCst) > 0,
        "mixed persisted+live metadata selection should keep using persisted postings during ingest",
    );
    assert_eq!(
        all_series_seeds.load(Ordering::SeqCst),
        0,
        "mixed persisted+live metadata selection should not fall back to all-series seeds",
    );
    assert_eq!(
        live_series_snapshots.load(Ordering::SeqCst),
        0,
        "mixed persisted+live metadata selection should not need a live-series snapshot",
    );

    reopened.clear_metadata_persisted_postings_hook();
    reopened.clear_metadata_all_series_seed_hook();
    reopened.clear_metadata_live_series_snapshot_hook();
    let _ = reopened.close();
}

#[test]
fn runtime_metadata_delta_series_ids_track_ingest_flush_persist_and_delete() {
    let temp_dir = TempDir::new().unwrap();
    let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);

    let persisted_labels = vec![
        Label::new("instance", "persisted-a"),
        Label::new("job", "job-a"),
    ];
    let other_persisted_labels = vec![
        Label::new("instance", "persisted-b"),
        Label::new("job", "job-b"),
    ];
    storage
        .insert_rows(&[
            Row::with_labels("cpu", persisted_labels.clone(), DataPoint::new(1_000, 1.0)),
            Row::with_labels(
                "cpu",
                other_persisted_labels.clone(),
                DataPoint::new(1_001, 2.0),
            ),
        ])
        .unwrap();

    let registry = storage.catalog.registry.read();
    let persisted_series_id = registry
        .resolve_existing("cpu", &persisted_labels)
        .unwrap()
        .series_id;
    let other_persisted_series_id = registry
        .resolve_existing("cpu", &other_persisted_labels)
        .unwrap()
        .series_id;
    drop(registry);

    assert_eq!(
        runtime_metadata_delta_series_ids(&storage),
        vec![persisted_series_id, other_persisted_series_id],
    );

    storage.flush_all_active().unwrap();
    assert_eq!(
        runtime_metadata_delta_series_ids(&storage),
        vec![persisted_series_id, other_persisted_series_id],
    );

    assert!(storage.persist_segment().unwrap());
    assert!(
        runtime_metadata_delta_series_ids(&storage).is_empty(),
        "persisted series should leave the live-not-yet-persisted delta once postings cover them",
    );

    let live_only_labels = vec![Label::new("instance", "live-c"), Label::new("job", "job-c")];
    storage
        .insert_rows(&[
            Row::with_labels("cpu", persisted_labels.clone(), DataPoint::new(2_000, 3.0)),
            Row::with_labels("cpu", live_only_labels.clone(), DataPoint::new(2_001, 4.0)),
        ])
        .unwrap();

    let live_only_series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing("cpu", &live_only_labels)
        .unwrap()
        .series_id;
    assert_eq!(
        runtime_metadata_delta_series_ids(&storage),
        vec![live_only_series_id],
        "new live-only series should enter the delta while additional writes to persisted series should not",
    );

    storage
        .mask_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("instance", "live-c")),
        )
        .unwrap();
    assert!(
        runtime_metadata_delta_series_ids(&storage).is_empty(),
        "fully deleted live-only series should be pruned from the delta",
    );

    storage.close().unwrap();
}

#[test]
fn runtime_metadata_delta_series_ids_refresh_reconcile_persisted_removals_and_reloads() {
    let temp_dir = TempDir::new().unwrap();
    let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);

    let labels = vec![
        Label::new("instance", "refresh-a"),
        Label::new("job", "job-r"),
    ];
    storage
        .insert_rows(&[Row::with_labels(
            "cpu",
            labels.clone(),
            DataPoint::new(1_000, 1.0),
        )])
        .unwrap();

    let series_id = storage
        .catalog
        .registry
        .read()
        .resolve_existing("cpu", &labels)
        .unwrap()
        .series_id;

    storage.flush_all_active().unwrap();
    assert!(storage.persist_segment().unwrap());
    assert!(
        runtime_metadata_delta_series_ids(&storage).is_empty(),
        "persisted series should not remain in the delta after flush publish",
    );

    storage
        .insert_rows(&[Row::with_labels(
            "cpu",
            labels.clone(),
            DataPoint::new(2_000, 2.0),
        )])
        .unwrap();
    assert!(
        runtime_metadata_delta_series_ids(&storage).is_empty(),
        "additional live data for an already persisted series should still use persisted postings",
    );

    let roots = storage
        .persisted
        .persisted_index
        .read()
        .segments_by_root
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    assert!(!roots.is_empty());

    storage.remove_persisted_segment_roots(&roots).unwrap();
    assert_eq!(
        runtime_metadata_delta_series_ids(&storage),
        vec![series_id],
        "removing persisted coverage while live data remains should move the series back into the delta",
    );
    assert_eq!(
        storage
            .select_series(
                &SeriesSelection::new()
                    .with_metric("cpu")
                    .with_matcher(SeriesMatcher::equal("instance", "refresh-a")),
            )
            .unwrap()
            .len(),
        1,
        "metadata selection should still see the live series while persisted roots are absent",
    );

    let loaded = load_segment_indexes(temp_dir.path().join(NUMERIC_LANE_ROOT)).unwrap();
    storage
        .add_persisted_segments_from_loaded(loaded.indexed_segments)
        .unwrap();
    assert!(
        runtime_metadata_delta_series_ids(&storage).is_empty(),
        "reloading persisted roots should remove the series from the delta again",
    );

    storage.close().unwrap();
}

#[test]
fn runtime_segment_adoption_uses_merged_persisted_postings_for_metadata_selection() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let temp_dir = TempDir::new().unwrap();

    {
        let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 2);
        let rows = (0..96usize)
            .map(|idx| {
                Row::with_labels(
                    "cpu",
                    vec![
                        Label::new("instance", format!("instance-{idx:04}")),
                        Label::new("job", format!("job-{:02}", idx % 24)),
                        Label::new("tenant", format!("tenant-{:02}", idx % 6)),
                    ],
                    DataPoint::new(1_000 + idx as i64, idx as f64),
                )
            })
            .collect::<Vec<_>>();
        storage.insert_rows(&rows).unwrap();
    }

    let lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let loaded = load_segment_indexes(&lane_path).unwrap();
    let storage = ChunkStorage::new_with_data_path_and_options(
        2,
        None,
        Some(lane_path),
        None,
        loaded.next_segment_id,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Seconds,
            retention_window: i64::MAX,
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
            current_time_override: None,
        },
    )
    .unwrap();
    storage
        .add_persisted_segments_from_loaded(loaded.indexed_segments)
        .unwrap();

    assert!(
        !storage
            .persisted
            .persisted_index
            .read()
            .merged_postings
            .label_postings
            .is_empty(),
        "runtime segment adoption should seed the merged persisted postings planner state",
    );

    let persisted_postings_uses = Arc::new(AtomicUsize::new(0));
    let all_series_seeds = Arc::new(AtomicUsize::new(0));
    storage.set_metadata_persisted_postings_hook(count_calls(&persisted_postings_uses));
    storage.set_metadata_all_series_seed_hook(count_calls(&all_series_seeds));

    let selected = storage
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::regex_match("job", "job-(07|08)")),
        )
        .unwrap();

    assert_eq!(selected.len(), 8);
    assert!(
        persisted_postings_uses.load(Ordering::SeqCst) > 0,
        "runtime-adopted segments should expose persisted postings to the metadata planner",
    );
    assert_eq!(
        all_series_seeds.load(Ordering::SeqCst),
        0,
        "runtime-adopted persisted postings should avoid all-series metadata seeds",
    );

    storage.clear_metadata_persisted_postings_hook();
    storage.clear_metadata_all_series_seed_hook();
    storage.close().unwrap();
}

#[test]
fn reopened_segments_share_one_label_index_across_live_writes() {
    let temp_dir = TempDir::new().unwrap();
    let series_count = 2_048usize;
    let flush_count = 4usize;

    let storage = persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);
    for flush_idx in 0..flush_count {
        let rows = (0..series_count)
            .map(|idx| {
                Row::with_labels(
                    "cpu",
                    vec![
                        Label::new("instance", format!("instance-{idx:05}")),
                        Label::new("job", format!("job-{:02}", idx % 64)),
                        Label::new("tenant", format!("tenant-{:02}", idx % 8)),
                    ],
                    DataPoint::new(
                        10_000 * flush_idx as i64 + idx as i64,
                        (flush_idx * series_count + idx) as f64,
                    ),
                )
            })
            .collect::<Vec<_>>();
        storage.insert_rows(&rows).unwrap();
        assert!(
            storage.persist_segment().unwrap(),
            "each history batch should publish a persisted segment",
        );
    }
    storage.close().unwrap();

    let reopened =
        reopen_persistent_numeric_storage(temp_dir.path(), TimestampPrecision::Seconds, 1);
    let index_bytes = || {
        let index = reopened.persisted.persisted_index.read();
        // Each flush may split the series across several segments.
        assert!(index.segments_by_root.len() >= flush_count);
        let postings = &index.merged_postings;
        assert_eq!(postings.series_postings.len(), series_count as u64);
        // All segments cover the same instances, jobs and tenants.
        assert_eq!(postings.label_postings.len(), series_count + 64 + 8);
        postings.memory_usage_bytes()
    };
    let startup_bytes = index_bytes();

    reopened
        .insert_rows(&[
            Row::with_labels(
                "cpu",
                vec![Label::new("instance", "live-missing-job")],
                DataPoint::new(100_000, 1.0),
            ),
            Row::with_labels(
                "cpu",
                vec![
                    Label::new("instance", "live-with-job"),
                    Label::new("job", "job-live"),
                ],
                DataPoint::new(100_001, 2.0),
            ),
        ])
        .unwrap();
    let selected = reopened
        .select_series(
            &SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("job", "")),
        )
        .unwrap();
    assert_eq!(
        selected.len(),
        1,
        "steady-state query should still see the live missing-label series",
    );
    assert_eq!(index_bytes(), startup_bytes);
    assert_eq!(runtime_metadata_delta_series_ids(&reopened).len(), 2);

    reopened.close().unwrap();
}

#[test]
fn persisted_merged_postings_update_across_segment_removal_and_re_adoption() {
    let temp_dir = TempDir::new().unwrap();
    let numeric_lane_path = temp_dir.path().join(NUMERIC_LANE_ROOT);
    let registry = SeriesRegistry::new();

    let series_a = registry
        .resolve_or_insert(
            "cpu",
            &[Label::new("host", "a"), Label::new("job", "job-01")],
        )
        .unwrap()
        .series_id;
    let series_b = registry
        .resolve_or_insert(
            "cpu",
            &[Label::new("host", "b"), Label::new("job", "job-02")],
        )
        .unwrap()
        .series_id;
    let series_c = registry
        .resolve_or_insert("cpu", &[Label::new("host", "c")])
        .unwrap()
        .series_id;

    let first_writer = SegmentWriter::new(&numeric_lane_path, 0, 1).unwrap();
    first_writer
        .write_segment(
            &registry,
            &HashMap::from([
                (
                    series_a,
                    vec![make_persisted_numeric_chunk(series_a, &[(10, 1.0)])],
                ),
                (
                    series_b,
                    vec![make_persisted_numeric_chunk(series_b, &[(11, 2.0)])],
                ),
            ]),
        )
        .unwrap();
    let first_root = first_writer.layout().root.clone();

    let second_writer = SegmentWriter::new(&numeric_lane_path, 0, 2).unwrap();
    second_writer
        .write_segment(
            &registry,
            &HashMap::from([
                (
                    series_b,
                    vec![make_persisted_numeric_chunk(series_b, &[(20, 3.0)])],
                ),
                (
                    series_c,
                    vec![make_persisted_numeric_chunk(series_c, &[(21, 4.0)])],
                ),
            ]),
        )
        .unwrap();
    let second_root = second_writer.layout().root.clone();

    let loaded = load_segment_indexes(&numeric_lane_path).unwrap();
    let storage = ChunkStorage::new_with_data_path_and_options(
        2,
        None,
        Some(numeric_lane_path),
        None,
        loaded.next_segment_id,
        ChunkStorageOptions {
            timestamp_precision: TimestampPrecision::Seconds,
            retention_window: i64::MAX,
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
            current_time_override: None,
        },
    )
    .unwrap();
    storage
        .add_persisted_segments_from_loaded(loaded.indexed_segments)
        .unwrap();

    let assert_summary = |storage: &ChunkStorage,
                          expected_metric: &[u64],
                          expected_job_02: &[u64],
                          expected_missing_job: &[u64]| {
        let persisted_index = storage.persisted.persisted_index.read();
        assert_eq!(persisted_index.merged_postings.metric_postings.len(), 1);
        assert_eq!(
            persisted_index
                .merged_postings
                .series_id_postings_for_metric("cpu")
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            expected_metric,
        );
        assert_eq!(
            persisted_index
                .merged_postings
                .postings_for_label("job", "job-02")
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            expected_job_02,
        );
        assert_eq!(
            persisted_index
                .merged_postings
                .missing_label_postings_for_name("job")
                .iter()
                .collect::<Vec<_>>(),
            expected_missing_job,
        );
    };

    let count_selected = |storage: &ChunkStorage, selection: SeriesSelection| {
        storage.select_series(&selection).unwrap().len()
    };

    assert_summary(
        &storage,
        &[series_a, series_b, series_c],
        &[series_b],
        &[series_c],
    );
    assert_eq!(
        count_selected(
            &storage,
            SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("job", "job-02")),
        ),
        1,
    );
    assert_eq!(
        count_selected(
            &storage,
            SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("job", "")),
        ),
        1,
    );

    storage
        .remove_persisted_segment_roots(std::slice::from_ref(&second_root))
        .unwrap();
    assert_summary(&storage, &[series_a, series_b], &[series_b], &[]);
    assert_eq!(
        count_selected(
            &storage,
            SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("job", "job-02")),
        ),
        1,
    );
    assert_eq!(
        count_selected(
            &storage,
            SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("job", "")),
        ),
        0,
    );

    storage
        .add_persisted_segments_from_loaded(vec![load_segment_index(&second_root).unwrap()])
        .unwrap();
    assert_summary(
        &storage,
        &[series_a, series_b, series_c],
        &[series_b],
        &[series_c],
    );
    assert_eq!(
        count_selected(
            &storage,
            SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("job", "")),
        ),
        1,
    );

    storage
        .remove_persisted_segment_roots(std::slice::from_ref(&first_root))
        .unwrap();
    assert_summary(&storage, &[series_b, series_c], &[series_b], &[series_c]);
    assert_eq!(
        count_selected(
            &storage,
            SeriesSelection::new()
                .with_metric("cpu")
                .with_matcher(SeriesMatcher::equal("job", "job-01")),
        ),
        0,
    );

    storage.close().unwrap();
}
