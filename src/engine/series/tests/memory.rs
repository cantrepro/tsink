use tempfile::TempDir;

use super::super::{SeriesKey, SeriesRegistry, SeriesValueFamily};
use super::assert_memory_usage_reconciled;
use crate::Label;

#[test]
fn incremental_memory_usage_matches_recomputed_totals_across_mutation_and_reload_paths() {
    let temp_dir = TempDir::new().unwrap();
    let snapshot_path = temp_dir.path().join("series_index.bin");
    let mut registry = SeriesRegistry::new();

    let fresh = registry
        .resolve_or_insert("cpu", &[Label::new("host", "a"), Label::new("job", "api")])
        .unwrap();
    registry
        .assign_series_value_family_if_missing(fresh.series_id, SeriesValueFamily::F64)
        .unwrap();
    assert_memory_usage_reconciled(&registry);

    let missing_job = registry
        .resolve_or_insert("cpu", &[Label::new("host", "b")])
        .unwrap();
    let job_name_id = registry.label_name_id("job").unwrap();
    let missing = registry.missing_label_postings_for_id(job_name_id);
    assert!(missing.contains(missing_job.series_id));
    assert_memory_usage_reconciled(&registry);

    let replayed = registry
        .register_series_with_id(42, "historical", &[Label::new("host", "archive")])
        .unwrap();
    assert!(replayed.created);
    registry
        .record_series_value_family(replayed.series_id, SeriesValueFamily::I64)
        .unwrap();
    assert_memory_usage_reconciled(&registry);

    let rolled_back = registry
        .resolve_or_insert(
            "phantom_metric",
            &[Label::new("host", "c"), Label::new("zone", "use1")],
        )
        .unwrap();
    registry
        .assign_series_value_family_if_missing(rolled_back.series_id, SeriesValueFamily::F64)
        .unwrap();
    assert_memory_usage_reconciled(&registry);
    registry.rollback_created_series(std::slice::from_ref(&rolled_back));
    assert_memory_usage_reconciled(&registry);

    registry.persist_to_path(&snapshot_path).unwrap();
    let loaded = SeriesRegistry::load_from_path(&snapshot_path).unwrap();
    assert_memory_usage_reconciled(&loaded);
}

#[test]
fn rollback_reclaims_unused_strings_without_reusing_series_ids() {
    let mut registry = SeriesRegistry::new();
    registry
        .resolve_or_insert("cpu", &[Label::new("host", "a")])
        .unwrap();

    let baseline_series = registry.series_count();
    let baseline_metric_dict_len = registry.metric_dictionary_len();
    let baseline_label_name_dict_len = registry.label_name_dictionary_len();
    let baseline_label_value_dict_len = registry.label_value_dictionary_len();
    let baseline_bytes = registry.memory_usage_bytes();

    let phantom_labels = vec![Label::new("zone", "use1"), Label::new("env", "prod")];
    let created = registry
        .resolve_or_insert("phantom_metric", &phantom_labels)
        .unwrap();
    assert!(created.created);
    assert!(registry
        .resolve_existing("phantom_metric", &phantom_labels)
        .is_some());
    // A concurrent selector can cache the complement of an in-flight label.
    let name = registry.label_name_id("zone").unwrap();
    assert_eq!(registry.missing_label_postings_for_id(name).len(), 1);

    registry.rollback_created_series(std::slice::from_ref(&created));

    assert_eq!(registry.series_count(), baseline_series);
    assert_eq!(registry.memory_usage_bytes(), baseline_bytes);
    assert_eq!(registry.metric_dictionary_len(), baseline_metric_dict_len);
    assert_eq!(
        registry.label_name_dictionary_len(),
        baseline_label_name_dict_len
    );
    assert_eq!(
        registry.label_value_dictionary_len(),
        baseline_label_value_dict_len
    );
    assert!(registry
        .resolve_existing("phantom_metric", &phantom_labels)
        .is_none());

    let next = registry
        .resolve_or_insert("cpu", &[Label::new("host", "b")])
        .unwrap();
    assert!(next.series_id > created.series_id);
}

#[test]
fn rollback_preserves_shared_strings_and_interleaved_reservations() {
    let mut registry = SeriesRegistry::new();
    let discarded = registry
        .resolve_or_insert("discarded", &[Label::new("rack", "shared")])
        .unwrap();
    let labels = [Label::new("host", "shared")];
    let survivor = registry.resolve_or_insert("live", &labels).unwrap();
    let later = registry
        .resolve_or_insert("live", &[Label::new("host", "unused")])
        .unwrap();
    registry.rollback_created_series(&[discarded, later]);

    let found = registry.resolve_existing("live", &labels).unwrap();
    assert_eq!(found.series_id, survivor.series_id);
    assert_eq!(found.metric_id, survivor.metric_id);
    assert_eq!(found.label_pairs, survivor.label_pairs);
    assert_eq!(registry.label_value_dictionary_len(), 1);
    assert_eq!(
        registry.decode_series_key(found.series_id).unwrap().labels,
        labels
    );
    assert_memory_usage_reconciled(&registry);

    registry.rollback_created_series(&[survivor]);
    assert_eq!(registry.metric_dictionary_len(), 0);
    assert_eq!(registry.label_name_dictionary_len(), 0);
    assert_eq!(registry.label_value_dictionary_len(), 0);
    assert_memory_usage_reconciled(&registry);
}

#[test]
fn estimate_new_series_memory_growth_matches_real_registry_delta_with_active_missing_cache() {
    let registry = SeriesRegistry::new();
    registry
        .resolve_or_insert("baseline_metric", &[Label::new("host", "baseline")])
        .unwrap();
    registry
        .resolve_or_insert(
            "cache_seed",
            &[Label::new("host", "seed"), Label::new("job", "api")],
        )
        .unwrap();
    registry
        .resolve_or_insert("cache_seed", &[Label::new("host", "missing")])
        .unwrap();
    let job_name_id = registry.label_name_id("job").unwrap();
    let seeded_missing = registry.missing_label_postings_for_id(job_name_id);
    assert_eq!(seeded_missing.len(), 2);

    let estimate_keys = vec![
        SeriesKey {
            metric: "cpu".to_string(),
            labels: vec![Label::new("host", "a"), Label::new("rack", "r1")],
        },
        SeriesKey {
            metric: "cpu".to_string(),
            labels: vec![Label::new("rack", "r1"), Label::new("host", "b")],
        },
        SeriesKey {
            metric: "disk".to_string(),
            labels: vec![Label::new("host", "c"), Label::new("zone", "use1")],
        },
        SeriesKey {
            metric: "disk".to_string(),
            labels: vec![Label::new("host", "c"), Label::new("zone", "use1")],
        },
    ];

    let estimated = registry
        .estimate_new_series_memory_growth_bytes(&estimate_keys)
        .unwrap();
    let before = registry.memory_usage_bytes();

    for key in &estimate_keys {
        registry
            .resolve_or_insert(&key.metric, &key.labels)
            .unwrap();
    }

    let after = registry.memory_usage_bytes();
    assert_eq!(estimated, after.saturating_sub(before));
}
