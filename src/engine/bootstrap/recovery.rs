//! Reconstruct the live segment view. The registry is a rebuildable index.
//! Trust its series metadata only when the catalog matches the inventory
//! and the loaded registry matches the series fingerprint.

use super::super::inventory::{build_segment_inventory_fail_on_invalid, SegmentLaneFamily};
use super::*;
use crate::engine::segment::{
    load_segment_indexes_from_dirs_strict_with_series, SegmentValidationContext,
};
use crate::engine::series::LoadedSeriesRegistry;
use tracing::warn;

pub(super) struct Recovered {
    pub(super) registry: Option<LoadedSeriesRegistry>,
    pub(super) segments: LoadedSegmentIndexes,
    pub(super) checkpoint_registry: bool,
}

pub(super) fn recover(paths: &StoragePathLayout) -> Result<Recovered> {
    let numeric = paths.numeric_lane_path.as_deref();
    let blob = paths.blob_lane_path.as_deref();
    for lane in [numeric, blob].into_iter().flatten() {
        crate::engine::compactor::finalize_pending_compaction_replacements(lane)?;
        crate::engine::segment::set::recover(lane)?;
    }
    let inventory =
        build_segment_inventory_fail_on_invalid(numeric, blob, SegmentValidationContext::Startup)?;
    let mut registry = None;
    let mut catalog = None;
    if let Some(index) = &paths.series_index_path {
        match SeriesRegistry::load_persisted_state(index) {
            Ok(loaded) => registry = loaded,
            Err(err @ TsinkError::DataCorruption(_)) => {
                warn!(path = %index.display(),error = %err,"Rebuilding damaged registry from segments")
            }
            Err(err) => return Err(err),
        }
        if registry.is_some() {
            let sources = registry_catalog::inventory_sources(&inventory);
            match registry_catalog::validate_registry_catalog(index, &sources) {
                Ok(validated) => catalog = validated,
                Err(err) => {
                    warn!(path = %index.display(),error = %err,"Rebuilding damaged registry catalog from segments")
                }
            }
        }
    }
    let load = |load_series| {
        let lane = |kind| {
            load_segment_indexes_from_dirs_strict_with_series(
                inventory.roots_for_lane(kind),
                load_series,
            )
        };
        merge_loaded_segment_indexes(
            lane(SegmentLaneFamily::Numeric)?,
            lane(SegmentLaneFamily::Blob)?,
            numeric.is_some(),
            blob.is_some(),
        )
    };
    let fingerprint = catalog
        .as_ref()
        .and_then(|catalog| catalog.series_fingerprint.as_ref());
    let mut segments = load(fingerprint.is_none())?;
    if let (Some(loaded), Some(fingerprint)) = (&registry, fingerprint) {
        if let Err(err) = registry_catalog::validate_registry_snapshot(
            &loaded.registry,
            &segments.indexed_segments,
            fingerprint,
        ) {
            warn!(error=%err,"Rebuilding inconsistent registry from segment metadata");
            registry = None;
            segments = load(true)?;
        } else {
            for segment in &segments.indexed_segments {
                crate::engine::segment::restore_missing_indexes(segment, &loaded.registry)?;
            }
        }
    }
    Ok(Recovered {
        checkpoint_registry: registry.is_none() || catalog.is_none(),
        registry,
        segments,
    })
}
