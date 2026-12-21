use tracing::warn;

use super::super::inventory::{SegmentInventory, SegmentLaneFamily};
use super::discovery::{StartupDiscoveredState, StartupRegistryState};
use super::finalize::StartupFinalizeState;
use super::planning::StartupPlan;
use super::*;
use crate::engine::segment::{
    load_segment_indexes_from_dirs_strict_with_series, LoadedSegmentIndexes,
};

pub(super) struct StartupRecoveryPhase;

pub(super) struct StartupRecoveryState {
    pub(super) registry: StartupRegistryState,
    pub(super) loaded_segments: LoadedSegmentIndexes,
}

impl StartupRecoveryPhase {
    pub(super) fn recover(
        plan: &StartupPlan,
        discovered: StartupDiscoveredState,
    ) -> Result<StartupRecoveryState> {
        let StartupDiscoveredState {
            mut registry,
            inventory,
        } = discovered;

        let validated_catalog = validate_startup_registry_catalog(
            plan.paths().series_index_path.as_deref(),
            &mut registry,
            &inventory,
        );
        let mut loaded_segments = load_startup_segments(
            plan,
            &inventory,
            should_load_segment_series(validated_catalog.as_ref()),
        )?;
        reconcile_startup_registry_snapshot(
            plan.paths().series_index_path.as_deref(),
            plan,
            &mut registry,
            &inventory,
            validated_catalog.as_ref(),
            &mut loaded_segments,
        )?;

        Ok(StartupRecoveryState {
            registry,
            loaded_segments,
        })
    }
}

impl StartupRecoveryState {
    pub(super) fn finalize_state(&self) -> StartupFinalizeState {
        StartupFinalizeState {
            force_registry_checkpoint_after_startup: self
                .registry
                .force_registry_checkpoint_after_startup,
            reconcile_registry_with_persisted: self.registry.reconcile_registry_with_persisted,
        }
    }

    pub(super) fn loaded_segments(&self) -> &LoadedSegmentIndexes {
        &self.loaded_segments
    }
}

fn validate_startup_registry_catalog(
    series_index_path: Option<&Path>,
    registry: &mut StartupRegistryState,
    inventory: &SegmentInventory,
) -> Option<registry_catalog::ValidatedRegistryCatalog> {
    if !registry.reconcile_registry_with_persisted {
        return None;
    }

    let index_path = series_index_path.expect("persisted registry requires a snapshot path");
    let catalog_sources = registry_catalog::inventory_sources(inventory);
    match registry_catalog::validate_registry_catalog(index_path, &catalog_sources) {
        Ok(Some(validated_catalog)) => Some(validated_catalog),
        Ok(None) => {
            registry.force_registry_checkpoint();
            None
        }
        Err(err) => {
            warn!(
                path = %index_path.display(),
                error = %err,
                "Failed to validate persisted registry catalog sidecar; rebuilding startup metadata from segments"
            );
            registry.force_registry_checkpoint();
            None
        }
    }
}

fn reconcile_startup_registry_snapshot(
    series_index_path: Option<&Path>,
    plan: &StartupPlan,
    registry: &mut StartupRegistryState,
    inventory: &SegmentInventory,
    validated_catalog: Option<&registry_catalog::ValidatedRegistryCatalog>,
    loaded_segments: &mut LoadedSegmentIndexes,
) -> Result<()> {
    let (
        Some(loaded_registry),
        Some(registry_catalog::ValidatedRegistryCatalog {
            series_fingerprint: Some(series_fingerprint),
        }),
    ) = (registry.persisted_registry.as_ref(), validated_catalog)
    else {
        return Ok(());
    };

    if let Err(err) = registry_catalog::validate_registry_snapshot(
        &loaded_registry.registry,
        &loaded_segments.indexed_segments,
        series_fingerprint,
    ) {
        let index_path = series_index_path.expect("persisted registry requires a snapshot path");
        warn!(
            path = %index_path.display(),
            error = %err,
            "Persisted registry snapshot conflicts with persisted segment metadata; rebuilding startup metadata from segments"
        );
        registry.force_registry_checkpoint();
        registry.discard_persisted_registry();

        *loaded_segments = load_startup_segments(plan, inventory, true)?;
    }

    Ok(())
}

fn should_load_segment_series(
    validated_catalog: Option<&registry_catalog::ValidatedRegistryCatalog>,
) -> bool {
    !matches!(
        validated_catalog,
        Some(registry_catalog::ValidatedRegistryCatalog {
            series_fingerprint: Some(_),
        })
    )
}

fn load_startup_segments(
    plan: &StartupPlan,
    inventory: &SegmentInventory,
    load_series: bool,
) -> Result<LoadedSegmentIndexes> {
    let load = |lane| {
        load_segment_indexes_from_dirs_strict_with_series(
            inventory.roots_for_lane(lane),
            load_series,
        )
    };
    let (numeric, blob) = plan.lane_flags();
    super::merge_loaded_segment_indexes(
        load(SegmentLaneFamily::Numeric)?,
        load(SegmentLaneFamily::Blob)?,
        numeric,
        blob,
    )
}
