use std::collections::BTreeSet;

use tracing::warn;

use super::super::inventory::{build_segment_inventory_fail_on_invalid, SegmentInventory};
use super::planning::StartupPlan;
use super::*;
use crate::engine::segment::SegmentValidationContext;
use crate::engine::series::LoadedSeriesRegistry;

pub(super) struct StartupDiscoveryPhase;

pub(super) struct StartupDiscoveredState {
    pub(super) registry: StartupRegistryState,
    pub(super) inventory: SegmentInventory,
}

pub(super) struct StartupRegistryState {
    pub(super) persisted_registry: Option<LoadedSeriesRegistry>,
    pub(super) reconcile_registry_with_persisted: bool,
    pub(super) force_registry_checkpoint_after_startup: bool,
}

impl StartupDiscoveryPhase {
    pub(super) fn discover(plan: &StartupPlan) -> Result<StartupDiscoveredState> {
        finalize_pending_compaction_replacements_for_storage_paths(
            plan.paths().numeric_lane_path.as_deref(),
            plan.paths().blob_lane_path.as_deref(),
        )?;

        let registry = StartupRegistryState::load(plan.paths().series_index_path.as_deref())?;
        let inventory = build_segment_inventory_fail_on_invalid(
            plan.paths().numeric_lane_path.as_deref(),
            plan.paths().blob_lane_path.as_deref(),
            SegmentValidationContext::Startup,
        )?;

        Ok(StartupDiscoveredState {
            registry,
            inventory,
        })
    }
}

impl StartupRegistryState {
    fn load(series_index_path: Option<&Path>) -> Result<Self> {
        let (persisted_registry, force_registry_checkpoint_after_startup) = if let Some(
            index_path,
        ) = series_index_path
        {
            match SeriesRegistry::load_persisted_state(index_path) {
                Ok(registry) => (registry, false),
                Err(err) => {
                    warn!(
                        path = %index_path.display(),
                        error = %err,
                        "Failed to load persisted series registry index; rebuilding from segments"
                    );
                    (None, true)
                }
            }
        } else {
            (None, false)
        };

        Ok(Self {
            reconcile_registry_with_persisted: persisted_registry.is_some(),
            persisted_registry,
            force_registry_checkpoint_after_startup,
        })
    }

    pub(super) fn discard_persisted_registry(&mut self) {
        self.persisted_registry = None;
        self.reconcile_registry_with_persisted = false;
    }

    pub(super) fn force_registry_checkpoint(&mut self) {
        self.force_registry_checkpoint_after_startup = true;
    }
}

fn finalize_pending_compaction_replacements_for_storage_paths(
    numeric_lane_path: Option<&Path>,
    blob_lane_path: Option<&Path>,
) -> Result<()> {
    let mut paths = BTreeSet::new();
    if let Some(path) = numeric_lane_path {
        paths.insert(path.to_path_buf());
    }
    if let Some(path) = blob_lane_path {
        paths.insert(path.to_path_buf());
    }

    for path in paths {
        crate::engine::compactor::finalize_pending_compaction_replacements(&path)?;
    }

    Ok(())
}
