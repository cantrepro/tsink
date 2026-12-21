use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::{Result, TsinkError};
use crate::engine::segment::{
    list_segment_dirs, quarantine_invalid_startup_segment, read_segment_manifest,
    segment_validation_error, segment_validation_error_message, SegmentManifest,
    SegmentValidationContext, StartupQuarantinedSegment,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum SegmentLaneFamily {
    Numeric,
    Blob,
}

#[derive(Debug, Clone)]
pub(super) struct SegmentInventoryEntry {
    pub(super) lane: SegmentLaneFamily,
    pub(super) root: PathBuf,
    pub(super) manifest: SegmentManifest,
}

#[derive(Debug, Default, Clone)]
pub(super) struct SegmentInventory {
    entries: Vec<SegmentInventoryEntry>,
}

impl SegmentInventory {
    pub(super) fn from_entries(mut entries: Vec<SegmentInventoryEntry>) -> Self {
        entries.sort_by(|a, b| {
            (a.lane, a.manifest.level, a.manifest.segment_id, &a.root).cmp(&(
                b.lane,
                b.manifest.level,
                b.manifest.segment_id,
                &b.root,
            ))
        });
        Self { entries }
    }

    pub(super) fn entries(&self) -> &[SegmentInventoryEntry] {
        &self.entries
    }

    pub(super) fn root_set(&self) -> BTreeSet<PathBuf> {
        self.entries
            .iter()
            .map(|entry| entry.root.clone())
            .collect()
    }

    pub(super) fn roots_for_lane(&self, lane: SegmentLaneFamily) -> Vec<PathBuf> {
        let mut roots = self
            .entries
            .iter()
            .filter(|entry| entry.lane == lane)
            .map(|entry| entry.root.clone())
            .collect::<Vec<_>>();
        roots.sort_by_key(|root| root.to_string_lossy().into_owned());
        roots
    }

    pub(super) fn without_roots(&self, excluded_roots: &BTreeSet<PathBuf>) -> Self {
        Self::from_entries(
            self.entries
                .iter()
                .filter(|entry| !excluded_roots.contains(&entry.root))
                .cloned()
                .collect(),
        )
    }
}

#[derive(Default)]
pub(super) struct RetentionPlan {
    pub(super) expired_actions: Vec<SegmentInventoryEntry>,
    pub(super) rewrite_actions: Vec<SegmentInventoryEntry>,
}

impl RetentionPlan {
    pub(super) fn is_empty(&self) -> bool {
        self.expired_actions.is_empty() && self.rewrite_actions.is_empty()
    }
}

impl SegmentInventory {
    pub(super) fn retention_plan(&self, cutoff: i64) -> RetentionPlan {
        let mut plan = RetentionPlan::default();
        for entry in &self.entries {
            if entry.manifest.max_ts.is_some_and(|ts| ts < cutoff) {
                plan.expired_actions.push(entry.clone());
            } else if entry.manifest.min_ts.is_some_and(|ts| ts < cutoff) {
                plan.rewrite_actions.push(entry.clone());
            }
        }
        plan
    }
}

pub(super) struct StartupRecoveredSegmentInventory {
    pub(super) inventory: SegmentInventory,
    pub(super) quarantined: Vec<StartupQuarantinedSegment>,
}

fn segment_roots(
    numeric: Option<&Path>,
    blob: Option<&Path>,
) -> Result<Vec<(SegmentLaneFamily, PathBuf)>> {
    let mut roots = Vec::new();
    for (lane, path) in [
        (SegmentLaneFamily::Numeric, numeric),
        (SegmentLaneFamily::Blob, blob),
    ] {
        if let Some(path) = path {
            for root in list_segment_dirs(path)? {
                roots.push((lane, root));
            }
        }
    }
    Ok(roots)
}

pub(super) fn build_segment_inventory_startup_recoverable(
    numeric: Option<&Path>,
    blob: Option<&Path>,
) -> Result<StartupRecoveredSegmentInventory> {
    let mut entries = Vec::new();
    let mut quarantined = Vec::new();
    for (lane, root) in segment_roots(numeric, blob)? {
        match read_segment_manifest(&root) {
            Ok(manifest) => entries.push(SegmentInventoryEntry {
                lane,
                root,
                manifest,
            }),
            Err(err) => {
                let Some(details) = segment_validation_error_message(&err) else {
                    return Err(err);
                };
                quarantined.push(quarantine_invalid_startup_segment(&root, &details)?);
            }
        }
    }
    Ok(StartupRecoveredSegmentInventory {
        inventory: SegmentInventory::from_entries(entries),
        quarantined,
    })
}

pub(super) fn build_segment_inventory_runtime_strict(
    numeric: Option<&Path>,
    blob: Option<&Path>,
) -> Result<SegmentInventory> {
    build_segment_inventory_fail_on_invalid(numeric, blob, SegmentValidationContext::RuntimeRefresh)
}

pub(super) fn build_segment_inventory_fail_on_invalid(
    numeric: Option<&Path>,
    blob: Option<&Path>,
    context: SegmentValidationContext,
) -> Result<SegmentInventory> {
    let mut entries = Vec::new();
    for (lane, root) in segment_roots(numeric, blob)? {
        let manifest = read_segment_manifest(&root).map_err(|err| match err {
            TsinkError::DataCorruption(msg) => segment_validation_error(&root, context, &msg),
            err => err,
        })?;
        entries.push(SegmentInventoryEntry {
            lane,
            root,
            manifest,
        });
    }
    Ok(SegmentInventory::from_entries(entries))
}
#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::engine::segment::{SegmentManifest, WalHighWatermark};

    fn manifest(segment_id: u64, min_ts: Option<i64>, max_ts: Option<i64>) -> SegmentManifest {
        SegmentManifest {
            segment_id,
            level: 0,
            chunk_count: 1,
            point_count: 1,
            series_count: 1,
            min_ts,
            max_ts,
            wal_highwater: WalHighWatermark::default(),
        }
    }

    fn entry(segment_id: u64, min_ts: Option<i64>, max_ts: Option<i64>) -> SegmentInventoryEntry {
        SegmentInventoryEntry {
            lane: SegmentLaneFamily::Numeric,
            root: PathBuf::from(format!("/segments/{segment_id}")),
            manifest: manifest(segment_id, min_ts, max_ts),
        }
    }

    #[test]
    fn post_flush_maintenance_plan_separates_rewrite_and_expire_actions() {
        let inventory = SegmentInventory::from_entries(vec![
            entry(1, Some(80), Some(90)),
            entry(2, Some(90), Some(120)),
            entry(3, Some(150), Some(160)),
            entry(4, Some(120), Some(130)),
            entry(5, Some(195), Some(199)),
        ]);

        let plan = inventory.retention_plan(100);

        assert_eq!(plan.expired_actions.len(), 1);
        assert_eq!(plan.expired_actions[0].manifest.segment_id, 1);

        assert_eq!(plan.rewrite_actions.len(), 1);
        assert_eq!(plan.rewrite_actions[0].manifest.segment_id, 2);
    }
}
