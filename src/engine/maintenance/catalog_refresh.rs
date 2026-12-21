use super::super::{ChunkStorage, HashSet, Result};
use super::*;

mod context;
mod pipeline;
mod publication;

use self::context::CatalogRefreshContext;

impl ChunkStorage {
    pub(in super::super) fn load_scanned_catalog_refresh(
        &self,
    ) -> Result<LoadedInventoryCatalogRefresh> {
        self.catalog_refresh_context()
            .load_scanned_catalog_refresh_phase()
    }

    pub(in super::super) fn plan_known_dirty_catalog_refresh(
        &self,
    ) -> Result<Option<PlannedPersistedCatalogRefresh>> {
        let ctx = self.catalog_refresh_context();
        let diff = ctx.take_known_persisted_segment_changes();
        if diff.is_empty() {
            return Ok(None);
        }

        match ctx.load_known_dirty_catalog_refresh_segments_phase(&diff) {
            Ok(loaded_segments) => Ok(Some(PlannedPersistedCatalogRefresh::KnownDirty(
                PlannedKnownDirtyCatalogRefresh {
                    diff,
                    loaded_segments,
                },
            ))),
            Err(err) => {
                ctx.restore_known_persisted_segment_changes(diff);
                Err(err)
            }
        }
    }

    pub(in super::super) fn apply_known_dirty_persisted_refresh_if_pending(&self) -> Result<bool> {
        let ctx = self.catalog_refresh_context();
        let Some(planned) = self.plan_known_dirty_catalog_refresh()? else {
            return Ok(false);
        };

        let restore_diff = planned.restore_known_dirty_diff();
        let publication = self.begin_persisted_catalog_publication();
        let apply_result = match publication.apply_planned_refresh(planned) {
            Ok(result) => result,
            Err(err) => {
                if let Some(restore_diff) = restore_diff {
                    ctx.restore_known_persisted_segment_changes(restore_diff);
                }
                ctx.set_persisted_index_dirty(true);
                return Err(err);
            }
        };
        if !apply_result.is_applied() {
            unreachable!("known dirty catalog refresh should not use a visibility fence");
        }

        ctx.set_persisted_index_dirty(ctx.has_known_persisted_segment_changes());
        Ok(true)
    }

    pub(in super::super) fn refresh_dirty_persisted_segments_claimed(&self) -> Result<()> {
        if self.apply_known_dirty_persisted_refresh_if_pending()? {
            return Ok(());
        }

        let _compaction_guard = self.compaction_gate();
        if self.apply_known_dirty_persisted_refresh_if_pending()? {
            return Ok(());
        }

        let loaded = self.load_scanned_catalog_refresh()?;
        let planned = self
            .catalog_refresh_context()
            .plan_loaded_inventory_catalog_refresh_phase(loaded)?;
        let publication = self.begin_persisted_catalog_publication();
        if publication.apply_planned_refresh(planned)?.is_applied() {
            self.catalog_refresh_context()
                .set_persisted_index_dirty(false);
        }
        Ok(())
    }

    pub(in super::super) fn sync_persisted_segments_from_disk_if_dirty(&self) -> Result<()> {
        let ctx = self.catalog_refresh_context();
        if !ctx.persisted_index_dirty() {
            return Ok(());
        }

        let Some(_refresh_claim) = ctx.try_claim_persisted_refresh() else {
            return Ok(());
        };
        if !ctx.persisted_index_dirty() {
            return Ok(());
        }

        self.refresh_dirty_persisted_segments_claimed()
    }
}
