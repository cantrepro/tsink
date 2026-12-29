//! Read, admission and cleanup all use the same wall-clock boundary.
use super::*;

impl ChunkStorage {
    pub(in crate::engine::storage_engine) fn retention_cutoff_at(&self, now: i64) -> i64 {
        now.saturating_sub(self.runtime.retention_window)
    }

    pub(in crate::engine::storage_engine) fn active_retention_cutoff(&self) -> Option<i64> {
        self.runtime
            .retention_enforced
            .then(|| self.retention_cutoff_at(self.current_timestamp_units()))
    }

    // Pin the cutoff with the chunks and tombstones in a query snapshot.
    pub(in crate::engine::storage_engine) fn visibility_with_retention(
        &self,
    ) -> Result<(RwLockReadGuard<'_, ()>, Option<i64>)> {
        let guard = self.visibility_read_fence();
        // An edit may have fenced the database while this read waited
        // for publication. Only snapshots already captured may outlive it.
        self.ensure_open()?;
        Ok((guard, self.active_retention_cutoff()))
    }
}
