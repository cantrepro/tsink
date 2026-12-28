//! Keep retention relative to the same visible data at a given clock time,
//! whether the data arrived through ingestion, log replay or a segment.

use super::*;

#[derive(Clone, Copy)]
pub(in crate::engine::storage_engine) struct Retention<'a>(&'a ChunkStorage);

impl ChunkStorage {
    pub(in crate::engine::storage_engine) fn retention(&self) -> Option<Retention<'_>> {
        self.runtime.retention_enforced.then_some(Retention(self))
    }

    pub(in crate::engine::storage_engine) fn active_retention_cutoff(&self) -> Result<Option<i64>> {
        let Some(retention) = self.retention() else {
            return Ok(None);
        };
        let (_guard, now) = retention.read_clock()?;
        Ok(retention.cutoff(now))
    }

    // Pin the cutoff with the chunks and tombstones in a query snapshot.
    pub(in crate::engine::storage_engine) fn visibility_with_retention(
        &self,
    ) -> Result<(RwLockReadGuard<'_, ()>, Option<i64>)> {
        let view = if let Some(retention) = self.retention() {
            let (guard, now) = retention.read_clock()?;
            (guard, retention.cutoff(now))
        } else {
            (self.visibility_read_fence(), None)
        };
        // An edit may have fenced the database while this read waited
        // for publication. Only snapshots already captured may outlive it.
        self.ensure_open()?;
        Ok(view)
    }
}

impl<'a> Retention<'a> {
    fn cutoff(self, now: i64) -> Option<i64> {
        self.0
            .retention_reference_at(now)
            .map(|reference| reference.saturating_sub(self.0.runtime.retention_window))
    }

    fn needs_refresh(self, ceiling: i64) -> bool {
        if self.0.runtime.future_skew_window == 0 {
            return false;
        }
        let visibility = &self.0.visibility;
        let next = visibility.next_skew_timestamp.load(Ordering::Acquire);
        (next != i64::MAX && next <= ceiling)
            || visibility
                .max_bounded_observed_timestamp
                .load(Ordering::Acquire)
                > ceiling
    }

    fn read_clock(self) -> Result<(RwLockReadGuard<'a, ()>, i64)> {
        let store = self.0;
        let guard = store.visibility_read_fence();
        let now = store.current_timestamp_units();
        if !self.needs_refresh(now.saturating_add(store.runtime.future_skew_window)) {
            return Ok((guard, now));
        }

        // Only a skew crossing or a clock rollback needs work. Recheck
        // after taking the exclusive fence in case another reader won.
        drop(guard);
        let exclusive = store.visibility_write_fence();
        let now = store.current_timestamp_units();
        let ceiling = now.saturating_add(store.runtime.future_skew_window);
        if self.needs_refresh(ceiling) {
            store.refresh_skewed_series_locked(ceiling)?;
        }
        Ok((RwLockWriteGuard::downgrade(exclusive), now))
    }

    pub(in crate::engine::storage_engine) fn admission_cutoff(
        self,
        points: impl Iterator<Item = (SeriesId, i64)>,
    ) -> Result<i64> {
        let (_guard, now) = self.read_clock()?;
        if self.0.runtime.future_skew_window == 0 {
            return Ok(now.saturating_sub(self.0.runtime.retention_window));
        }
        let ceiling = now.saturating_add(self.0.runtime.future_skew_window);
        let mut reference = self.0.retention_reference_at(now).unwrap_or(now);
        // A point masked by a prior delete cannot expire its batch peers.
        let tombstones = self.0.visibility.tombstones.read();
        for (id, ts) in points {
            if ts > reference
                && ts <= ceiling
                && ChunkStorage::timestamp_survives_tombstones(
                    ts,
                    tombstones.get(&id).map(Vec::as_slice),
                )
            {
                reference = ts;
            }
        }
        Ok(reference.saturating_sub(self.0.runtime.retention_window))
    }
}
