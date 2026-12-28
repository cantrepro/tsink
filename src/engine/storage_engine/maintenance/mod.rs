//! Persisted refresh, retention, and registry-persistence coordination.

mod budget_enforcement;
mod catalog_refresh;
mod memory_accounting;
mod memory_retention;
mod post_flush;
mod reclamation;
mod registry_persistence;

pub(super) use memory_retention::MemoryRetention;

impl super::ChunkStorage {
    // A bounded future timestamp can advance the read and admission cutoff,
    // then disappear after a delete. Only wall-clock expiry is irreversible.
    fn reclamation_cutoff(&self, now: i64) -> i64 {
        now.saturating_sub(self.runtime.retention_window)
    }
}
