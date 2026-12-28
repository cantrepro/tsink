use super::super::*;

impl ChunkStorage {
    pub(in super::super) fn evict_persisted_sealed_chunks(&self) {
        self.persisted_sealed_budget_context()
            .evict_persisted_sealed_chunks()
    }

    pub(in super::super) fn enforce_memory_budget_if_needed(&self) -> Result<()> {
        let budget_enforcement = self.persisted_sealed_budget_context();
        let budget = self.memory_budget_value();
        if budget == usize::MAX || self.memory.used_bytes_value() <= budget {
            return Ok(());
        }

        if !budget_enforcement.has_persisted_lanes {
            return Ok(());
        }

        let _backpressure_guard = budget_enforcement.backpressure_lock.lock();
        if self.memory.used_bytes_value() <= budget {
            return Ok(());
        }

        let sealed_through = self.flush_all_active()?;
        self.prune_empty_active_series();
        if self.memory.used_bytes_value() <= budget {
            return Ok(());
        }

        self.persist_segment_through(sealed_through)?;

        if self.memory.used_bytes_value() > budget {
            budget_enforcement.evict_persisted_sealed_chunks_to_budget_locked(budget);
        }

        Ok(())
    }
}
