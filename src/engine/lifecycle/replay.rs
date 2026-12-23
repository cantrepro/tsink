use super::*;

impl LifecyclePublicationContext<'_> {
    fn register_series_definitions(
        self,
        definitions: &[crate::engine::wal::SeriesDefinitionFrame],
    ) -> Result<()> {
        let replayed_series_ids = self.mutate_registry(|registry| -> Result<Vec<SeriesId>> {
            let mut replayed_series_ids = Vec::with_capacity(definitions.len());
            for definition in definitions {
                let resolution = registry.register_series_with_id(
                    definition.series_id,
                    &definition.metric,
                    &definition.labels,
                )?;
                if resolution.created {
                    replayed_series_ids.push(definition.series_id);
                }
            }
            Ok(replayed_series_ids)
        })?;
        self.registry_bookkeeping
            .mark_series_pending(replayed_series_ids);
        Ok(())
    }
}

impl ChunkStorage {
    pub(in super::super) fn replay_from_wal(
        &self,
        replay_highwater: WalHighWatermark,
    ) -> Result<()> {
        let Some(wal) = self.persisted.wal.as_ref() else {
            return Ok(());
        };
        let publication = self.lifecycle_publication_context();
        let mut stream = wal.replay_committed_write_stream_after(replay_highwater)?;
        while let Some(write) = stream.next_write()? {
            publication.register_series_definitions(&write.series_definitions)?;
            self.replay_wal_sample_batches(write.sample_batches)
                .map_err(|err| match err {
                    TsinkError::DataCorruption(err) => TsinkError::DataCorruption(format!(
                        "WAL segment {}, frame {} cannot be applied: {err}",
                        write.highwater.segment, write.highwater.frame
                    )),
                    other => other,
                })?;
        }
        Ok(())
    }
}
