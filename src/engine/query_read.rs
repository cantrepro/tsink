use crate::engine::query::{
    decode_chunk_points_in_range_into, decode_encoded_chunk_payload_in_range_into,
};
use crate::engine::tombstone;
use crate::query_memory::ReadCharge;

use super::state::{ActiveSeriesSnapshot, ActiveSeriesSnapshotCursor};
use super::*;

#[path = "query_read/cursor.rs"]
mod cursor;
use cursor::SeriesCursor;
#[path = "query_read/snapshot.rs"]
mod snapshot;

#[cfg(test)]
#[path = "query_read/tests.rs"]
mod tests;

impl ChunkStorage {
    #[cfg(test)]
    fn series_cursor(&self, series_id: SeriesId, start: i64, end: i64) -> Result<SeriesCursor> {
        let snapshot = self.snapshot_series_read_sources(series_id, start, end)?;
        Ok(self.cursor_from_snapshot(snapshot, start, end))
    }

    fn cursor_from_snapshot(
        &self,
        snapshot: snapshot::SeriesReadSnapshot,
        start: i64,
        end: i64,
    ) -> SeriesCursor {
        #[cfg(test)]
        self.invoke_query_merge_in_memory_source_snapshot_hook();
        let cursor = SeriesCursor::new(snapshot, start, end);
        #[cfg(test)]
        if cursor.reordered {
            self.observability
                .query
                .append_sort_path_queries_total
                .fetch_add(1, Ordering::Relaxed);
            self.invoke_query_append_sort_in_memory_source_snapshot_hook();
        } else {
            self.observability
                .query
                .merge_path_queries_total
                .fetch_add(1, Ordering::Relaxed);
        }
        cursor
    }

    pub(super) fn read_series_together(
        &self,
        start: i64,
        end: i64,
        resolve: impl FnOnce(&mut ReadCharge) -> Result<Vec<(MetricSeries, Option<SeriesId>)>>,
    ) -> Result<Vec<crate::SeriesPoints>> {
        let mut output = self.memory.queries.charge();
        let snapshots = {
            let (_visibility, cutoff) = self.visibility_with_retention()?;
            let resolved = resolve(&mut output)?;
            output.add(
                resolved
                    .len()
                    .saturating_mul(size_of::<snapshot::SeriesReadSnapshot>()),
            )?;
            resolved
                .into_iter()
                .map(|(series, id)| {
                    let view = id
                        .map(|id| self.snapshot_series_locked(id, start, end, cutoff))
                        .transpose()?;
                    Ok((series, view))
                })
                .collect::<Result<Vec<_>>>()?
        };
        // Decoding can take much longer than capture. Let writers publish
        // while these owned views are consumed.
        snapshots
            .into_iter()
            .map(|(series, snapshot)| {
                let mut points = Vec::new();
                if let Some(snapshot) = snapshot {
                    let mut cursor = self.cursor_from_snapshot(snapshot, start, end);
                    cursor.collect_into(&mut points, &mut output)?;
                }
                Ok(crate::SeriesPoints { series, points })
            })
            .collect()
    }

    pub(super) fn cursor_for_metric(
        &self,
        metric: &str,
        labels: &[Label],
        start: i64,
        end: i64,
    ) -> Result<Option<SeriesCursor>> {
        let snapshot = {
            // Resolve while holding the same fence as the snapshot. A full
            // delete may release this key and a backfill can assign a new ID.
            let (_visibility, cutoff) = self.visibility_with_retention()?;
            let id = self
                .catalog
                .registry
                .read()
                .resolve_existing(metric, labels);
            let Some(id) = id else { return Ok(None) };
            self.snapshot_series_locked(id.series_id, start, end, cutoff)?
        };
        Ok(Some(self.cursor_from_snapshot(snapshot, start, end)))
    }
}
