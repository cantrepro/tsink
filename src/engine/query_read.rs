use crate::engine::query::{
    decode_chunk_points_in_range_into, decode_encoded_chunk_payload_in_range_into, ReadRange,
};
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
        Ok(self.cursor_from_snapshot(snapshot))
    }

    fn cursor_from_snapshot(&self, snapshot: snapshot::SeriesReadSnapshot) -> SeriesCursor {
        #[cfg(test)]
        self.invoke_query_merge_in_memory_source_snapshot_hook();
        let cursor = SeriesCursor::new(snapshot);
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
        series: &[MetricSeries],
        start: i64,
        end: i64,
    ) -> Result<Vec<crate::SeriesPoints>> {
        let mut output = self.memory.queries.charge();
        let snapshots = {
            let (_visibility, cutoff) = self.visibility_with_retention()?;
            let resolved = self.resolve_series_batch(series, &mut output)?;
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
        self.collect_snapshots(snapshots, output)
    }

    pub(super) fn read_selection_together(
        &self,
        filter: &crate::query_matcher::CompiledSelection<'_>,
        start: i64,
        end: i64,
    ) -> Result<Vec<crate::SeriesPoints>> {
        let mut output = self.memory.queries.charge();
        let mut snapshots = Vec::new();
        let mut checks = Vec::new();
        let mut membership = output.separate();
        let same_range = filter.range == Some((start, end));
        {
            // One fence covers planning, key bindings, visibility summaries,
            // masks and BOTH sets of inputs. A concurrent provisional key has
            // no published points and therefore cannot qualify.
            let (_visibility, cutoff) = self.visibility_with_retention()?;
            let (from, until) = filter.range.unwrap_or((i64::MIN, i64::MAX));
            let from = from.max(cutoff.unwrap_or(i64::MIN));
            if from >= until {
                return Ok(Vec::new());
            }
            for id in self.selection_candidates(filter) {
                let qualifies = self.summary_match_locked(id, from, until);
                if qualifies == Some(false) {
                    continue;
                }
                let Some(key) = self.catalog.registry.read().decode_series_key(id) else {
                    continue;
                };
                if !filter.matches_key(&key.metric, &key.labels) {
                    continue;
                }
                if qualifies.is_none() && !same_range {
                    // Coarse bounds can straddle a gap. Pin only the two
                    // requested ranges, never their intervening history.
                    let check = self.snapshot_series_locked(id, from, until, cutoff)?;
                    if check.is_empty() {
                        continue;
                    }
                    membership.add(size_of::<(usize, snapshot::SeriesReadSnapshot)>())?;
                    checks.push((snapshots.len(), check));
                }
                let series = MetricSeries {
                    name: key.metric,
                    labels: key.labels,
                };
                output.series(&series)?;
                output.add(size_of::<snapshot::SeriesReadSnapshot>())?;
                let view = self.snapshot_series_locked(id, start, end, cutoff)?;
                snapshots.push((series, Some(view)));
            }
        }

        // Decode outside all engine locks, even for ambiguous membership.
        // Mark nonmembers before compacting so check indices stay valid.
        if !checks.is_empty() {
            for (index, check) in checks {
                if self.cursor_from_snapshot(check).next_visible()?.is_none() {
                    snapshots[index].1 = None;
                }
            }
            snapshots.retain(|(_, view)| view.is_some());
        }
        drop(membership);
        let mut result = self.collect_snapshots(snapshots, output)?;
        if same_range {
            result.retain(|item| !item.points.is_empty());
        }
        // Unrestricted discovery walks materialized IDs in increasing order.
        if filter.selection != &SeriesSelection::default() {
            result.sort_unstable_by(|a, b| a.series.cmp(&b.series));
        }
        Ok(result)
    }

    pub(super) fn read_metric_together(
        &self,
        metric: &str,
        start: i64,
        end: i64,
    ) -> Result<Vec<crate::SeriesPoints>> {
        let mut output = self.memory.queries.charge();
        let mut snapshots = Vec::new();
        {
            let (_visibility, cutoff) = self.visibility_with_retention()?;
            if cutoff.is_some_and(|ts| ts >= end) {
                return Ok(Vec::new());
            }
            let ids = self.catalog.registry.read().series_ids_for_metric(metric);
            for id in ids {
                // read_metric omits empty series. Avoid copying and charging
                // for their keys when capture has already ruled them out.
                let view = self.snapshot_series_locked(id, start, end, cutoff)?;
                if view.is_empty() {
                    continue;
                }
                if let Some(key) = self.catalog.registry.read().decode_series_key(id) {
                    let series = MetricSeries {
                        name: key.metric,
                        labels: key.labels,
                    };
                    output.series(&series)?;
                    output.add(size_of::<snapshot::SeriesReadSnapshot>())?;
                    snapshots.push((series, Some(view)));
                }
            }
        }
        self.collect_snapshots(snapshots, output)
    }

    fn collect_snapshots(
        &self,
        snapshots: Vec<(MetricSeries, Option<snapshot::SeriesReadSnapshot>)>,
        mut output: ReadCharge,
    ) -> Result<Vec<crate::SeriesPoints>> {
        // Decoding can take much longer than capture. Let writers publish
        // while these owned views are consumed.
        snapshots
            .into_iter()
            .map(|(series, snapshot)| {
                let mut points = Vec::new();
                if let Some(snapshot) = snapshot {
                    let mut cursor = self.cursor_from_snapshot(snapshot);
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
        Ok(Some(self.cursor_from_snapshot(snapshot)))
    }
}
