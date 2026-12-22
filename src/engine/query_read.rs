use crate::engine::query::{
    decode_chunk_points_in_range_into, decode_encoded_chunk_payload_in_range_into,
};
use crate::engine::tombstone;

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

#[derive(Debug, Clone, Copy)]
pub(super) struct RawSeriesPagination {
    offset: u64,
    limit: Option<usize>,
}

impl RawSeriesPagination {
    pub(super) fn new(offset: u64, limit: Option<usize>) -> Self {
        Self { offset, limit }
    }
}

#[derive(Debug, Default)]
pub(super) struct RawSeriesScanPage {
    pub(super) points: Vec<DataPoint>,
    pub(super) final_rows_seen: u64,
}

impl ChunkStorage {
    fn series_cursor(&self, series_id: SeriesId, start: i64, end: i64) -> Result<SeriesCursor> {
        let snapshot = self.snapshot_series_read_sources(series_id, start, end)?;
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
        Ok(cursor)
    }

    pub(super) fn cursor_for_metric(
        &self,
        metric: &str,
        labels: &[Label],
        start: i64,
        end: i64,
    ) -> Result<Option<SeriesCursor>> {
        let id = self
            .catalog
            .registry
            .read()
            .resolve_existing(metric, labels)
            .map(|s| s.series_id);
        id.map(|id| self.series_cursor(id, start, end)).transpose()
    }

    pub(super) fn collect_points_for_series_into(
        &self,
        series_id: SeriesId,
        start: i64,
        end: i64,
        out: &mut Vec<DataPoint>,
    ) -> Result<()> {
        let mut cursor = self.series_cursor(series_id, start, end)?;
        out.clear();
        while let Some(point) = cursor.next_visible()? {
            out.push(point);
        }
        Ok(())
    }
    pub(super) fn collect_points_for_series(
        &self,
        series_id: SeriesId,
        start: i64,
        end: i64,
    ) -> Result<Vec<DataPoint>> {
        let mut out = Vec::new();
        self.collect_points_for_series_into(series_id, start, end, &mut out)?;
        Ok(out)
    }

    pub(super) fn select_into_impl(
        &self,
        metric: &str,
        labels: &[Label],
        start: i64,
        end: i64,
        out: &mut Vec<DataPoint>,
    ) -> Result<()> {
        let Some(series_id) = self
            .catalog
            .registry
            .read()
            .resolve_existing(metric, labels)
            .map(|resolution| resolution.series_id)
        else {
            out.clear();
            return Ok(());
        };
        self.collect_points_for_series_into(series_id, start, end, out)
    }

    pub(super) fn select_raw_series_page(
        &self,
        metric: &str,
        labels: &[Label],
        start: i64,
        end: i64,
        pagination: RawSeriesPagination,
    ) -> Result<RawSeriesScanPage> {
        let Some(series_id) = self
            .catalog
            .registry
            .read()
            .resolve_existing(metric, labels)
            .map(|resolution| resolution.series_id)
        else {
            return Ok(RawSeriesScanPage::default());
        };
        self.collect_raw_series_page(series_id, start, end, pagination.offset, pagination.limit)
    }

    pub(super) fn collect_raw_series_page(
        &self,
        series_id: SeriesId,
        start: i64,
        end: i64,
        offset: u64,
        limit: Option<usize>,
    ) -> Result<RawSeriesScanPage> {
        let mut cursor = self.series_cursor(series_id, start, end)?;
        let mut page = RawSeriesScanPage::default();
        while limit.is_none_or(|n| page.points.len() < n) {
            let Some(point) = cursor.next_visible()? else {
                break;
            };
            page.final_rows_seen = page.final_rows_seen.saturating_add(1);
            if page.final_rows_seen > offset {
                page.points.push(point);
            }
        }
        Ok(page)
    }
}
