use super::{ChunkStorage, MetricSeries, Result, SeriesId};
use crate::storage::SeriesSelection;

const METADATA_LIST_PAGE_SIZE: usize = 4_096;

impl ChunkStorage {
    pub fn list_metrics(&self) -> Result<Vec<MetricSeries>> {
        let _bindings = self.catalog.edit_publication.read();
        self.ensure_open()?;
        self.request_background_persisted_refresh_if_needed();
        let generation_before = self.live_series_pruning_generation();
        let mut listed = Vec::new();
        let mut dead_series_ids = Vec::new();
        let mut cursor = None;

        loop {
            let page = self.materialized_series_page_after(cursor, METADATA_LIST_PAGE_SIZE);
            if page.is_empty() {
                break;
            }

            cursor = page.last().copied();
            self.append_live_metric_series_page(&page, &mut listed, &mut dead_series_ids)?;

            if page.len() < METADATA_LIST_PAGE_SIZE {
                break;
            }
        }

        self.prune_dead_materialized_series_ids_if_stable(dead_series_ids, Some(generation_before));

        Ok(listed)
    }

    pub fn select_series(&self, selection: &SeriesSelection) -> Result<Vec<MetricSeries>> {
        let _bindings = self.catalog.edit_publication.read();
        self.ensure_open()?;
        self.request_background_persisted_refresh_if_needed();
        #[cfg(test)]
        if selection.normalized_time_range()?.is_some() {
            self.invoke_metadata_time_range_summary_hook();
        }
        self.select_series_impl(selection)
    }

    fn append_live_metric_series_page(
        &self,
        series_ids: &[SeriesId],
        listed: &mut Vec<MetricSeries>,
        dead_series_ids: &mut Vec<SeriesId>,
    ) -> Result<()> {
        if series_ids.is_empty() {
            return Ok(());
        }

        let missing_series_ids =
            self.missing_visibility_summary_series_ids(series_ids.iter().copied());
        if !missing_series_ids.is_empty() {
            self.refresh_series_visible_timestamp_cache(missing_series_ids)?;
        }

        let retention_cutoff = self.active_retention_cutoff()?.unwrap_or(i64::MIN);
        let (live_series_ids, dead_series_page) =
            self.partition_series_by_retention(series_ids.iter().copied(), retention_cutoff);
        dead_series_ids.extend(dead_series_page);
        listed.extend(self.metric_series_for_ids(live_series_ids));
        Ok(())
    }
}
