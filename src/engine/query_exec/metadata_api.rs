use super::SeriesId;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::time::Instant;

use crate::storage::SeriesSelection;

use super::{elapsed_nanos_u64, saturating_u64_from_usize, ChunkStorage, MetricSeries, Result};

const METADATA_LIST_PAGE_SIZE: usize = 4_096;

impl ChunkStorage {
    pub(in crate::engine::storage_engine) fn list_metrics_api(&self) -> Result<Vec<MetricSeries>> {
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

    pub(in crate::engine::storage_engine) fn list_metrics_with_wal_api(
        &self,
    ) -> Result<Vec<MetricSeries>> {
        self.ensure_open()?;
        let mut series = self
            .list_metrics_api()?
            .into_iter()
            .collect::<BTreeSet<_>>();
        for definition in self.wal_metric_series()? {
            series.insert(definition);
        }
        Ok(series.into_iter().collect())
    }

    pub(in crate::engine::storage_engine) fn select_series_api(
        &self,
        selection: &SeriesSelection,
    ) -> Result<Vec<MetricSeries>> {
        self.observability
            .query
            .select_series_calls_total
            .fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();

        let result = (|| -> Result<Vec<MetricSeries>> {
            self.ensure_open()?;
            self.request_background_persisted_refresh_if_needed();
            if selection.normalized_time_range()?.is_some() {
                self.record_range_query();
                #[cfg(test)]
                self.invoke_metadata_time_range_summary_hook();
            }
            self.select_series_impl(selection)
        })();

        self.observability
            .query
            .select_series_duration_nanos_total
            .fetch_add(elapsed_nanos_u64(started), Ordering::Relaxed);

        match result {
            Ok(series) => {
                self.observability
                    .query
                    .select_series_returned_total
                    .fetch_add(saturating_u64_from_usize(series.len()), Ordering::Relaxed);
                Ok(series)
            }
            Err(err) => {
                self.observability
                    .query
                    .select_series_errors_total
                    .fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
        }
    }
}

impl ChunkStorage {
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

        let retention_cutoff = self.active_retention_cutoff().unwrap_or(i64::MIN);
        let (live_series_ids, dead_series_page) =
            self.partition_series_by_retention(series_ids.iter().copied(), retention_cutoff);
        dead_series_ids.extend(dead_series_page);
        listed.extend(self.metric_series_for_ids(live_series_ids));
        Ok(())
    }

    fn wal_metric_series(&self) -> Result<Vec<MetricSeries>> {
        let Some(wal) = &self.persisted.wal else {
            return Ok(Vec::new());
        };

        let mut series = Vec::new();
        for definition in wal.committed_series_definitions_snapshot()? {
            series.push(MetricSeries {
                name: definition.metric,
                labels: definition.labels,
            });
        }
        Ok(series)
    }
}
