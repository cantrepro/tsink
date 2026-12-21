use crate::engine::query::TieredQueryPlan;
use crate::validation::{validate_labels, validate_metric};
use crate::{MetricSeries, Result, Row, TsinkError};

use super::{
    validate_query_rows_scan_options, ChunkStorage, PersistedTierFetchStats, QueryRowsPage,
    QueryRowsScanOptions, RawSeriesScanPage, SeriesId,
};

impl ChunkStorage {
    fn scan_resolved_series_rows_with_plan(
        &self,
        resolved: &[(MetricSeries, Option<SeriesId>)],
        start: i64,
        end: i64,
        plan: TieredQueryPlan,
        options: QueryRowsScanOptions,
    ) -> Result<QueryRowsPage> {
        let context = self.series_query_context();
        let max_rows = options.max_rows;
        let row_offset = options.row_offset.unwrap_or(0);

        let mut response = QueryRowsPage {
            rows_scanned: 0,
            truncated: false,
            next_row_offset: None,
            rows: Vec::new(),
        };
        let mut stream_row_offset = 0u64;
        let mut persisted_stats = PersistedTierFetchStats::default();

        for (index, (series, series_id)) in resolved.iter().enumerate() {
            let page = match series_id {
                Some(series_id) => context.collect_raw_series_page(
                    *series_id,
                    start,
                    end,
                    plan,
                    row_offset.saturating_sub(stream_row_offset),
                    max_rows.and_then(|max| max.checked_sub(response.rows.len())),
                )?,
                None => RawSeriesScanPage::default(),
            };
            persisted_stats.accumulate(page.stats);
            stream_row_offset = stream_row_offset.saturating_add(page.final_rows_seen);

            if !page.points.is_empty() {
                response.rows_scanned = response
                    .rows_scanned
                    .saturating_add(u64::try_from(page.points.len()).unwrap_or(u64::MAX));
                response.rows.extend(page.points.into_iter().map(|point| {
                    Row::with_labels(series.name.clone(), series.labels.clone(), point)
                }));
            }

            if !page.reached_end {
                response.truncated = true;
                response.next_row_offset = Some(stream_row_offset);
                break;
            }

            if max_rows.is_some_and(|max| response.rows.len() >= max) {
                if index + 1 < resolved.len() {
                    response.truncated = true;
                    response.next_row_offset = Some(stream_row_offset);
                }
                break;
            }
        }

        self.record_query_tier_plan(plan);
        self.record_persisted_tier_fetch_stats(persisted_stats);
        Ok(response)
    }

    pub(in crate::engine::storage_engine) fn scan_series_rows_api(
        &self,
        series: &[MetricSeries],
        start: i64,
        end: i64,
        options: QueryRowsScanOptions,
    ) -> Result<QueryRowsPage> {
        let context = self.series_query_context();
        self.ensure_open()?;
        if start >= end {
            return Err(TsinkError::InvalidTimeRange { start, end });
        }
        validate_query_rows_scan_options(options)?;
        self.request_background_persisted_refresh_if_needed();

        for item in series {
            validate_metric(&item.name)?;
            validate_labels(&item.labels)?;
        }
        let resolved = context.resolve_series_batch(series);
        let plan = context.query_tier_plan(start, end);
        self.scan_resolved_series_rows_with_plan(&resolved, start, end, plan, options)
    }

    pub(in crate::engine::storage_engine) fn scan_metric_rows_api(
        &self,
        metric: &str,
        start: i64,
        end: i64,
        options: QueryRowsScanOptions,
    ) -> Result<QueryRowsPage> {
        let context = self.series_query_context();
        self.ensure_open()?;
        validate_metric(metric)?;
        if start >= end {
            return Err(TsinkError::InvalidTimeRange { start, end });
        }
        validate_query_rows_scan_options(options)?;
        self.request_background_persisted_refresh_if_needed();

        let mut resolved = context
            .resolved_series_for_metric(metric)
            .into_iter()
            .map(|(series_id, series)| (series, Some(series_id)))
            .collect::<Vec<_>>();
        if resolved.is_empty() {
            return Ok(QueryRowsPage {
                rows_scanned: 0,
                truncated: false,
                next_row_offset: None,
                rows: Vec::new(),
            });
        }
        resolved.sort_by(|a, b| a.0.labels.cmp(&b.0.labels));

        let plan = context.query_tier_plan(start, end);
        self.scan_resolved_series_rows_with_plan(&resolved, start, end, plan, options)
    }
}
