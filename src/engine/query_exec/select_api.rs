use std::sync::atomic::Ordering;
use std::time::Instant;

use super::{
    apply_offset_limit_in_place, elapsed_nanos_u64, saturating_u64_from_usize, ChunkStorage,
    PersistedReads, RawSeriesPagination,
};
use crate::query_aggregation::{aggregate_series, downsample_points};
use crate::validation::{validate_labels, validate_metric};
use crate::{DataPoint, Label, MetricSeries, QueryOptions, Result, SeriesPoints, TsinkError};

impl ChunkStorage {
    pub(crate) fn query_iter(
        &self,
        metric: &str,
        opts: QueryOptions,
    ) -> Result<impl Iterator<Item = Result<DataPoint>> + Send + use<>> {
        self.ensure_open()?;
        Self::validate_select_request(metric, &opts.labels, opts.start, opts.end)?;
        self.record_range_query();
        self.request_background_persisted_refresh_if_needed();
        let mut cursor = self.cursor_for_metric(metric, &opts.labels, opts.start, opts.end)?;
        let mut skip = opts.offset;
        let mut remaining = opts.limit.unwrap_or(usize::MAX);
        Ok(std::iter::from_fn(move || {
            while remaining > 0 {
                match cursor.as_mut()?.next_visible() {
                    Ok(Some(_)) if skip != 0 => skip -= 1,
                    Ok(Some(point)) => {
                        remaining -= 1;
                        return Some(Ok(point));
                    }
                    Ok(None) => break,
                    Err(err) => {
                        cursor = None;
                        return Some(Err(err));
                    }
                }
            }
            cursor = None;
            None
        })
        .fuse())
    }

    pub fn select(
        &self,
        metric: &str,
        labels: &[Label],
        start: i64,
        end: i64,
    ) -> Result<Vec<DataPoint>> {
        self.observability
            .query
            .select_calls_total
            .fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();

        let result = (|| -> Result<Vec<DataPoint>> {
            self.ensure_open()?;
            Self::validate_select_request(metric, labels, start, end)?;
            self.request_background_persisted_refresh_if_needed();

            let mut out = Vec::new();
            let stats = self.select_into_impl(metric, labels, start, end, &mut out)?;
            self.record_range_query();
            self.record_persisted_reads(stats);
            Ok(out)
        })();

        self.observability
            .query
            .select_duration_nanos_total
            .fetch_add(elapsed_nanos_u64(started), Ordering::Relaxed);

        match result {
            Ok(points) => {
                self.observability
                    .query
                    .select_points_returned_total
                    .fetch_add(saturating_u64_from_usize(points.len()), Ordering::Relaxed);
                Ok(points)
            }
            Err(err) => {
                self.observability
                    .query
                    .select_errors_total
                    .fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
        }
    }

    pub fn select_into(
        &self,
        metric: &str,
        labels: &[Label],
        start: i64,
        end: i64,
        out: &mut Vec<DataPoint>,
    ) -> Result<()> {
        self.ensure_open()?;
        Self::validate_select_request(metric, labels, start, end)?;
        self.request_background_persisted_refresh_if_needed();
        let stats = self.select_into_impl(metric, labels, start, end, out)?;
        self.record_range_query();
        self.record_persisted_reads(stats);
        Ok(())
    }

    pub fn select_with_options(&self, metric: &str, opts: QueryOptions) -> Result<Vec<DataPoint>> {
        self.observability
            .query
            .select_with_options_calls_total
            .fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();

        let result = (|| -> Result<Vec<DataPoint>> {
            self.ensure_open()?;
            validate_metric(metric)?;
            validate_labels(&opts.labels)?;
            self.request_background_persisted_refresh_if_needed();

            if opts.start >= opts.end {
                return Err(TsinkError::InvalidTimeRange {
                    start: opts.start,
                    end: opts.end,
                });
            }

            if let Some(downsample) = opts.downsample {
                if downsample.interval <= 0 {
                    return Err(TsinkError::InvalidConfiguration(
                        "downsample interval must be positive".to_string(),
                    ));
                }
            }
            self.record_range_query();

            if opts.limit == Some(0) {
                return Ok(Vec::new());
            }

            let Some(aggregation) = opts.aggregation else {
                let page = self.select_raw_series_page(
                    metric,
                    &opts.labels,
                    opts.start,
                    opts.end,
                    RawSeriesPagination::new(saturating_u64_from_usize(opts.offset), opts.limit),
                )?;
                self.record_persisted_reads(page.stats);
                return Ok(page.points);
            };
            if opts.downsample.is_none()
                && matches!(
                    aggregation,
                    crate::Aggregation::First | crate::Aggregation::Last
                )
            {
                if opts.offset != 0 {
                    return Ok(Vec::new());
                }
                let Some(mut cursor) =
                    self.cursor_for_metric(metric, &opts.labels, opts.start, opts.end)?
                else {
                    return Ok(Vec::new());
                };
                let point = if aggregation == crate::Aggregation::First {
                    cursor.next_visible()?
                } else {
                    cursor.latest()?
                };
                self.record_persisted_reads(cursor.reads());
                return Ok(point.into_iter().collect());
            }
            let mut points = Vec::new();
            let stats =
                self.select_into_impl(metric, &opts.labels, opts.start, opts.end, &mut points)?;
            self.record_persisted_reads(stats);
            let mut processed = if let Some(window) = opts.downsample {
                downsample_points(&points, window.interval, aggregation, opts.start, opts.end)?
            } else {
                aggregate_series(&points, aggregation)?
                    .into_iter()
                    .collect()
            };
            apply_offset_limit_in_place(
                &mut processed,
                saturating_u64_from_usize(opts.offset),
                opts.limit,
            );

            Ok(processed)
        })();

        self.observability
            .query
            .select_with_options_duration_nanos_total
            .fetch_add(elapsed_nanos_u64(started), Ordering::Relaxed);

        match result {
            Ok(points) => {
                self.observability
                    .query
                    .select_with_options_points_returned_total
                    .fetch_add(saturating_u64_from_usize(points.len()), Ordering::Relaxed);
                Ok(points)
            }
            Err(err) => {
                self.observability
                    .query
                    .select_with_options_errors_total
                    .fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
        }
    }

    pub fn select_many(
        &self,
        series: &[MetricSeries],
        start: i64,
        end: i64,
    ) -> Result<Vec<SeriesPoints>> {
        self.ensure_open()?;
        if start >= end {
            return Err(TsinkError::InvalidTimeRange { start, end });
        }
        self.request_background_persisted_refresh_if_needed();

        for item in series {
            validate_metric(&item.name)?;
            validate_labels(&item.labels)?;
        }
        let resolved = self.resolve_series_batch(series);

        let mut out = Vec::with_capacity(resolved.len());
        let mut persisted_stats = PersistedReads::default();
        for (series, series_id) in resolved {
            let points = match series_id {
                Some(series_id) => {
                    let (points, stats) = self.collect_points_for_series(series_id, start, end)?;
                    persisted_stats.accumulate(stats);
                    points
                }
                None => Vec::new(),
            };
            out.push(SeriesPoints { series, points });
        }
        self.record_range_query();
        self.record_persisted_reads(persisted_stats);
        Ok(out)
    }

    pub fn select_all(
        &self,
        metric: &str,
        start: i64,
        end: i64,
    ) -> Result<Vec<(Vec<Label>, Vec<DataPoint>)>> {
        self.observability
            .query
            .select_all_calls_total
            .fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();

        let result = (|| -> Result<Vec<(Vec<Label>, Vec<DataPoint>)>> {
            self.ensure_open()?;
            validate_metric(metric)?;
            self.request_background_persisted_refresh_if_needed();

            if start >= end {
                return Err(TsinkError::InvalidTimeRange { start, end });
            }

            let mut series_with_labels = self.resolved_series_for_metric(metric);
            if series_with_labels.is_empty() {
                return Ok(Vec::new());
            }
            series_with_labels.sort_by(|a, b| a.1.labels.cmp(&b.1.labels));

            let mut persisted_stats = PersistedReads::default();
            let mut out = Vec::new();
            for (series_id, series) in series_with_labels {
                let (points, stats) = self.collect_points_for_series(series_id, start, end)?;
                if points.is_empty() {
                    continue;
                }
                persisted_stats.accumulate(stats);
                out.push((series.labels, points));
            }
            self.record_range_query();
            self.record_persisted_reads(persisted_stats);
            Ok(out)
        })();

        self.observability
            .query
            .select_all_duration_nanos_total
            .fetch_add(elapsed_nanos_u64(started), Ordering::Relaxed);

        match result {
            Ok(series) => {
                let points_returned = series.iter().map(|(_, points)| points.len()).sum::<usize>();
                self.observability
                    .query
                    .select_all_series_returned_total
                    .fetch_add(saturating_u64_from_usize(series.len()), Ordering::Relaxed);
                self.observability
                    .query
                    .select_all_points_returned_total
                    .fetch_add(
                        saturating_u64_from_usize(points_returned),
                        Ordering::Relaxed,
                    );
                Ok(series)
            }
            Err(err) => {
                self.observability
                    .query
                    .select_all_errors_total
                    .fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
        }
    }

    pub(super) fn validate_select_request(
        metric: &str,
        labels: &[Label],
        start: i64,
        end: i64,
    ) -> Result<()> {
        validate_metric(metric)?;
        validate_labels(labels)?;
        if start >= end {
            return Err(TsinkError::InvalidTimeRange { start, end });
        }
        Ok(())
    }
}
