use super::{saturating_u64_from_usize, ChunkStorage, RawSeriesPagination};
use crate::query_aggregation::aggregate;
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
        let mut out = Vec::new();
        self.select_into(metric, labels, start, end, &mut out)?;
        Ok(out)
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
        self.select_into_impl(metric, labels, start, end, out)
    }

    pub fn select_with_options(&self, metric: &str, opts: QueryOptions) -> Result<Vec<DataPoint>> {
        self.ensure_open()?;
        Self::validate_select_request(metric, &opts.labels, opts.start, opts.end)?;
        self.request_background_persisted_refresh_if_needed();

        if let Some(downsample) = opts.downsample {
            if downsample.interval <= 0 {
                return Err(TsinkError::InvalidConfiguration(
                    "downsample interval must be positive".to_string(),
                ));
            }
        }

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
            return Ok(page.points);
        };
        if opts.downsample.is_none() && opts.offset != 0 {
            return Ok(Vec::new());
        }
        let Some(mut cursor) =
            self.cursor_for_metric(metric, &opts.labels, opts.start, opts.end)?
        else {
            return Ok(Vec::new());
        };
        let processed = match (opts.downsample, aggregation) {
            (None, crate::Aggregation::First) => cursor.next_visible()?.into_iter().collect(),
            (None, crate::Aggregation::Last) => cursor.latest()?.into_iter().collect(),
            _ => aggregate(
                std::iter::from_fn(|| cursor.next_visible().transpose()),
                aggregation,
                &opts,
            )?,
        };
        Ok(processed)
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
        for (series, series_id) in resolved {
            let points = match series_id {
                Some(series_id) => self.collect_points_for_series(series_id, start, end)?,
                None => Vec::new(),
            };
            out.push(SeriesPoints { series, points });
        }
        Ok(out)
    }

    pub fn select_all(
        &self,
        metric: &str,
        start: i64,
        end: i64,
    ) -> Result<Vec<(Vec<Label>, Vec<DataPoint>)>> {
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
        let mut out = Vec::new();
        for (series_id, series) in series_with_labels {
            let points = self.collect_points_for_series(series_id, start, end)?;
            if points.is_empty() {
                continue;
            }
            out.push((series.labels, points));
        }
        Ok(out)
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
