use super::ChunkStorage;
use crate::query_aggregation::aggregate;
use crate::validation::{validate_labels, validate_metric};
use crate::{
    DataPoint, Label, MetricSeries, QueryOptions, Result, SeriesPoints, SeriesSelection, TsinkError,
};

impl ChunkStorage {
    fn prepare_read(&self, metric: &str, opts: &QueryOptions) -> Result<()> {
        self.ensure_open()?;
        Self::validate_select_request(metric, &opts.labels, opts.start, opts.end)?;
        self.request_background_persisted_refresh_if_needed();
        Ok(())
    }

    pub(crate) fn query_iter(
        &self,
        metric: &str,
        opts: QueryOptions,
    ) -> Result<impl Iterator<Item = Result<DataPoint>> + Send + use<>> {
        self.prepare_read(metric, &opts)?;
        let mut cursor = if opts.limit == Some(0) {
            None
        } else {
            self.cursor_for_metric(metric, &opts.labels, opts.start, opts.end)?
        };
        let mut skip = opts.offset;
        let mut remaining = opts.limit.unwrap_or(usize::MAX);
        Ok(std::iter::from_fn(move || {
            while remaining > 0 {
                match cursor.as_mut()?.next_visible() {
                    Ok(Some(_)) if skip != 0 => skip -= 1,
                    Ok(Some(point)) => {
                        remaining -= 1;
                        if remaining == 0 {
                            cursor = None;
                        }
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

    #[cfg(test)]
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

    #[cfg(test)]
    pub fn select_into(
        &self,
        metric: &str,
        labels: &[Label],
        start: i64,
        end: i64,
        out: &mut Vec<DataPoint>,
    ) -> Result<()> {
        self.collect_into(
            metric,
            QueryOptions::new(start, end).with_labels(labels.to_vec()),
            out,
        )
    }

    pub(crate) fn collect_into(
        &self,
        metric: &str,
        opts: QueryOptions,
        out: &mut Vec<DataPoint>,
    ) -> Result<()> {
        out.clear();
        let mut charge = self.memory.queries.charge();
        let result = if opts.offset == 0 && opts.limit.is_none() {
            self.prepare_read(metric, &opts)?;
            let Some(mut cursor) =
                self.cursor_for_metric(metric, &opts.labels, opts.start, opts.end)?
            else {
                return Ok(());
            };
            cursor.collect_into(out, &mut charge)
        } else {
            self.query_iter(metric, opts)?
                .try_for_each(|point| charge.push(out, point?))
        };
        if result.is_err() {
            out.clear();
        }
        result
    }

    pub fn select_with_options(&self, metric: &str, opts: QueryOptions) -> Result<Vec<DataPoint>> {
        let Some(aggregation) = opts.aggregation else {
            let mut out = Vec::new();
            self.collect_into(metric, opts, &mut out)?;
            return Ok(out);
        };
        self.prepare_read(metric, &opts)?;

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

        if opts.downsample.is_none() && opts.offset != 0 {
            return Ok(Vec::new());
        }
        let Some(mut cursor) =
            self.cursor_for_metric(metric, &opts.labels, opts.start, opts.end)?
        else {
            return Ok(Vec::new());
        };
        let point = match (opts.downsample, aggregation) {
            (None, crate::Aggregation::First) => cursor.next_visible()?,
            (None, crate::Aggregation::Last) => cursor.latest()?,
            _ => {
                return aggregate(
                    std::iter::from_fn(|| cursor.next_visible().transpose()),
                    aggregation,
                    &opts,
                    &self.memory.queries,
                )
            }
        };
        let mut output = Vec::new();
        if let Some(point) = point {
            self.memory.queries.charge().push(&mut output, point)?;
        }
        Ok(output)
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
            validate_labels(item.labels())?;
        }
        self.read_series_together(series, start, end)
    }

    pub(crate) fn read_selection(
        &self,
        selection: &SeriesSelection,
        start: i64,
        end: i64,
    ) -> Result<Vec<SeriesPoints>> {
        self.ensure_open()?;
        if start >= end {
            return Err(TsinkError::InvalidTimeRange { start, end });
        }
        let filter = selection.compile()?;
        self.request_background_persisted_refresh_if_needed();
        self.read_selection_together(&filter, start, end)
    }

    pub fn select_all(&self, metric: &str, start: i64, end: i64) -> Result<Vec<SeriesPoints>> {
        self.ensure_open()?;
        validate_metric(metric)?;
        self.request_background_persisted_refresh_if_needed();

        if start >= end {
            return Err(TsinkError::InvalidTimeRange { start, end });
        }

        let mut result = self.read_metric_together(metric, start, end)?;
        result.retain(|s| !s.points.is_empty());
        result.sort_unstable_by(|a, b| a.series.labels().cmp(b.series.labels()));
        Ok(result)
    }

    pub(in crate::engine::storage_engine) fn validate_select_request(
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
