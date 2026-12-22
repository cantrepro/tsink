use std::ops::Range;

use crate::validation::{validate_labels, validate_metric};
use crate::{MetricSeries, QueryRowsPage, Result, Row, TsinkError};

use super::{saturating_u64_from_usize, ChunkStorage};

impl ChunkStorage {
    pub(crate) fn scan_series_rows(
        &self,
        series: &[MetricSeries],
        range: Range<i64>,
        offset: u64,
        limit: usize,
    ) -> Result<QueryRowsPage> {
        self.ensure_open()?;
        let Range { start, end } = range;
        if start >= end {
            return Err(TsinkError::InvalidTimeRange { start, end });
        }
        if limit == 0 {
            return Err(TsinkError::InvalidConfiguration(
                "scan limit must be greater than zero".into(),
            ));
        }
        self.request_background_persisted_refresh_if_needed();
        for item in series {
            validate_metric(&item.name)?;
            validate_labels(&item.labels)?;
        }

        let mut rows = Vec::new();
        let mut seen = 0_u64;
        let mut next_row_offset = None;
        for (series, id) in self.resolve_series_batch(series) {
            let Some(id) = id else { continue };
            let page = self.collect_raw_series_page(
                id,
                start,
                end,
                offset.saturating_sub(seen),
                Some(limit - rows.len()),
            )?;
            seen = seen.saturating_add(page.final_rows_seen);
            rows.extend(
                page.points.into_iter().map(|point| {
                    Row::with_labels(series.name.clone(), series.labels.clone(), point)
                }),
            );
            // Stop at the limit without decoding another chunk to look ahead.
            if rows.len() == limit {
                next_row_offset = Some(seen);
                break;
            }
        }
        Ok(QueryRowsPage {
            rows_scanned: saturating_u64_from_usize(rows.len()),
            truncated: next_row_offset.is_some(),
            next_row_offset,
            rows,
        })
    }
}
