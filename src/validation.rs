use std::collections::HashSet;

use crate::label::{MAX_LABEL_NAME_LEN, MAX_LABEL_VALUE_LEN};
use crate::{Label, Result, TsinkError};

pub(crate) fn validate_metric(metric: &str) -> Result<()> {
    if metric.is_empty() {
        return Err(TsinkError::MetricRequired);
    }
    if metric.len() > crate::label::MAX_METRIC_NAME_LEN {
        return Err(TsinkError::InvalidMetricName(format!(
            "metric name too long: {} bytes (max {})",
            metric.len(),
            crate::label::MAX_METRIC_NAME_LEN
        )));
    }
    Ok(())
}

pub(crate) fn validate_label_name(name: &str) -> Result<()> {
    if name.is_empty() {
        return Err(TsinkError::InvalidLabel(
            "label name must be non-empty".into(),
        ));
    }
    if name.len() > MAX_LABEL_NAME_LEN {
        return Err(TsinkError::InvalidLabel(format!(
            "label name exceeds {MAX_LABEL_NAME_LEN} bytes"
        )));
    }
    Ok(())
}

pub(crate) fn validate_label_value(value: &str) -> Result<()> {
    if value.len() > MAX_LABEL_VALUE_LEN {
        return Err(TsinkError::InvalidLabel(format!(
            "label value exceeds {MAX_LABEL_VALUE_LEN} bytes"
        )));
    }
    Ok(())
}

pub(crate) fn validate_labels(labels: &[Label]) -> Result<()> {
    if labels.len() > u16::MAX as usize {
        return Err(TsinkError::InvalidLabel(
            "too many labels (max 65535)".into(),
        ));
    }
    let mut seen_names = (labels.len() > 8).then(|| HashSet::with_capacity(labels.len()));
    for (index, label) in labels.iter().enumerate() {
        validate_label_name(&label.name)?;
        validate_label_value(&label.value)?;
        let duplicate = match &mut seen_names {
            Some(seen) => !seen.insert(label.name.as_str()),
            None => labels[..index].iter().any(|other| other.name == label.name),
        };
        if duplicate {
            return Err(TsinkError::InvalidLabel(format!(
                "duplicate label '{}'",
                label.name
            )));
        }
    }
    Ok(())
}

pub(crate) const MAX_WRITE_ROWS: usize = 1 << 20;
pub(crate) const MAX_WRITE_BYTES: usize = 64 * 1024 * 1024;

// Bound work before cloning caller-owned rows. Charge each repeated key at
// its full definition size so the total also bounds a transaction's WAL
// definition records, regardless of which series already exist.
pub(crate) fn validate_batch(rows: &[crate::Row]) -> Result<()> {
    if rows.len() > MAX_WRITE_ROWS {
        return Err(TsinkError::BatchTooLarge {
            unit: "rows",
            actual: rows.len(),
            limit: MAX_WRITE_ROWS,
        });
    }
    let mut bytes = 0usize;
    for row in rows {
        validate_row(row)?;
        let key_bytes = row.labels().iter().fold(12 + row.metric().len(), |n, l| {
            n.saturating_add(4 + l.name.len() + l.value.len())
        });
        bytes =
            bytes
                .saturating_add(key_bytes)
                .saturating_add(crate::engine::encoder::variable_bytes(
                    &row.data_point().value,
                ));
        if bytes > MAX_WRITE_BYTES {
            return Err(TsinkError::BatchTooLarge {
                unit: "bytes of keys and variable data",
                actual: bytes,
                limit: MAX_WRITE_BYTES,
            });
        }
    }
    Ok(())
}

fn validate_row(row: &crate::Row) -> Result<()> {
    validate_metric(row.metric())?;
    validate_labels(row.labels())?;
    let timestamp = row.data_point().timestamp;
    if matches!(timestamp, i64::MIN | i64::MAX) {
        return Err(TsinkError::InvalidTimestamp(timestamp));
    }
    Ok(())
}

pub(crate) fn canonicalize_labels(labels: &[Label]) -> Result<Vec<Label>> {
    validate_labels(labels)?;

    let mut normalized = labels.to_vec();
    normalized.sort();
    Ok(normalized)
}
