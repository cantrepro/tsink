use std::collections::HashSet;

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

pub(crate) fn validate_labels(labels: &[Label]) -> Result<()> {
    if labels.len() > u16::MAX as usize {
        return Err(TsinkError::InvalidLabel(
            "too many labels (max 65535)".into(),
        ));
    }
    let mut seen_names = (labels.len() > 8).then(|| HashSet::with_capacity(labels.len()));
    for (index, label) in labels.iter().enumerate() {
        if label.name.is_empty() {
            return Err(TsinkError::InvalidLabel(
                "label name must be non-empty".to_string(),
            ));
        }
        if label.name.len() > crate::label::MAX_LABEL_NAME_LEN
            || label.value.len() > crate::label::MAX_LABEL_VALUE_LEN
        {
            return Err(TsinkError::InvalidLabel(format!(
                "label name/value must be within limits (name <= {}, value <= {})",
                crate::label::MAX_LABEL_NAME_LEN,
                crate::label::MAX_LABEL_VALUE_LEN
            )));
        }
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

pub(crate) fn validate_row(row: &crate::Row) -> Result<()> {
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
