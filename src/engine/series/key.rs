//! Shared, length-delimited series identities in WAL and deletion records.
use super::SeriesKey;
use crate::engine::binio::{append_u16, read_bytes, read_u16};
use crate::{Label, Result, TsinkError};

pub(in crate::engine) fn write_key(
    out: &mut Vec<u8>,
    metric: &str,
    labels: &[Label],
) -> Result<()> {
    write_string_u16(out, metric)?;
    let len = u16::try_from(labels.len()).map_err(|_| {
        TsinkError::InvalidConfiguration("too many labels in series definition".into())
    })?;
    append_u16(out, len);
    for label in labels {
        write_string_u16(out, &label.name)?;
        write_string_u16(out, &label.value)?;
    }
    Ok(())
}

pub(in crate::engine) fn read_key(payload: &[u8], pos: &mut usize) -> Result<SeriesKey> {
    let metric = read_string_u16(payload, pos)?;
    let n = read_u16(payload, pos)? as usize;
    if n > (payload.len() - *pos) / 4 {
        return Err(TsinkError::DataCorruption(
            "impossible label count in series definition".into(),
        ));
    }
    let mut labels = Vec::with_capacity(n);
    for _ in 0..n {
        let name = read_string_u16(payload, pos)?;
        let value = read_string_u16(payload, pos)?;
        labels.push(Label::new(name, value));
    }
    Ok(SeriesKey { metric, labels })
}

fn write_string_u16(out: &mut Vec<u8>, text: &str) -> Result<()> {
    let bytes = text.as_bytes();
    let len = u16::try_from(bytes.len()).map_err(|_| {
        TsinkError::InvalidConfiguration("string too long for u16 encoding".to_string())
    })?;
    append_u16(out, len);
    out.extend_from_slice(bytes);
    Ok(())
}

fn read_string_u16(payload: &[u8], pos: &mut usize) -> Result<String> {
    let len = read_u16(payload, pos)? as usize;
    let bytes = read_bytes(payload, pos, len)?;
    Ok(String::from_utf8(bytes.to_vec())?)
}
