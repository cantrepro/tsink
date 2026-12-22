//! Shared, length-delimited series identities in WAL and deletion records.
use super::SeriesKey;
use crate::engine::binio::read_exact;
use crate::{Label, Result, TsinkError};
use std::io::{Read, Write};

pub(in crate::engine) fn write_key(
    out: &mut impl Write,
    metric: &str,
    labels: &[Label],
) -> Result<()> {
    write_string_u16(out, metric)?;
    let len = u16::try_from(labels.len()).map_err(|_| {
        TsinkError::InvalidConfiguration("too many labels in series definition".into())
    })?;
    out.write_all(&len.to_le_bytes())?;
    for label in labels {
        write_string_u16(out, &label.name)?;
        write_string_u16(out, &label.value)?;
    }
    Ok(())
}

pub(in crate::engine) fn read_key(input: &mut impl Read, available: u64) -> Result<SeriesKey> {
    // The write budget includes the eight-byte ID preceding the key. A
    // deletion shard can hold many keys, each with its own independent bound.
    let mut input = input.take(available.min(crate::validation::MAX_WRITE_BYTES as u64 - 8));
    let metric = read_string_u16(&mut input)?;
    let n = read_len(&mut input)?;
    if n as u64 > input.limit() / 4 {
        return Err(TsinkError::DataCorruption(
            "impossible label count in series definition".into(),
        ));
    }
    let mut labels = Vec::with_capacity(n);
    for _ in 0..n {
        let name = read_string_u16(&mut input)?;
        let value = read_string_u16(&mut input)?;
        labels.push(Label::new(name, value));
    }
    Ok(SeriesKey { metric, labels })
}

fn write_string_u16(out: &mut impl Write, text: &str) -> Result<()> {
    let bytes = text.as_bytes();
    let len = u16::try_from(bytes.len()).map_err(|_| {
        TsinkError::InvalidConfiguration("string too long for u16 encoding".to_string())
    })?;
    out.write_all(&len.to_le_bytes())?;
    out.write_all(bytes)?;
    Ok(())
}

fn read_len(input: &mut impl Read) -> Result<usize> {
    let mut bytes = [0; 2];
    read_exact(input, &mut bytes)?;
    Ok(u16::from_le_bytes(bytes) as usize)
}

fn read_string_u16(input: &mut impl Read) -> Result<String> {
    let mut bytes = vec![0; read_len(input)?];
    read_exact(input, &mut bytes)?;
    Ok(String::from_utf8(bytes)?)
}
