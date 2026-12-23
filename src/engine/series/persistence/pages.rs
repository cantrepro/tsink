//! Small indexes use the original RIDX v3 frame. A v4 file contains
//! length-prefixed frames of complete records, with one set of dictionary
//! IDs across all frames. Each CRC covers the stream through that page.
use super::{REGISTRY_INDEX_MAGIC, REGISTRY_INDEX_VERSION};
use crate::engine::binio::{
    append_u16, append_u32, decode_metadata_frame, encode_optional_zstd_framed_file, read_u32_at,
    MAX_METADATA_FILE_BYTES,
};
use crate::engine::fs_utils::MetadataWriter;
use crate::{Result, TsinkError};
use crc32fast::Hasher;
use std::borrow::Cow;
use std::io::{self, Read};

pub(super) const PAGED_HEADER: &[u8; 8] = b"RIDX\x04\0\0\0";
// Leave room for any individual record, including all 65,535 label pairs.
const PAGE_BYTES: usize = 16 * 1024 * 1024;

pub(super) struct Writer<'a> {
    out: &'a mut MetadataWriter,
    bytes: Vec<u8>,
    checksum: Hasher,
    limit: usize,
    paged: bool,
}

impl<'a> Writer<'a> {
    pub(super) fn new(out: &'a mut MetadataWriter, size: usize, limit: usize) -> Result<Self> {
        let paged = size > limit;
        if paged {
            out.write(PAGED_HEADER)?;
        }
        let limit = if paged { limit.min(PAGE_BYTES) } else { limit };
        let mut writer = Self {
            out,
            bytes: Vec::with_capacity(size.min(limit)),
            checksum: Hasher::new(),
            limit,
            paged,
        };
        writer.start_page();
        Ok(writer)
    }

    fn start_page(&mut self) {
        self.bytes.clear();
        self.bytes.extend_from_slice(&REGISTRY_INDEX_MAGIC);
        append_u16(&mut self.bytes, REGISTRY_INDEX_VERSION);
        append_u16(&mut self.bytes, 0);
    }

    pub(super) fn fits(&self, length: usize) -> bool {
        self.bytes.len() + length + 4 <= self.limit
    }

    pub(super) fn record(&mut self, length: usize) -> Result<&mut Vec<u8>> {
        if !self.fits(length) {
            if !self.paged || 8 + length + 4 > self.limit {
                return Err(TsinkError::InvalidConfiguration(
                    "registry record exceeds page size".into(),
                ));
            }
            self.flush_page()?;
            self.start_page();
        }
        Ok(&mut self.bytes)
    }

    pub(super) fn flush_page(&mut self) -> Result<()> {
        self.checksum.update(&self.bytes);
        append_u32(&mut self.bytes, self.checksum.clone().finalize());
        let encoded = encode_optional_zstd_framed_file(&self.bytes)?;
        if self.paged {
            self.out.write(&(encoded.len() as u32).to_le_bytes())?;
        }
        self.out.write(&encoded)
    }
}

pub(super) struct Reader<'a> {
    input: Option<&'a mut dyn Read>,
    bytes: Cow<'a, [u8]>,
    pos: usize,
    checksum: Hasher,
}

fn corrupt() -> TsinkError {
    TsinkError::DataCorruption("invalid series index page".into())
}

fn checked_frame<'a>(raw: &'a [u8], checksum: &mut Hasher, limit: usize) -> Result<Cow<'a, [u8]>> {
    let decoded = decode_metadata_frame(
        raw,
        REGISTRY_INDEX_MAGIC,
        REGISTRY_INDEX_VERSION,
        "series index",
        limit,
    )?;
    if decoded.len() <= 8 + 4 {
        return Err(corrupt());
    }
    let end = decoded.len() - 4;
    checksum.update(&decoded[..end]);
    if checksum.clone().finalize() != read_u32_at(&decoded, end)? {
        return Err(TsinkError::DataCorruption(
            "series index checksum mismatch".into(),
        ));
    }
    if decoded[6..8] != [0, 0] {
        return Err(TsinkError::UnsupportedFormat(
            "unknown registry flags".into(),
        ));
    }
    Ok(decoded)
}

impl<'a> Reader<'a> {
    pub(super) fn single(raw: &'a [u8]) -> Result<Self> {
        let mut checksum = Hasher::new();
        let bytes = checked_frame(raw, &mut checksum, MAX_METADATA_FILE_BYTES)?;
        Ok(Self {
            input: None,
            bytes,
            pos: 8,
            checksum,
        })
    }

    pub(super) fn paged(input: &'a mut dyn Read) -> Self {
        Self {
            input: Some(input),
            bytes: Cow::Borrowed(&[]),
            pos: 0,
            checksum: Hasher::new(),
        }
    }

    // Only advance between complete dictionary entries or series definitions.
    pub(super) fn record(&mut self) -> Result<(&[u8], &mut usize)> {
        if self.bytes.is_empty() || self.pos == self.bytes.len() - 4 {
            let input = self.input.as_mut().ok_or_else(corrupt)?;
            let mut size = [0; 4];
            input.read_exact(&mut size).map_err(|err| {
                if err.kind() == io::ErrorKind::UnexpectedEof {
                    corrupt()
                } else {
                    err.into()
                }
            })?;
            let len = u32::from_le_bytes(size) as usize;
            if !(13..=PAGE_BYTES).contains(&len) {
                return Err(corrupt());
            }
            let mut raw = Vec::with_capacity(len);
            input.take(len as u64).read_to_end(&mut raw)?;
            if raw.len() != len {
                return Err(corrupt());
            }
            let decoded = checked_frame(&raw, &mut self.checksum, PAGE_BYTES)?;
            self.bytes = Cow::Owned(match decoded {
                Cow::Owned(bytes) => bytes,
                Cow::Borrowed(_) => raw,
            });
            self.pos = 8;
        }
        Ok((&self.bytes[..self.bytes.len() - 4], &mut self.pos))
    }

    pub(super) fn finish(self) -> Result<()> {
        let trailing = match self.input {
            Some(input) => input.read(&mut [0])? != 0,
            None => false,
        };
        if self.pos + 4 != self.bytes.len() || trailing {
            return Err(TsinkError::DataCorruption(
                "series index has trailing bytes".into(),
            ));
        }
        Ok(())
    }
}
