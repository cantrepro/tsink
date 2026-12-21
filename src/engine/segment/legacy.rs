//! Convert pre-0.10 segment metadata on a private staging copy. Version 1
//! has the same record layout as uncompressed version 2. Both 0.8 and 0.9
//! indexed only label pairs. Rebuild those derived postings from the checked
//! series table instead of trusting either obsolete posting representation.

use super::format::{
    build_manifest_file, hash64, parse_manifest_version, parse_series_file, postings_for,
    segment_manifest_from_parsed, verify_file_manifest_entry, ParsedManifest, FORMAT_VERSION,
    MANIFEST_LEN,
};
use super::{segment_location, SegmentLayout};
use crate::engine::fs_utils::write_file_atomically_and_sync_parent;
use crate::{Result, TsinkError};
use std::{fs::File, io::Read, path::Path};
use xxhash_rust::xxh64::Xxh64;

fn manifest(layout: &SegmentLayout) -> Result<(u16, ParsedManifest)> {
    let mut bytes = Vec::new();
    File::open(&layout.manifest_path)?
        .take(MANIFEST_LEN as u64 + 1)
        .read_to_end(&mut bytes)?;
    let mut pos = 4;
    let version = crate::engine::binio::read_u16(&bytes, &mut pos)?;
    if version != 1 && version != FORMAT_VERSION {
        return Err(TsinkError::UnsupportedFormat(format!(
            "legacy segment version {version}"
        )));
    }
    let manifest = parse_manifest_version(&bytes, version)?;
    if segment_location(&layout.root)? != (manifest.level, manifest.segment_id) {
        return Err(TsinkError::DataCorruption(
            "legacy segment path disagrees with its manifest".into(),
        ));
    }
    Ok((version, manifest))
}

pub(in crate::engine) fn check(root: &Path) -> Result<()> {
    manifest(&SegmentLayout::from_root(root.to_owned())).map(|_| ())
}

pub(in crate::engine) fn upgrade(root: &Path) -> Result<()> {
    let layout = SegmentLayout::from_root(root.to_owned());
    let (version, mut manifest) = manifest(&layout)?;
    let mut header = [0; 8];
    File::open(&layout.series_path)?.read_exact(&mut header)?;
    if version == FORMAT_VERSION && header[6..] != [0; 2] {
        // Later v2 segments already include value families and full postings.
        // Normal recovery validates these files.
        return Ok(());
    }

    let descriptor = segment_manifest_from_parsed(&manifest);
    let mut replacement = None;
    let files = [
        (&layout.chunks_path, b"CHK2"),
        (&layout.chunk_index_path, b"CID2"),
        (&layout.series_path, b"SRS2"),
        (&layout.postings_path, b"PST2"),
    ];
    for (slot, (file, magic)) in files.into_iter().enumerate() {
        let entry = &mut manifest.files[slot];
        let invalid =
            || TsinkError::DataCorruption(format!("invalid legacy file {}", file.display()));
        let mut input = File::open(file)?;
        if input.metadata()?.len() != entry.file_len {
            return Err(invalid());
        }
        input.read_exact(&mut header)?;
        if &header[..4] != magic || header[4..6] != version.to_le_bytes() || header[6..] != [0; 2] {
            return Err(invalid());
        }
        let mut current = header;
        current[4..6].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        if slot == 2 {
            let mut data = header.to_vec();
            input
                .by_ref()
                .take(crate::engine::binio::MAX_METADATA_FILE_BYTES as u64 + 1)
                .read_to_end(&mut data)?;
            verify_file_manifest_entry(entry, 3, &data)?;
            data[..8].copy_from_slice(&current);
            let parsed = parse_series_file(&data)?;
            replacement =
                Some(postings_for(parsed.entries.iter().map(|s| {
                    (s.series_id, s.metric_id, s.label_pairs.as_slice())
                }))?);
            entry.hash64 = hash64(&data);
        } else {
            // Hash large chunk files in bounded memory. Only the version
            // field changes, so the old and new body bytes are identical.
            let mut original = Xxh64::new(0);
            let mut converted = Xxh64::new(0);
            original.update(&header);
            converted.update(&current);
            let mut buf = [0; 64 * 1024];
            loop {
                let n = input.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                original.update(&buf[..n]);
                converted.update(&buf[..n]);
            }
            if entry.hash64 != original.digest() {
                return Err(invalid());
            }
            entry.hash64 = converted.digest();
        }
        drop(input);
        if slot == 3 {
            let postings = replacement.take().ok_or_else(invalid)?;
            entry.file_len = postings.len() as u64;
            entry.hash64 = hash64(&postings);
            write_file_atomically_and_sync_parent(file, &postings)?;
        } else if version == 1 {
            use std::io::Write;
            let mut output = File::options().write(true).open(file)?;
            output.write_all(&current)?;
            output.sync_all()?;
        }
    }
    let output = build_manifest_file(&descriptor, manifest.files)?;
    write_file_atomically_and_sync_parent(&layout.manifest_path, &output)
}
