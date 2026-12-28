//! Release-only measurements for operations without public benchmark hooks.
//! Run one test thread so the measurements do not compete with each other.
use super::*;
use crate::{Database, Result};
use std::hint::black_box;
use std::time::Instant;

// The Linux scheduler reports CPU time on this thread, excluding waits.
// Keep the throughput tests usable on hosts without procfs.
fn thread_cpu_ns() -> Option<u64> {
    std::fs::read_to_string("/proc/thread-self/schedstat")
        .ok()?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

fn peak_rss_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let peak = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))?;
    peak.split_whitespace().next()?.parse().ok()
}

fn time_codec<T>(
    repeats: usize,
    mut run: impl FnMut() -> Result<T>,
) -> Result<(Duration, Option<u64>)> {
    let cpu = thread_cpu_ns();
    let start = Instant::now();
    for _ in 0..repeats {
        black_box(run()?);
    }
    let wall = start.elapsed();
    Ok((
        wall,
        cpu.and_then(|start| thread_cpu_ns()?.checked_sub(start)),
    ))
}

#[test]
#[ignore = "codec throughput and payload size"]
fn measure_codecs() -> Result<()> {
    const N: i64 = 2048;
    const REPEATS: usize = 512;
    for kind in ["gauge", "entropy", "counter", "ticks", "boolean"] {
        let mut bits = 0x82a2_b175_229d_6a5b_u64;
        let mut points = Vec::new();
        for i in 0..N {
            bits ^= bits << 13;
            bits ^= bits >> 7;
            bits ^= bits << 17;
            let point = match kind {
                "gauge" => DataPoint::new(i, 50.0 + 45.0 * (i as f64 / 30.0).sin()),
                "entropy" => DataPoint::new(i, f64::from_bits(bits)),
                "counter" => DataPoint::new(i, i as u64 * 17),
                "ticks" => DataPoint::new(i * 1_000 + (bits % 10) as i64, 50_000 + i % 31),
                _ => DataPoint::new(i, i % 17 == 0),
            };
            points.push(point);
        }
        let chunk = Encoder::encode(&points)?;
        let decoded = Encoder::decode(&chunk)?;
        assert_eq!(decoded.len(), points.len());
        for (original, copy) in points.iter().zip(decoded) {
            assert_eq!(original.timestamp, copy.timestamp);
            assert!(original.value.storage_cmp(&copy.value).is_eq());
        }
        let (encode, encode_cpu) = time_codec(REPEATS, || Encoder::encode(black_box(&points)))?;
        let (decode, decode_cpu) = time_codec(REPEATS, || Encoder::decode(black_box(&chunk)))?;
        let rate = |d: Duration| N as f64 * REPEATS as f64 / d.as_secs_f64() / 1e6;
        eprintln!(
            "{kind} {:?}/{:?} bytes_per_point={:.3} encode_Mpts_s={:.2} decode_Mpts_s={:.2} encode_cpu_ns={encode_cpu:?} decode_cpu_ns={decode_cpu:?}",
            chunk.ts_codec,
            chunk.value_codec,
            chunk.payload.len() as f64 / N as f64,
            rate(encode),
            rate(decode)
        );
    }
    Ok(())
}

fn measure_segment_payload(entropy: bool) -> Result<()> {
    use crate::engine::segment::{
        decompress_chunk_payload_zstd, encode_chunk_payload_for_storage, CHUNK_FLAG_PAYLOAD_ZSTD,
    };
    const REPEATS: usize = 128;
    let mut input = vec![0_u8; crate::engine::encoder::ROLL_VARIABLE_BYTES];
    let mut bits = 0x82a2_b175_229d_6a5b_u64;
    for block in input.as_chunks_mut::<4096>().0 {
        for word in block.as_chunks_mut::<8>().0 {
            bits ^= bits << 13;
            bits ^= bits >> 7;
            bits ^= bits << 17;
            word.copy_from_slice(&bits.to_le_bytes());
        }
        if !entropy {
            block[2048..].fill(0);
        }
    }
    let peak_before = peak_rss_kib();
    let (flags, stored) = encode_chunk_payload_for_storage(&input)?;
    let peak_growth = peak_before.and_then(|before| peak_rss_kib()?.checked_sub(before));
    if entropy {
        assert_eq!(flags, 0);
        assert_eq!(stored.as_ptr(), input.as_ptr());
        assert_eq!(&*stored, input);
    } else {
        assert_eq!(flags, CHUNK_FLAG_PAYLOAD_ZSTD);
        assert_eq!(decompress_chunk_payload_zstd(&stored)?, input);
    }
    let rate = |wall: Duration| (input.len() * REPEATS) as f64 / 1048576.0 / wall.as_secs_f64();
    let (encode, cpu) = time_codec(REPEATS, || {
        encode_chunk_payload_for_storage(black_box(&input))
    })?;
    eprintln!(
        "entropy={entropy} input={} stored={} first_encode_peak_growth_KiB={peak_growth:?} encode_MiB_s={:.2} encode_cpu_ns={cpu:?}",
        input.len(), stored.len(), rate(encode)
    );
    if flags != 0 {
        let (decode, cpu) = time_codec(REPEATS, || {
            decompress_chunk_payload_zstd(black_box(&stored))
        })?;
        eprintln!("decode_MiB_s={:.2} decode_cpu_ns={cpu:?}", rate(decode));
    }
    Ok(())
}

// Run each case in a separate process for independent peak RSS measurements.
#[test]
#[ignore = "segment compression and decompression"]
fn measure_zstd_padded() -> Result<()> {
    measure_segment_payload(false)
}

#[test]
#[ignore = "incompressible segment payload"]
fn measure_zstd_entropy() -> Result<()> {
    measure_segment_payload(true)
}

#[test]
#[ignore = "WAL recovery, compaction and retention timing"]
fn measure_maintenance() -> Result<()> {
    const BATCH: i64 = 8192;
    const END: i64 = 16 * BATCH;
    let root = TempDir::new()?;
    let open = |now| {
        let config = builder_at_time(now)
            .with_data_path(root.path())
            .with_timestamp_precision(TimestampPrecision::Seconds)
            .with_partition_duration(Duration::from_secs(END as u64))
            .with_retention(Duration::from_secs(END as u64));
        super::super::bootstrap::open(config, false)
    };
    let batch = |i: i64| {
        (i * BATCH..(i + 1) * BATCH)
            .map(|t| Row::new("ticks", DataPoint::new(t, t)))
            .collect::<Vec<_>>()
    };
    let engine = open(END)?;
    for i in 0..16 {
        engine.insert_rows(&batch(i))?;
    }
    let bytes = engine.stats().wal_bytes;
    assert!(bytes > 0);
    engine.stop_workers_and_release()?;
    drop(engine);
    let start = Instant::now();
    let engine = open(END)?;
    let replay = start.elapsed();
    let db = Database::from_storage(engine.clone());
    let verify = |db: &Database, from| -> Result<()> {
        let mut points = db.query("ticks").iter()?;
        for t in from..END {
            assert_eq!(points.next().transpose()?, Some(DataPoint::new(t, t)));
        }
        assert!(points.next().is_none());
        Ok(())
    };
    verify(&db, 0)?;
    db.flush()?;
    // Deliberate retries force overlap. Rewriting must collapse exact copies.
    for i in 0..4 {
        db.insert_batch(&batch(i))?;
        db.flush()?;
    }
    let start = Instant::now();
    engine.compact_until_settled()?;
    engine.sync_persisted_segments_from_disk_if_dirty()?;
    let compact = start.elapsed();
    assert!(db.stats().compactions > 0);
    verify(&db, 0)?;
    engine.set_current_time_override(END + END / 2);
    let start = Instant::now();
    engine.sweep_expired_persisted_segments()?;
    let retention = start.elapsed();
    verify(&db, END / 2)?;
    db.close()?;
    // Disable filtering on reopen to verify the sweep physically rewrote the data.
    let reopened = crate::Config::new()
        .with_timestamp_precision(TimestampPrecision::Seconds)
        .open(root.path())?;
    assert_eq!(reopened.stats().retention_cutoff, None);
    verify(&reopened, END / 2)?;
    eprintln!("points={END} wal_bytes={bytes} replay={replay:?} compact={compact:?} retention={retention:?}");
    reopened.close()
}

#[path = "performance/churn.rs"]
mod churn;
