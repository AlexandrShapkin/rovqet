//! Controlled Q1 WAL segment-count profile.
//!
//! This exercises the exact `Wal::sync` path: flush, sync every listed segment,
//! rewrite/sync/rename the manifest, then sync the directory. It intentionally varies
//! only the already-populated history (and therefore the listed segment count) before
//! running the same measured append+sync loop.
//!
//! Usage:
//!   segment_profile <directory> <preload_count> <measured_count> <payload_bytes> \
//!                   <max_segment_bytes> <seed>
//!
//! The directory must be disposable and already created. This is a development-only
//! storage diagnostic; it makes no broker or production claim.
use rovqet_core::PartitionRef;
use rovqet_wal::{Config, Record, RecordKind, Wal};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

fn percentiles(samples: &mut [u128]) -> String {
    samples.sort_unstable();
    let pick = |q: f64| -> u128 {
        if samples.is_empty() {
            return 0;
        }
        let index = ((samples.len() as f64 - 1.0) * q).round() as usize;
        samples[index]
    };
    format!(
        "{{\"count\":{},\"p50_ns\":{},\"p95_ns\":{},\"p99_ns\":{},\"p999_ns\":{},\"min_ns\":{},\"max_ns\":{}}}",
        samples.len(),
        pick(0.50),
        pick(0.95),
        pick(0.99),
        pick(0.999),
        samples.first().copied().unwrap_or(0),
        samples.last().copied().unwrap_or(0),
    )
}

fn segment_count(directory: &Path) -> u64 {
    fs::read_dir(directory)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter(|entry| {
                    entry.file_name().to_string_lossy().starts_with("segment-")
                        && entry.file_name().to_string_lossy().ends_with(".wal")
                })
                .count() as u64
        })
        .unwrap_or(0)
}

fn proc_io() -> [u64; 6] {
    let text = fs::read_to_string("/proc/self/io").unwrap_or_default();
    let mut values = [0u64; 6];
    for line in text.lines() {
        if let Some((key, value)) = line.split_once(':') {
            if let Ok(number) = value.trim().parse::<u64>() {
                match key.trim() {
                    "rchar" => values[0] = number,
                    "wchar" => values[1] = number,
                    "syscr" => values[2] = number,
                    "syscw" => values[3] = number,
                    "read_bytes" => values[4] = number,
                    "write_bytes" => values[5] = number,
                    _ => {}
                }
            }
        }
    }
    values
}

fn pair(
    wal: &mut Wal,
    producer_id: u128,
    sequence: u64,
    message_id: u128,
    payload: Vec<u8>,
) -> Result<(), Box<dyn std::error::Error>> {
    let offset = sequence * 2;
    let message = Record {
        kind: RecordKind::Message,
        logical_offset: offset,
        owner_epoch: 7,
        producer_id,
        producer_epoch: 0,
        sequence,
        message_id,
        server_timestamp: 1,
        payload,
    };
    let mut outcome_payload = Vec::with_capacity(30);
    outcome_payload.extend_from_slice(b"RQPO\0\x01");
    outcome_payload.extend_from_slice(&10u128.to_be_bytes());
    outcome_payload.extend_from_slice(&offset.to_be_bytes());
    let outcome = Record {
        kind: RecordKind::ProducerOutcome,
        logical_offset: offset + 1,
        owner_epoch: 7,
        producer_id,
        producer_epoch: 0,
        sequence,
        message_id,
        server_timestamp: 1,
        payload: outcome_payload,
    };
    wal.append(message)?;
    wal.append(outcome)?;
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() != 6 {
        return Err("usage: segment_profile directory preload_count measured_count payload_bytes max_segment_bytes seed".into());
    }
    let directory = PathBuf::from(&args[0]);
    let preload_count: u64 = args[1].parse()?;
    let measured_count: u64 = args[2].parse()?;
    let payload_bytes: usize = args[3].parse()?;
    let max_segment_bytes: u64 = args[4].parse()?;
    let seed: u64 = args[5].parse()?;
    if payload_bytes == 0 || max_segment_bytes < 1024 || measured_count == 0 {
        return Err("payload_bytes, measured_count and max_segment_bytes are out of bounds".into());
    }
    let config = Config {
        partition: PartitionRef {
            tenant_id: 1,
            topic_id: 3,
            partition_id: 0,
        },
        incarnation: 42,
        max_segment_bytes,
        max_record_bytes: (payload_bytes + 512).max(1024),
        ..Config::default()
    };
    let mut wal = Wal::open(&directory, config)?;
    // Populate history first. One final barrier publishes the listed segments; the
    // preload cost is deliberately not part of the measured loop.
    for index in 0..preload_count {
        let payload = vec![(seed as u8).wrapping_add(index as u8); payload_bytes];
        pair(
            &mut wal,
            900_000,
            index,
            900_000_000 + index as u128,
            payload,
        )?;
    }
    if preload_count > 0 {
        wal.sync()?;
    }
    let segments_before = segment_count(&directory);
    // Five unmeasured warm-up append/sync cycles; each measured cycle is the same
    // append-message + append-outcome + sync path used by Q1.
    for index in 0..5u64 {
        let payload = vec![seed as u8; payload_bytes];
        let sequence = preload_count + index;
        pair(
            &mut wal,
            100_000,
            sequence,
            1_000_000 + sequence as u128,
            payload,
        )?;
        wal.sync()?;
    }
    let io_before = proc_io();
    let mut append_ns = Vec::with_capacity(measured_count as usize);
    let mut sync_ns = Vec::with_capacity(measured_count as usize);
    let mut total_ns = Vec::with_capacity(measured_count as usize);
    let started = Instant::now();
    for index in 0..measured_count {
        let payload = vec![seed as u8; payload_bytes];
        let sequence = preload_count + 5 + index;
        let one = Instant::now();
        pair(
            &mut wal,
            100_000,
            sequence,
            1_000_000 + sequence as u128,
            payload,
        )?;
        let after_append = Instant::now();
        wal.sync()?;
        let after_sync = Instant::now();
        append_ns.push((after_append - one).as_nanos());
        sync_ns.push((after_sync - after_append).as_nanos());
        total_ns.push((after_sync - one).as_nanos());
    }
    let elapsed = started.elapsed().as_nanos();
    let io_after = proc_io();
    let segments_after = segment_count(&directory);
    println!(
        "{{\"schema\":\"rovqet-wal-segment-profile-v1\",\"directory\":\"{}\",\"seed\":{},\"preload_count\":{},\"measured_count\":{},\"payload_bytes\":{},\"max_segment_bytes\":{},\"segments_before\":{},\"segments_after\":{},\"sync_calls\":{},\"append\":{},\"sync\":{},\"append_plus_sync\":{},\"wall_ns\":{},\"io_before\":{{\"rchar\":{},\"wchar\":{},\"syscr\":{},\"syscw\":{},\"read_bytes\":{},\"write_bytes\":{}}},\"io_after\":{{\"rchar\":{},\"wchar\":{},\"syscr\":{},\"syscw\":{},\"read_bytes\":{},\"write_bytes\":{}}},\"io_delta\":{{\"rchar\":{},\"wchar\":{},\"syscr\":{},\"syscw\":{},\"read_bytes\":{},\"write_bytes\":{}}},\"committed_position\":{}}}",
        args[0],
        seed,
        preload_count,
        measured_count,
        payload_bytes,
        max_segment_bytes,
        segments_before,
        segments_after,
        measured_count,
        percentiles(&mut append_ns),
        percentiles(&mut sync_ns),
        percentiles(&mut total_ns),
        elapsed,
        io_before[0],
        io_before[1],
        io_before[2],
        io_before[3],
        io_before[4],
        io_before[5],
        io_after[0],
        io_after[1],
        io_after[2],
        io_after[3],
        io_after[4],
        io_after[5],
        io_after[0].saturating_sub(io_before[0]),
        io_after[1].saturating_sub(io_before[1]),
        io_after[2].saturating_sub(io_before[2]),
        io_after[3].saturating_sub(io_before[3]),
        io_after[4].saturating_sub(io_before[4]),
        io_after[5].saturating_sub(io_before[5]),
        wal.committed_position()
            .map_or("null".to_string(), |p| p.sequence.to_string()),
    );
    Ok(())
}
