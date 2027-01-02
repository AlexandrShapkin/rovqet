//! Isolated M0.1e storage/dedup spike binary.
//!
//! This is a testkit-only experiment driver for the existing WAL-derived state and
//! a testkit-only redb candidate. It never opens broker storage or listeners.
#![forbid(unsafe_code)]

use rovqet_testkit::m0e::{
    M0eConfig, ProcIo, Storage, directory_stats, open_ack_journal, proc_io, proc_stats,
    write_ack_batch_line,
};
use serde::Serialize;
use serde_json::json;
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

fn usage() -> String {
    "usage: m0e-storage <workload|recover|crash-child> --config <path> --data-dir <dir> [--out-dir <dir> | --ack-journal <path>]".into()
}

fn parse_flags(args: &[String]) -> Result<HashMap<String, String>, String> {
    let mut map = HashMap::new();
    let mut i = 0;
    while i < args.len() {
        let key = &args[i];
        if !key.starts_with("--") || i + 1 >= args.len() {
            return Err(format!("invalid flag near {key}"));
        }
        map.insert(key.clone(), args[i + 1].clone());
        i += 2;
    }
    Ok(map)
}

fn required<'a>(flags: &'a HashMap<String, String>, key: &str) -> Result<&'a str, String> {
    flags
        .get(key)
        .map(|v| v.as_str())
        .ok_or_else(|| format!("missing {key}"))
}

fn load_config(path: &str) -> Result<M0eConfig, String> {
    let data = fs::read_to_string(path).map_err(|e| format!("config read: {e}"))?;
    let config: M0eConfig =
        serde_json::from_str(&data).map_err(|e| format!("config parse: {e}"))?;
    config.validate()?;
    Ok(config)
}

fn now_ns(origin: Instant) -> u64 {
    origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

struct JsonlOut {
    writer: BufWriter<File>,
}

impl JsonlOut {
    fn create(path: &Path) -> Result<Self, String> {
        let file = File::create(path).map_err(|e| format!("create {}: {e}", path.display()))?;
        Ok(Self {
            writer: BufWriter::new(file),
        })
    }

    fn record<T: Serialize>(&mut self, value: &T) -> Result<(), String> {
        serde_json::to_writer(&mut self.writer, value).map_err(|e| format!("json: {e}"))?;
        self.writer
            .write_all(b"\n")
            .map_err(|e| format!("write: {e}"))
    }

    fn finish(mut self) -> Result<(), String> {
        self.writer.flush().map_err(|e| format!("flush: {e}"))?;
        self.writer
            .get_ref()
            .sync_data()
            .map_err(|e| format!("sync: {e}"))
    }
}

fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<(), String> {
    let data = serde_json::to_vec_pretty(value).map_err(|e| format!("json: {e}"))?;
    fs::write(path, data).map_err(|e| format!("write {}: {e}", path.display()))
}

#[derive(Serialize)]
struct ProcSnapshot {
    io: Option<ProcIo>,
    stats: rovqet_testkit::m0e::ProcStats,
}

fn snapshot_proc() -> ProcSnapshot {
    ProcSnapshot {
        io: proc_io(),
        stats: proc_stats(),
    }
}

fn io_delta(before: Option<&ProcIo>, after: Option<&ProcIo>) -> serde_json::Value {
    match (before, after) {
        (Some(before), Some(after)) => json!({
            "rchar": after.rchar.saturating_sub(before.rchar),
            "wchar": after.wchar.saturating_sub(before.wchar),
            "syscr": after.syscr.saturating_sub(before.syscr),
            "syscw": after.syscw.saturating_sub(before.syscw),
            "read_bytes": after.read_bytes.saturating_sub(before.read_bytes),
            "write_bytes": after.write_bytes.saturating_sub(before.write_bytes),
        }),
        _ => json!({
            "rchar": null,
            "wchar": null,
            "syscr": null,
            "syscw": null,
            "read_bytes": null,
            "write_bytes": null,
        }),
    }
}

fn log_lookup(
    lookups: &mut JsonlOut,
    phase: &str,
    probe_index: usize,
    index: usize,
    probe_kind: Option<&str>,
    source_index: Option<usize>,
    ns: u64,
    observed: &str,
    offset: Option<u64>,
    expected: &str,
    expected_offset: Option<u64>,
    ok: bool,
) -> Result<(), String> {
    let mut value = json!({
        "schema": 1,
        "phase": phase,
        "probe": if phase == "ingest" { serde_json::Value::Null } else { json!(probe_index) },
        "index": index,
        "probe_kind": probe_kind,
        "source_index": source_index,
        "ns": ns,
        "observed": observed,
        "offset": offset,
        "expected": expected,
        "expected_offset": expected_offset,
        "ok": ok,
    });
    if phase == "ingest" {
        value["probe"] = serde_json::Value::Null;
    }
    lookups.record(&value)
}

fn run_workload(config: &M0eConfig, data_dir: &Path, out_dir: &Path) -> Result<(), String> {
    fs::create_dir_all(out_dir).map_err(|e| format!("create out dir: {e}"))?;
    let origin = Instant::now();
    let proc_before = snapshot_proc();
    let wall_started = Instant::now();
    let (mut storage, open_ns, start_stats) = Storage::open_fresh(data_dir, config)?;
    let mut events = JsonlOut::create(&out_dir.join("events.jsonl"))?;
    let mut lookups = JsonlOut::create(&out_dir.join("lookups.jsonl"))?;
    events.record(&json!({
        "schema": 1,
        "event": "run_start",
        "at_local_ns": now_ns(origin),
        "run": config.run,
        "profile": config.profile,
        "candidate": config.candidate,
        "mode": config.mode,
        "seed": config.seed,
        "config": config,
        "open_ns": open_ns,
        "start_storage": start_stats,
    }))?;
    let mut total_batch_prepare_ns = 0u64;
    let mut total_batch_durable_ns = 0u64;
    let mut total_batch_total_ns = 0u64;
    for batch in 0..config.batch_count() {
        let range = config.batch_range(batch);
        let messages: Vec<_> = range.clone().map(|i| config.message(i)).collect();
        let result = storage.commit_batch(&messages)?;
        if result.lookup_ns.len() != messages.len()
            || result.lookup_kinds.len() != messages.len()
            || result.offsets.len() != messages.len()
        {
            return Err("commit result length mismatch".into());
        }
        for (position, index) in range.clone().enumerate() {
            let observed = result.lookup_kinds[position].as_str();
            let ok = result.lookup_kinds[position] == rovqet_testkit::m0e::LookupKind::NewExpected;
            log_lookup(
                &mut lookups,
                "ingest",
                0,
                index,
                None,
                None,
                result.lookup_ns[position],
                observed,
                None,
                "new_expected",
                None,
                ok,
            )?;
            if !ok {
                return Err(format!("ingest lookup index {index} was not new_expected"));
            }
        }
        total_batch_prepare_ns = total_batch_prepare_ns.saturating_add(result.prepare_ns);
        total_batch_durable_ns = total_batch_durable_ns.saturating_add(result.durable_ns);
        total_batch_total_ns = total_batch_total_ns.saturating_add(result.total_ns);
        events.record(&json!({
            "schema": 1,
            "event": "batch_committed",
            "at_local_ns": now_ns(origin),
            "batch": batch,
            "first_index": range.start,
            "count": range.len(),
            "offset_start": result.offsets[0],
            "offset_end": *result.offsets.last().unwrap(),
            "prepare_ns": result.prepare_ns,
            "durable_ns": result.durable_ns,
            "total_ns": result.total_ns,
        }))?;
    }
    let mut probe_mismatches = 0usize;
    for probe_index in 0..config.lookup_probes {
        let probe = config.probe(probe_index, config.records)?;
        let started = Instant::now();
        let got = storage.lookup_probe(&probe)?;
        let ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let ok = got.kind == probe.expected && got.offset == probe.expected_offset;
        if !ok {
            probe_mismatches += 1;
        }
        log_lookup(
            &mut lookups,
            "probe",
            probe_index,
            probe.source_index,
            Some(probe.kind.as_str()),
            Some(probe.source_index),
            ns,
            got.kind.as_str(),
            got.offset,
            probe.expected.as_str(),
            probe.expected_offset,
            ok,
        )?;
    }
    let maintenance = if config.maintenance {
        Some(storage.maintenance()?)
    } else {
        None
    };
    drop(storage);
    let final_stats = directory_stats(data_dir)?;
    events.record(&json!({
        "schema": 1,
        "event": "run_end",
        "at_local_ns": now_ns(origin),
        "batches": config.batch_count(),
        "messages": config.records,
        "probes": config.lookup_probes,
        "probe_mismatches": probe_mismatches,
        "maintenance": maintenance,
        "storage": final_stats,
    }))?;
    events.finish()?;
    lookups.finish()?;
    let proc_after = snapshot_proc();
    let duration_ns = wall_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
    write_json(
        &out_dir.join("result.json"),
        &json!({
            "schema": 1,
            "run": config.run,
            "profile": config.profile,
            "candidate": config.candidate,
            "mode": config.mode,
            "seed": config.seed,
            "config": config,
            "open_ns": open_ns,
            "duration_ns": duration_ns,
            "batches": config.batch_count(),
            "messages": config.records,
            "payload_bytes": config.payload_bytes,
            "logical_message_bytes": (config.records as u64).saturating_mul(config.payload_bytes as u64),
            "lookup_probes": config.lookup_probes,
            "probe_mismatches": probe_mismatches,
            "maintenance": maintenance,
            "start_storage": start_stats,
            "storage": final_stats,
            "batch_prepare_ns_total": total_batch_prepare_ns,
            "batch_durable_ns_total": total_batch_durable_ns,
            "batch_total_ns_total": total_batch_total_ns,
            "proc_before": proc_before,
            "proc_after": proc_after,
            "io_delta": io_delta(proc_before.io.as_ref(), proc_after.io.as_ref()),
            "baseline_rss_kb": proc_before.stats.rss_kb,
            "peak_rss_kb": proc_after.stats.peak_rss_kb,
        }),
    )?;
    Ok(())
}

fn run_recover(config: &M0eConfig, data_dir: &Path, out_dir: &Path) -> Result<(), String> {
    fs::create_dir_all(out_dir).map_err(|e| format!("create out dir: {e}"))?;
    let proc_before = snapshot_proc();
    let wall_started = Instant::now();
    let (storage, recovery) = Storage::open_existing_and_recover(data_dir, config)?;
    let mut recovered_out = JsonlOut::create(&out_dir.join("recovered.jsonl"))?;
    for message in &recovery.recovered {
        recovered_out.record(message)?;
    }
    recovered_out.finish()?;
    let mut lookups = JsonlOut::create(&out_dir.join("recovery_lookups.jsonl"))?;
    let available = recovery.recovered.len();
    let mut probe_mismatches = 0usize;
    if available > 0 {
        for probe_index in 0..config.lookup_probes {
            let probe = config.probe(probe_index, available)?;
            let started = Instant::now();
            let got = storage.lookup_probe(&probe)?;
            let ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            let ok = got.kind == probe.expected && got.offset == probe.expected_offset;
            if !ok {
                probe_mismatches += 1;
            }
            log_lookup(
                &mut lookups,
                "recovery_probe",
                probe_index,
                probe.source_index,
                Some(probe.kind.as_str()),
                Some(probe.source_index),
                ns,
                got.kind.as_str(),
                got.offset,
                probe.expected.as_str(),
                probe.expected_offset,
                ok,
            )?;
        }
    }
    lookups.finish()?;
    let proc_after = snapshot_proc();
    let duration_ns = wall_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
    write_json(
        &out_dir.join("recovery.json"),
        &json!({
            "schema": 1,
            "run": config.run,
            "profile": config.profile,
            "candidate": config.candidate,
            "seed": config.seed,
            "config": config,
            "open_ns": recovery.open_ns,
            "integrity_ns": recovery.integrity_ns,
            "scan_ns": recovery.scan_ns,
            "duration_ns": duration_ns,
            "recovered_messages": recovery.recovered.len(),
            "recovered_records": recovery.records_verified,
            "ledger_checks": recovery.ledger_checks,
            "integrity_repaired": recovery.integrity_repaired,
            "lookup_probes": if available > 0 { config.lookup_probes } else { 0 },
            "probe_mismatches": probe_mismatches,
            "storage": recovery.storage,
            "proc_before": proc_before,
            "proc_after": proc_after,
            "io_delta": io_delta(proc_before.io.as_ref(), proc_after.io.as_ref()),
            "baseline_rss_kb": proc_before.stats.rss_kb,
            "peak_rss_kb": proc_after.stats.peak_rss_kb,
        }),
    )?;
    Ok(())
}

fn block_for_kill(event: serde_json::Value) -> Result<(), String> {
    let line = serde_json::to_vec(&event).map_err(|e| format!("barrier encode: {e}"))?;
    std::io::stdout()
        .write_all(&line)
        .and_then(|_| std::io::stdout().write_all(b"\n"))
        .and_then(|_| std::io::stdout().flush())
        .map_err(|e| format!("barrier write: {e}"))?;
    let mut release = String::new();
    let read = std::io::stdin()
        .read_line(&mut release)
        .map_err(|e| format!("barrier read: {e}"))?;
    Err(format!(
        "barrier released without SIGKILL (stdin read {read} bytes)"
    ))
}

fn print_progress(event: serde_json::Value) -> Result<(), String> {
    let line = serde_json::to_vec(&event).map_err(|e| format!("progress encode: {e}"))?;
    std::io::stdout()
        .write_all(&line)
        .and_then(|_| std::io::stdout().write_all(b"\n"))
        .and_then(|_| std::io::stdout().flush())
        .map_err(|e| format!("progress write: {e}"))
}

fn run_crash_child(config: &M0eConfig, data_dir: &Path, ack_journal: &Path) -> Result<(), String> {
    let window = config
        .crash_window
        .as_deref()
        .ok_or("missing crash window")?;
    let barrier = config
        .crash_barrier_batch
        .ok_or("missing crash barrier batch")?;
    let (mut storage, _, _) = Storage::open_fresh(data_dir, config)?;
    let mut ack = open_ack_journal(ack_journal)?;
    for batch in 0..config.batch_count() {
        if batch == barrier && window == "before_commit" {
            return block_for_kill(json!({
                "event": "barrier",
                "window": window,
                "batch": batch,
                "message_count": config.batch_range(batch).len(),
            }));
        }
        let range = config.batch_range(batch);
        let messages: Vec<_> = range.clone().map(|i| config.message(i)).collect();
        print_progress(json!({
            "event": "commit_start",
            "batch": batch,
            "first_index": range.start,
            "count": range.len(),
        }))?;
        let result = storage.commit_batch(&messages)?;
        print_progress(json!({
            "event": "committed",
            "batch": batch,
            "first_index": range.start,
            "count": range.len(),
            "offset_start": result.offsets[0],
            "offset_end": *result.offsets.last().unwrap(),
        }))?;
        if batch == barrier && window == "after_commit_before_ack" {
            return block_for_kill(json!({
                "event": "barrier",
                "window": window,
                "batch": batch,
                "message_count": range.len(),
            }));
        }
        write_ack_batch_line(&mut ack, config, batch, &result)?;
        print_progress(json!({
            "event": "acked",
            "batch": batch,
            "first_count": range.len(),
        }))?;
        if batch == barrier && window == "after_ack" {
            return block_for_kill(json!({
                "event": "barrier",
                "window": window,
                "batch": batch,
                "message_count": range.len(),
            }));
        }
    }
    Err("crash child completed without reaching barrier".into())
}

fn main() {
    if let Err(error) = run() {
        eprintln!("m0e-storage error: {error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        return Err(usage());
    }
    let command = args[0].as_str();
    let flags = parse_flags(&args[1..])?;
    let config_path = required(&flags, "--config")?;
    let data_dir = PathBuf::from(required(&flags, "--data-dir")?);
    let config = load_config(config_path)?;
    match command {
        "workload" => {
            let out_dir = PathBuf::from(required(&flags, "--out-dir")?);
            run_workload(&config, &data_dir, &out_dir)
        }
        "recover" => {
            let out_dir = PathBuf::from(required(&flags, "--out-dir")?);
            run_recover(&config, &data_dir, &out_dir)
        }
        "crash-child" => {
            let ack_journal = PathBuf::from(required(&flags, "--ack-journal")?);
            run_crash_child(&config, &data_dir, &ack_journal)
        }
        _ => Err(usage()),
    }
}
