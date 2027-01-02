//! Isolated M0.1f M0-C placement, grouping and scheduler trials.
//!
//! Testkit-only exploratory harness. It does not open broker listeners or change
//! production storage/scheduler/placement behavior. Raw events are independently
//! reconciled by `benchmarks/m0f_oracle.py` from frozen profiles.
#![forbid(unsafe_code)]

pub mod grouping;
pub mod placement;
pub mod scheduler;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

pub const CAMPAIGN: &str = "m0.1f-m0c";
pub const SCHEMA_VERSION: u64 = 1;
pub const MAX_PAYLOAD_BYTES: usize = 64 * 1024;
pub const SERVICE_SPIN_ITERS_DEFAULT: u64 = 12_000;

#[derive(Debug, Deserialize)]
pub struct TrialConfig {
    pub campaign: String,
    pub profile: String,
    pub experiment: String,
    pub candidate: String,
    pub seed: u64,
    pub block: u32,
    pub settings: serde_json::Value,
}

impl TrialConfig {
    pub fn load(path: &Path) -> Result<Self, String> {
        let data = std::fs::read_to_string(path).map_err(|e| format!("config read: {e}"))?;
        let config: Self = serde_json::from_str(&data).map_err(|e| format!("config parse: {e}"))?;
        if config.campaign != CAMPAIGN {
            return Err(format!("unexpected campaign {}", config.campaign));
        }
        Ok(config)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchedulerSettings {
    pub load_percent: u32,
    pub capacity: usize,
    pub control_reserve: usize,
    pub duration_ns: u64,
    pub service_spin_iters: u64,
    pub max_wait_ticks: u64,
    pub measured_capacity_per_sec: u64,
    pub overhead_samples: usize,
    pub overhead_ops_per_sample: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeSettings {
    #[serde(default)]
    pub control_probe: bool,
    #[serde(default)]
    pub control_probe_interval_us: u64,
}

pub fn mix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e3779b97f4a7c15);
    let mut value = x;
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
    value ^ (value >> 31)
}

/// Deterministic payload shared by Rust and the independent Python oracle.
pub fn workload_payload(seed: u64, id: u64, size: usize) -> Vec<u8> {
    assert!(size >= 8, "payload must carry its identity");
    let mut bytes = vec![0u8; size];
    bytes[..8].copy_from_slice(&id.to_be_bytes());
    let mut state = seed ^ id.rotate_left(17);
    for chunk in bytes[8..].chunks_mut(8) {
        let word = mix64(state).to_be_bytes();
        state = state.wrapping_add(0x9e3779b97f4a7c15);
        chunk.copy_from_slice(&word[..chunk.len()]);
    }
    bytes
}

pub fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    let digest = Sha256::digest(bytes);
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

pub fn hex_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        s.push(HEX[(byte >> 4) as usize] as char);
        s.push(HEX[(byte & 15) as usize] as char);
    }
    s
}

pub fn digest_hex(bytes: &[u8]) -> String {
    hex_bytes(&sha256_bytes(bytes))
}

pub struct JsonlOut {
    writer: BufWriter<std::fs::File>,
}

impl JsonlOut {
    pub fn create(path: &Path) -> Result<Self, String> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| format!("mkdir: {e}"))?;
        }
        let file = std::fs::File::create(path).map_err(|e| format!("create: {e}"))?;
        Ok(Self {
            writer: BufWriter::new(file),
        })
    }
    pub fn record<T: Serialize>(&mut self, value: &T) -> Result<(), String> {
        serde_json::to_writer(&mut self.writer, value).map_err(|e| format!("json: {e}"))?;
        self.writer
            .write_all(b"\n")
            .map_err(|e| format!("write: {e}"))
    }
    pub fn finish(mut self) -> Result<(), String> {
        self.writer.flush().map_err(|e| format!("flush: {e}"))?;
        self.writer
            .get_ref()
            .sync_data()
            .map_err(|e| format!("sync: {e}"))
    }
}

pub fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("mkdir: {e}"))?;
    }
    let data = serde_json::to_vec_pretty(value).map_err(|e| format!("json: {e}"))?;
    std::fs::write(path, data).map_err(|e| format!("write: {e}"))
}

pub fn now_ns(origin: Instant) -> u64 {
    origin.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

/// Local in-process CONTROL-priority probe. It measures scheduling/wakeup latency of
/// a tiny thread-channel ping, not the broker network CONTROL data path.
pub struct ControlProbe {
    stop: Arc<AtomicBool>,
    samples: Arc<Mutex<Vec<u64>>>,
    prober: Option<std::thread::JoinHandle<()>>,
    interval_us: u64,
}

impl ControlProbe {
    pub fn start(interval_us: u64) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let samples = Arc::new(Mutex::new(Vec::new()));
        let (ping_tx, ping_rx) = std::sync::mpsc::channel::<u64>();
        let (pong_tx, pong_rx) = std::sync::mpsc::channel::<u64>();
        let responder = std::thread::spawn(move || {
            while let Ok(at) = ping_rx.recv() {
                if pong_tx.send(at).is_err() {
                    break;
                }
            }
        });
        let stop_prober = stop.clone();
        let samples_prober = samples.clone();
        let prober = std::thread::spawn(move || {
            let origin = Instant::now();
            while !stop_prober.load(Ordering::Relaxed) {
                let start = Instant::now();
                if ping_tx.send(now_ns(origin)).is_err() {
                    break;
                }
                match pong_rx.recv() {
                    Ok(_) => {
                        let rtt = start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                        if let Ok(mut guard) = samples_prober.lock() {
                            guard.push(rtt);
                        }
                    }
                    Err(_) => break,
                }
                let sleep_ns = interval_us.saturating_mul(1000);
                if sleep_ns > 0 {
                    std::thread::sleep(std::time::Duration::from_nanos(sleep_ns));
                }
            }
            drop(ping_tx);
            let _ = responder.join();
        });
        Self {
            stop,
            samples,
            prober: Some(prober),
            interval_us,
        }
    }

    pub fn finish(mut self) -> Vec<u64> {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.prober.take() {
            let _ = handle.join();
        }
        self.samples
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_default()
    }

    pub fn interval_us(&self) -> u64 {
        self.interval_us
    }
}

pub fn run_dir_arg(
    flags: &std::collections::HashMap<String, String>,
    key: &str,
) -> Result<PathBuf, String> {
    flags
        .get(key)
        .map(PathBuf::from)
        .ok_or_else(|| format!("missing {key}"))
}

pub fn parse_flags(args: &[String]) -> Result<std::collections::HashMap<String, String>, String> {
    let mut map = std::collections::HashMap::new();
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn payload_and_hash_are_stable() {
        let p = workload_payload(42, 7, 64);
        assert_eq!(p.len(), 64);
        assert_eq!(&p[..8], &7u64.to_be_bytes());
        assert_eq!(digest_hex(&p), digest_hex(&workload_payload(42, 7, 64)));
        assert_ne!(digest_hex(&p), digest_hex(&workload_payload(42, 8, 64)));
    }
    #[test]
    fn control_probe_collects_samples() {
        let probe = ControlProbe::start(100);
        std::thread::sleep(std::time::Duration::from_millis(20));
        let samples = probe.finish();
        assert!(!samples.is_empty());
        assert!(samples.iter().all(|v| *v > 0));
    }
}
