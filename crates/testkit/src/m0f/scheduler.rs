//! Bounded mixed-class scheduler candidates for ADR-003.
use crate::m0f::{
    CAMPAIGN, JsonlOut, SchedulerSettings, TrialConfig, digest_hex, mix64, now_ns, parse_flags,
    run_dir_arg, sha256_bytes, write_json,
};
use rovqet_core::Priority;
use rovqet_scheduler::Scheduler;
use serde::Serialize;
use serde_json::json;
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::time::Instant;

pub const WRR_EXISTING: &str = "wrr_existing";
pub const DRR_AGED: &str = "drr_aged";
pub const FAIR_QUEUE: &str = "fair_queue";
pub const EDF_AGED: &str = "edf_aged";
pub const CANDIDATES: [&str; 4] = [WRR_EXISTING, DRR_AGED, FAIR_QUEUE, EDF_AGED];
pub const WEIGHTS: [i64; 4] = [8, 4, 2, 1];
/// Exact 5% CONTROL, 15% INTERACTIVE, 30% TELEMETRY, 50% BULK interleaving.
/// Class indices: 0 CONTROL, 1 INTERACTIVE, 2 TELEMETRY, 3 BULK.
pub const CLASS_PATTERN: [usize; 20] = [0, 3, 2, 3, 1, 3, 2, 3, 1, 3, 2, 3, 1, 3, 2, 3, 2, 3, 2, 3];
pub const CLASS_NAMES: [&str; 4] = ["control", "interactive", "telemetry", "bulk"];

pub fn class_for(seed: u64, id: u64) -> usize {
    CLASS_PATTERN[((id as usize) + (seed as usize % 20)) % 20]
}

pub fn deadline_for_class(class: usize) -> u64 {
    match class {
        0 => 16,
        1 => 64,
        2 => 256,
        _ => 1024,
    }
}

/// Deterministic arrival-gap generator shared with the independent Python oracle.
/// Gap units are fixed point with mean ~65536 (~one base inter-arrival interval).
pub fn gap_fixed(seed: u64, id: u64) -> u128 {
    32768
        + u128::from((mix64(seed ^ id.wrapping_mul(0x9e3779b97f4a7c15) ^ 0x6a09e667) >> 48) as u16)
}

/// Deterministic seeded arrival schedule at the requested percentage of the
/// measured calibration capacity. All gaps are generated up front for offered<duration.
pub fn scheduler_schedules(
    seed: u64,
    capacity: u64,
    load_percent: u64,
    duration_ns: u64,
) -> Vec<u64> {
    let denominator = 65536u128 * u128::from(capacity) * u128::from(load_percent);
    let mut schedules = Vec::new();
    let mut cumulative_units = 0u128;
    let mut id = 0u64;
    loop {
        let scheduled_ns =
            (cumulative_units * 100_000_000_000u128 / denominator).min(u128::from(u64::MAX)) as u64;
        if scheduled_ns >= duration_ns {
            break;
        }
        schedules.push(scheduled_ns);
        cumulative_units += gap_fixed(seed, id);
        id += 1;
    }
    schedules
}

#[derive(Debug, Clone)]
struct Job {
    id: u64,
    class: usize,
    enqueue_tick: u64,
    enqueue_ns: u64,
    depth_at_enqueue: usize,
}

struct Base {
    lanes: [VecDeque<Job>; 4],
    capacity: usize,
    control_reserve: usize,
    max_wait_ticks: u64,
    tick: u64,
}

impl Base {
    fn new(settings: &SchedulerSettings) -> Self {
        Self {
            lanes: std::array::from_fn(|_| VecDeque::new()),
            capacity: settings.capacity,
            control_reserve: settings.control_reserve,
            max_wait_ticks: settings.max_wait_ticks,
            tick: 0,
        }
    }
    fn len(&self) -> usize {
        self.lanes.iter().map(VecDeque::len).sum()
    }
    fn limit(&self, class: usize) -> usize {
        self.capacity - if class == 0 { 0 } else { self.control_reserve }
    }
    fn push_raw(&mut self, mut job: Job) -> Result<(), Job> {
        if self.len() >= self.limit(job.class) {
            return Err(job);
        }
        job.enqueue_tick = self.tick;
        self.lanes[job.class].push_back(job);
        Ok(())
    }
    fn overdue_lane(&self) -> Option<usize> {
        let mut best: Option<(u64, usize)> = None;
        for class in 0..4 {
            if let Some(job) = self.lanes[class].front() {
                let waited = self.tick.saturating_sub(job.enqueue_tick);
                if waited >= self.max_wait_ticks {
                    let candidate = (job.enqueue_tick, class);
                    if best.is_none_or(|value| candidate < value) {
                        best = Some(candidate);
                    }
                }
            }
        }
        best.map(|(_, class)| class)
    }
    fn pop_front(&mut self, class: usize) -> Option<Job> {
        let job = self.lanes[class].pop_front();
        if job.is_some() {
            self.tick = self.tick.saturating_add(1);
        }
        job
    }
}

enum Candidate {
    Wrr {
        inner: Scheduler<Job>,
        capacity: usize,
        control_reserve: usize,
        max_wait_ticks: u64,
        tick: u64,
    },
    Drr {
        base: Base,
        credit: [i64; 4],
    },
    Fair {
        base: Base,
        virtual_time: u64,
        class_finish: [u64; 4],
    },
    Edf {
        base: Base,
    },
}

fn map_priority(class: usize) -> Priority {
    match class {
        0 => Priority::Control,
        1 => Priority::Interactive,
        2 => Priority::Telemetry,
        _ => Priority::Bulk,
    }
}

impl Candidate {
    fn new(name: &str, settings: &SchedulerSettings) -> Result<Self, String> {
        match name {
            WRR_EXISTING => Ok(Self::Wrr {
                inner: Scheduler::new(settings.capacity, settings.control_reserve),
                capacity: settings.capacity,
                control_reserve: settings.control_reserve,
                max_wait_ticks: settings.max_wait_ticks,
                tick: 0,
            }),
            DRR_AGED => Ok(Self::Drr {
                base: Base::new(settings),
                credit: [0; 4],
            }),
            FAIR_QUEUE => Ok(Self::Fair {
                base: Base::new(settings),
                virtual_time: 0,
                class_finish: [0; 4],
            }),
            EDF_AGED => Ok(Self::Edf {
                base: Base::new(settings),
            }),
            other => Err(format!("unknown scheduler candidate {other}")),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Wrr { inner, .. } => inner.len(),
            Self::Drr { base, .. } | Self::Fair { base, .. } | Self::Edf { base, .. } => base.len(),
        }
    }

    fn limit(&self, class: usize) -> usize {
        match self {
            Self::Wrr {
                capacity,
                control_reserve,
                ..
            } => *capacity - if class == 0 { 0 } else { *control_reserve },
            Self::Drr { base, .. } | Self::Fair { base, .. } | Self::Edf { base, .. } => {
                base.limit(class)
            }
        }
    }

    fn push(&mut self, mut job: Job) -> Result<(), Job> {
        match self {
            Self::Wrr {
                inner,
                tick,
                max_wait_ticks,
                capacity,
                control_reserve,
            } => {
                let limit = *capacity - if job.class == 0 { 0 } else { *control_reserve };
                if inner.len() >= limit {
                    return Err(job);
                }
                job.enqueue_tick = *tick;
                let _ = max_wait_ticks;
                inner.push(map_priority(job.class), job)
            }
            Self::Drr { base, .. } | Self::Fair { base, .. } | Self::Edf { base, .. } => {
                base.push_raw(job)
            }
        }
    }

    fn pop(&mut self) -> Option<Job> {
        match self {
            Self::Wrr { inner, tick, .. } => {
                let job = inner.pop();
                if job.is_some() {
                    *tick = tick.saturating_add(1);
                }
                job
            }
            Self::Drr { base, credit } => {
                if let Some(class) = base.overdue_lane() {
                    return base.pop_front(class);
                }
                let mut active_weight = 0i64;
                for class in 0..4 {
                    if !base.lanes[class].is_empty() {
                        credit[class] = credit[class].saturating_add(WEIGHTS[class]);
                        active_weight += WEIGHTS[class];
                    } else {
                        credit[class] = 0;
                    }
                }
                if active_weight == 0 {
                    return None;
                }
                let mut chosen = None;
                let mut best_credit = i64::MIN;
                for class in 0..4 {
                    if !base.lanes[class].is_empty() && credit[class] > best_credit {
                        best_credit = credit[class];
                        chosen = Some(class);
                    }
                }
                let class = chosen?;
                credit[class] -= active_weight;
                base.pop_front(class)
            }
            Self::Fair {
                base,
                virtual_time,
                class_finish,
            } => {
                if let Some(class) = base.overdue_lane() {
                    let finish = (*virtual_time)
                        .max(class_finish[class])
                        .saturating_add((4096 / WEIGHTS[class] as u64).max(1));
                    class_finish[class] = finish;
                    *virtual_time = finish;
                    return base.pop_front(class);
                }
                let mut chosen = None;
                let mut best_finish = u64::MAX;
                for class in 0..4 {
                    if base.lanes[class].is_empty() {
                        continue;
                    }
                    let finish = (*virtual_time)
                        .max(class_finish[class])
                        .saturating_add((4096 / WEIGHTS[class] as u64).max(1));
                    if finish < best_finish {
                        best_finish = finish;
                        chosen = Some((class, finish));
                    }
                }
                let (class, finish) = chosen?;
                class_finish[class] = finish;
                *virtual_time = finish;
                base.pop_front(class)
            }
            Self::Edf { base } => {
                if let Some(class) = base.overdue_lane() {
                    return base.pop_front(class);
                }
                let mut chosen = None;
                let mut best_deadline = u64::MAX;
                for class in 0..4 {
                    if let Some(job) = base.lanes[class].front() {
                        let deadline = job.enqueue_tick.saturating_add(deadline_for_class(class));
                        if deadline < best_deadline {
                            best_deadline = deadline;
                            chosen = Some(class);
                        }
                    }
                }
                let class = chosen?;
                base.pop_front(class)
            }
        }
    }
}

#[inline(never)]
pub fn service_work(iters: u64, seed: u64) -> u64 {
    let mut x = seed ^ 0x9e3779b97f4a7c15;
    for _ in 0..iters {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x = x.wrapping_add(0x9e3779b97f4a7c15);
    }
    std::hint::black_box(x)
}

#[derive(Serialize)]
struct ProcSnapshot {
    io: Option<crate::m0e::ProcIo>,
    stats: crate::m0e::ProcStats,
}

fn snapshot_proc() -> ProcSnapshot {
    ProcSnapshot {
        io: crate::m0e::proc_io(),
        stats: crate::m0e::proc_stats(),
    }
}

pub fn run_scheduler(
    config: &TrialConfig,
    settings: SchedulerSettings,
    out_path: &Path,
) -> Result<(), String> {
    let rate_capacity = settings.measured_capacity_per_sec.max(1);
    let schedules = scheduler_schedules(
        config.seed,
        rate_capacity,
        u64::from(settings.load_percent),
        settings.duration_ns,
    );
    let offered = schedules.len() as u64;
    let mut out = JsonlOut::create(out_path)?;
    out.record(&json!({
        "event": "header",
        "campaign": CAMPAIGN,
        "profile": config.profile,
        "candidate": config.candidate,
        "seed": config.seed,
        "block": config.block,
        "experiment": "scheduler",
        "settings": settings,
        "timing_model": "deterministic disposition over measured-calibration service time",
    }))?;
    let before = snapshot_proc();
    let mut candidate = Candidate::new(&config.candidate, &settings)?;
    // The offered trace and service pace are deterministic: one work item occupies
    // the service for 1e9/measured_capacity_per_sec ns (fractional residue carried).
    // This removes host preemption from queue-wait comparisons while real scheduler
    // dispatch overhead is measured separately below with monotonic clocks.
    let mut clock_ns: u64 = 0;
    let mut service_remainder: u128 = 0;
    let wall_start = Instant::now();
    let mut next_id = 0u64;
    let mut served = 0u64;
    let mut admitted = 0u64;
    let mut rejected = 0u64;
    let mut depth_max = 0usize;
    let mut class_served = [0u64; 4];
    let mut class_admitted = [0u64; 4];
    let mut class_rejected = [0u64; 4];
    loop {
        if candidate.len() == 0 && next_id < offered {
            let next_schedule = schedules[next_id as usize];
            if next_schedule > clock_ns {
                clock_ns = next_schedule;
            }
        }
        while next_id < offered {
            let scheduled = schedules[next_id as usize];
            if scheduled > clock_ns {
                break;
            }
            let id = next_id;
            next_id += 1;
            let class = class_for(config.seed, id);
            let depth = candidate.len();
            let limit = candidate.limit(class);
            let job = Job {
                id,
                class,
                enqueue_tick: 0,
                enqueue_ns: scheduled,
                depth_at_enqueue: depth,
            };
            match candidate.push(job) {
                Ok(()) => {
                    admitted += 1;
                    class_admitted[class] += 1;
                    depth_max = depth_max.max(candidate.len());
                }
                Err(_) => {
                    rejected += 1;
                    class_rejected[class] += 1;
                    out.record(&json!({
                        "event": "rejected",
                        "id": id,
                        "class": CLASS_NAMES[class],
                        "attempt_ns": scheduled,
                        "depth_at_enqueue": depth,
                        "limit": limit,
                        "reason": "queue_full",
                    }))?;
                }
            }
        }
        if let Some(job) = candidate.pop() {
            let dequeue_ns = clock_ns.max(job.enqueue_ns);
            served += 1;
            class_served[job.class] += 1;
            out.record(&json!({
                "event": "served",
                "id": job.id,
                "class": CLASS_NAMES[job.class],
                "enqueue_ns": job.enqueue_ns,
                "dequeue_ns": dequeue_ns,
                "wait_ns": dequeue_ns.saturating_sub(job.enqueue_ns),
                "depth_at_enqueue": job.depth_at_enqueue,
            }))?;
            service_remainder += 1_000_000_000u128;
            let service_ns = (service_remainder / u128::from(rate_capacity)) as u64;
            service_remainder %= u128::from(rate_capacity);
            clock_ns = dequeue_ns.saturating_add(service_ns);
            continue;
        }
        if next_id >= offered {
            break;
        }
    }
    let workload_ns = clock_ns;
    let mut sample_ns = vec![0u64; settings.overhead_samples];
    for sample in &mut sample_ns {
        let mut probe = Candidate::new(&config.candidate, &settings)?;
        let prefill = settings.capacity.saturating_sub(settings.control_reserve) / 2;
        let mut id = 10_000_000u64;
        for _ in 0..prefill {
            probe
                .push(Job {
                    id,
                    class: 3,
                    enqueue_tick: 0,
                    enqueue_ns: 0,
                    depth_at_enqueue: 0,
                })
                .map_err(|_| "overhead prefill rejected".to_string())?;
            id += 1;
        }
        let start = Instant::now();
        for _ in 0..settings.overhead_ops_per_sample {
            let _ = probe.pop();
            let _ = probe.push(Job {
                id,
                class: 3,
                enqueue_tick: 0,
                enqueue_ns: 0,
                depth_at_enqueue: 0,
            });
            id += 1;
        }
        *sample = start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
    }
    out.record(&json!({
        "event": "overhead",
        "ops_per_sample": settings.overhead_ops_per_sample,
        "sample_ns": sample_ns,
    }))?;
    let after = snapshot_proc();
    out.record(&json!({
        "event": "proc",
        "before": before,
        "after": after,
    }))?;
    let wall_ns = wall_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
    out.record(&json!({
        "event": "summary",
        "offered": offered,
        "admitted": admitted,
        "rejected": rejected,
        "served": served,
        "class_served": class_served,
        "class_admitted": class_admitted,
        "class_rejected": class_rejected,
        "depth_max": depth_max,
        "workload_ns": workload_ns,
        "wall_ns": wall_ns,
        "service_spin_iters": settings.service_spin_iters,
        "capacity": settings.capacity,
        "control_reserve": settings.control_reserve,
        "measured_capacity_per_sec": rate_capacity,
    }))?;
    out.finish()
}

/// Pre-freeze sustainable capacity calibration for the existing bounded scheduler.
pub fn run_calibrate(out_path: &Path, spin_iters: u64, duration_ms: u64) -> Result<(), String> {
    let settings = SchedulerSettings {
        load_percent: 100,
        capacity: 128,
        control_reserve: 16,
        duration_ns: duration_ms * 1_000_000,
        service_spin_iters: spin_iters,
        max_wait_ticks: 64,
        measured_capacity_per_sec: 0,
        overhead_samples: 32,
        overhead_ops_per_sample: 1024,
    };
    let mut candidate = Candidate::new(WRR_EXISTING, &settings)?;
    let origin = Instant::now();
    let before = snapshot_proc();
    let mut id = 0u64;
    let mut served = 0u64;
    while now_ns(origin) < settings.duration_ns {
        while candidate.len() < settings.capacity - 2 {
            let job = Job {
                id,
                class: 3,
                enqueue_tick: 0,
                enqueue_ns: now_ns(origin),
                depth_at_enqueue: candidate.len(),
            };
            match candidate.push(job) {
                Ok(()) => id += 1,
                Err(_) => break,
            }
        }
        if let Some(job) = candidate.pop() {
            let _ = service_work(spin_iters, job.id);
            served += 1;
        }
    }
    let elapsed_ns = now_ns(origin);
    let after = snapshot_proc();
    let capacity = if elapsed_ns == 0 {
        0
    } else {
        ((u128::from(served) * 1_000_000_000u128) / u128::from(elapsed_ns)) as u64
    };
    let value = json!({
        "campaign": CAMPAIGN,
        "schema": 1,
        "mode": "scheduler-capacity-calibration",
        "candidate": WRR_EXISTING,
        "service_spin_iters": spin_iters,
        "duration_ns": settings.duration_ns,
        "elapsed_ns": elapsed_ns,
        "served": served,
        "measured_capacity_per_sec": capacity,
        "proc_before": before,
        "proc_after": after,
    });
    write_json(out_path, &value)
}

pub fn dispatch(args: &[String]) -> Result<(), String> {
    let flags = parse_flags(args)?;
    let config_path = run_dir_arg(&flags, "--config")?;
    let out_path = if flags.contains_key("--out") {
        PathBuf::from(&flags["--out"])
    } else {
        run_dir_arg(&flags, "--out-dir")?.join("events.jsonl")
    };
    if flags.contains_key("--calibrate-spin-iters") {
        let spin = flags["--calibrate-spin-iters"]
            .parse::<u64>()
            .map_err(|e| format!("spin: {e}"))?;
        let duration_ms = flags
            .get("--calibrate-duration-ms")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(250);
        let _ = config_path;
        return run_calibrate(&out_path, spin, duration_ms);
    }
    let config = TrialConfig::load(&config_path)?;
    let settings: SchedulerSettings = serde_json::from_value(config.settings.clone())
        .map_err(|e| format!("scheduler settings: {e}"))?;
    run_scheduler(&config, settings, &out_path)
}

/// Keep the hash helper referenced for future probe fixtures; no dead-code warning.
#[allow(dead_code)]
pub fn payload_digest(seed: u64, id: u64) -> String {
    digest_hex(&workload_marker(seed, id))
}

fn workload_marker(seed: u64, id: u64) -> [u8; 32] {
    let mut bytes = [0u8; 32];
    bytes[..8].copy_from_slice(&mix64(seed ^ id).to_be_bytes());
    sha256_bytes(&bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn class_mix_is_exact_five_percent() {
        let mut counts = [0usize; 4];
        for id in 0..20 {
            counts[class_for(42, id)] += 1;
        }
        assert_eq!(counts, [1, 3, 6, 10]);
    }
    #[test]
    fn admission_bound_and_candidate_semantics() {
        let mut settings = SchedulerSettings {
            load_percent: 100,
            capacity: 16,
            control_reserve: 4,
            duration_ns: 1_000_000,
            service_spin_iters: 1,
            max_wait_ticks: 8,
            measured_capacity_per_sec: 1000,
            overhead_samples: 1,
            overhead_ops_per_sample: 8,
        };
        settings.capacity = 16;
        for name in CANDIDATES {
            let mut c = Candidate::new(name, &settings).unwrap();
            for id in 0..12 {
                c.push(Job {
                    id,
                    class: 3,
                    enqueue_tick: 0,
                    enqueue_ns: 100,
                    depth_at_enqueue: 0,
                })
                .unwrap();
            }
            assert!(
                c.push(Job {
                    id: 99,
                    class: 3,
                    enqueue_tick: 0,
                    enqueue_ns: 100,
                    depth_at_enqueue: 0,
                })
                .is_err()
            );
            c.push(Job {
                id: 100,
                class: 0,
                enqueue_tick: 0,
                enqueue_ns: 100,
                depth_at_enqueue: 0,
            })
            .unwrap();
            let mut popped_ids = vec![];
            while let Some(job) = c.pop() {
                popped_ids.push((job.id, job.class));
            }
            assert_eq!(popped_ids.len(), 13);
            assert_eq!(popped_ids[0], (100, 0));
        }
    }
    #[test]
    fn deterministic_schedule_is_seeded_monotone_and_duration_bounded() {
        let cap = 20_000u64;
        let pct = 30u64;
        let dur = 100_000_000u64;
        let first = scheduler_schedules(42, cap, pct, dur);
        let second = scheduler_schedules(42, cap, pct, dur);
        assert_eq!(first, second);
        assert_eq!(first[0], 0);
        assert!(first.windows(2).all(|pair| pair[0] <= pair[1]));
        assert!(first.iter().all(|value| *value < dur));
        assert!(first.len() > 500 && first.len() < 700);
        assert_ne!(first, scheduler_schedules(43, cap, pct, dur));
    }
}
