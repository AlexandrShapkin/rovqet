//! M0.1b common workload, independent receipt oracle and raw/HDR math.
//!
//! This module is deliberately independent of broker state. It recomputes
//! deterministic IDs, recipients and payload digests from the workload
//! configuration, reconciles append-only generator/receiver journals by event
//! identity/time, keeps UNKNOWN outcomes honest, and reports raw nearest-rank
//! quantiles alongside an explicit log-linear HDR-style histogram.
#![forbid(unsafe_code)]

use crate::{digest, payload, payload_identity};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read};

pub const MAGIC: &[u8; 4] = b"RQT1";
pub const MAX_JSONL_LINE: u64 = 64 * 1024;
pub const DEFAULT_MAX_GENERATOR_LATENESS_NS: u64 = 5_000_000;
pub const DEFAULT_MAX_DELIVERY_LATENCY_NS: u64 = 100_000_000;
pub const DEFAULT_FIRST_T0_NS: u64 = 50_000_000;

fn ceil_rank(count: usize, numerator: u64, denominator: u64) -> Option<usize> {
    if count == 0 || denominator == 0 || numerator == 0 || numerator > denominator {
        return None;
    }
    let rank = (count as u128 * numerator as u128).div_ceil(denominator as u128);
    Some(rank.max(1) as usize)
}

/// Nearest-rank raw quantile: sort ascending and take rank ceil(p*n), 1-based.
pub fn nearest_rank(values: &[u64], numerator: u64, denominator: u64) -> Option<u64> {
    let rank = ceil_rank(values.len(), numerator, denominator)?;
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted.get(rank - 1).copied()
}

/// Independent deterministic workload plan. Payload bytes and digests are
/// regenerated from the seed; recipients are the full broadcast set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkloadConfig {
    pub seed: u64,
    pub messages: usize,
    pub recipients: usize,
    pub payload_bytes: usize,
    pub rate: u64,
    pub interval_ns: u64,
    pub first_t0_ns: u64,
    pub publishers: usize,
    pub max_generator_lateness_ns: u64,
    pub max_delivery_latency_ns: u64,
}

impl WorkloadConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.messages == 0 || self.messages > 1_000_000 {
            return Err("messages must be 1..=1,000,000".into());
        }
        if self.recipients == 0 || self.recipients > 4096 {
            return Err("recipients must be 1..=4096".into());
        }
        if self
            .messages
            .checked_mul(self.recipients)
            .is_none_or(|v| v > 5_000_000)
        {
            return Err("message*recipient slots exceed 5,000,000".into());
        }
        if self.payload_bytes < 20 || self.payload_bytes > 65_536 {
            return Err("payload_bytes must be 20..=65536".into());
        }
        if self.publishers == 0 || self.publishers > 1000 {
            return Err("publishers must be 1..=1000".into());
        }
        if self.rate == 0 || self.rate > 10_000_000 {
            return Err("rate must be 1..=10,000,000".into());
        }
        if self.interval_ns == 0 {
            return Err("interval_ns must be positive".into());
        }
        if self.max_generator_lateness_ns == 0 || self.max_delivery_latency_ns == 0 {
            return Err("timing bounds must be positive".into());
        }
        Ok(())
    }
    pub fn interval_for_rate(rate: u64) -> Result<u64, String> {
        if rate == 0 || rate > 10_000_000 {
            return Err("rate must be 1..=10,000,000".into());
        }
        Ok((1_000_000_000u64 / rate).max(1))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlannedMessage {
    pub id: u64,
    pub publisher: usize,
    pub recipients: Vec<usize>,
    pub digest: String,
    pub payload_bytes: usize,
    pub t0_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub config: WorkloadConfig,
    pub plan_digest: String,
    pub messages: Vec<PlannedMessage>,
}

pub fn plan(config: &WorkloadConfig) -> Result<Plan, String> {
    config.validate()?;
    let recipients: Vec<usize> = (0..config.recipients).collect();
    let mut messages = Vec::with_capacity(config.messages);
    for index in 0..config.messages {
        let id = index as u64;
        let publisher = index % config.publishers;
        let bytes = payload(config.seed, id, publisher, config.payload_bytes);
        let t0_ns = config
            .first_t0_ns
            .checked_add(
                (index as u64)
                    .checked_mul(config.interval_ns)
                    .ok_or("schedule time overflow")?,
            )
            .ok_or("schedule time overflow")?;
        messages.push(PlannedMessage {
            id,
            publisher,
            recipients: recipients.clone(),
            digest: digest(&bytes),
            payload_bytes: config.payload_bytes,
            t0_ns,
        });
    }
    let mut canonical = String::new();
    for m in &messages {
        let rec: Vec<String> = m.recipients.iter().map(|r| r.to_string()).collect();
        canonical.push_str(&format!(
            "{}|{}|{}|{}|{}|{}\n",
            m.id,
            m.publisher,
            rec.join(","),
            m.digest,
            m.payload_bytes,
            m.t0_ns
        ));
    }
    let plan_digest = digest(canonical.as_bytes());
    Ok(Plan {
        config: config.clone(),
        plan_digest,
        messages,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublishOutcome {
    Admitted,
    CommittedLocal,
    CommittedQuorum,
    Rejected,
    Unknown,
    PublishedUnconfirmed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
pub enum M0bEvent {
    RunStart {
        run: String,
        role: String,
        data_class: String,
        fault: String,
        plan_digest: String,
        config: WorkloadConfig,
        at_local_ns: u64,
    },
    Scheduled {
        id: u64,
        publisher: usize,
        recipients: Vec<usize>,
        digest: String,
        payload_bytes: usize,
        t0_ns: u64,
    },
    Attempted {
        id: u64,
        #[serde(default)]
        attempt: u64,
        t1_ns: u64,
    },
    Sent {
        id: u64,
        #[serde(default)]
        attempt: u64,
        t2_ns: u64,
    },
    Outcome {
        id: u64,
        #[serde(default)]
        attempt: u64,
        outcome: PublishOutcome,
        ta_ns: Option<u64>,
    },
    Received {
        id: Option<u64>,
        publisher: Option<usize>,
        recipient: usize,
        tr_local_ns: u64,
        digest: String,
        payload_bytes: usize,
        identity_ok: bool,
    },
    ConsumerAck {
        id: Option<u64>,
        recipient: usize,
        tc_local_ns: u64,
        group: String,
        generation: u64,
    },
    UnexpectedFrame {
        recipient: usize,
        tr_local_ns: u64,
        digest: String,
        reason: String,
    },
    ClockSync {
        phase: String,
        t_g_send_ns: u64,
        t_g_recv_ns: u64,
        t_r_recv_ns: u64,
        t_r_send_ns: u64,
        rtt_ns: u64,
        offset_ns: i64,
        max_error_ns: u64,
    },
    Error {
        message: String,
        at_local_ns: u64,
    },
    RunEnd {
        at_local_ns: u64,
        frames_expected: Option<u64>,
        frames_received: Option<u64>,
        note: Option<String>,
    },
}

/// Strict JSONL loader: bounded lines, required trailing newline, valid event JSON.
pub fn load_events(path: impl AsRef<std::path::Path>) -> Result<Vec<M0bEvent>, String> {
    let file = std::fs::File::open(path).map_err(|e| e.to_string())?;
    let mut reader = BufReader::new(file);
    let mut events = Vec::new();
    let mut line = Vec::new();
    let mut number = 0usize;
    loop {
        line.clear();
        let count = reader
            .by_ref()
            .take(MAX_JSONL_LINE + 1)
            .read_until(b'\n', &mut line)
            .map_err(|e| e.to_string())?;
        if count == 0 {
            break;
        }
        number += 1;
        if count as u64 > MAX_JSONL_LINE || line.last() != Some(&b'\n') {
            return Err(format!("truncated/oversized JSONL line {number}"));
        }
        let event: M0bEvent = serde_json::from_slice(&line)
            .map_err(|e| format!("invalid JSONL line {number}: {e}"))?;
        events.push(event);
    }
    if events.is_empty() {
        return Err("empty journal".into());
    }
    Ok(events)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HdrConfig {
    pub significant_value_digits: u8,
    pub lowest_discernible_value: u64,
    pub highest_trackable_value: u64,
}
impl HdrConfig {
    pub fn new(
        significant_value_digits: u8,
        lowest_discernible_value: u64,
        highest_trackable_value: u64,
    ) -> Result<Self, String> {
        if !(1..=4).contains(&significant_value_digits) {
            return Err("significant_value_digits must be 1..=4".into());
        }
        if lowest_discernible_value == 0 || !lowest_discernible_value.is_power_of_two() {
            return Err("lowest_discernible_value must be a positive power of two".into());
        }
        if highest_trackable_value < lowest_discernible_value {
            return Err("highest_trackable_value must be >= lowest_discernible_value".into());
        }
        Ok(Self {
            significant_value_digits,
            lowest_discernible_value,
            highest_trackable_value,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HdrQuantile {
    pub rank: u64,
    pub count: u64,
    pub value_ns: Option<u64>,
    pub lower_ns: Option<u64>,
    pub upper_ns: Option<u64>,
    pub underflow: bool,
    pub overflow: bool,
}

/// Log-linear histogram matching the standard HDR bucket layout: the first
/// bucket resolves `[0, 2*half)` at `lowest` resolution, later buckets halve
/// resolution per power of two. Every recorded value keeps explicit lower/upper
/// bounds and out-of-range values increment underflow/overflow counters rather
/// than being silently clamped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HdrHistogram {
    pub config: HdrConfig,
    unit_magnitude: u32,
    half_count: usize,
    half_magnitude: u32,
    max_bucket: usize,
    counts: Vec<u64>,
    pub underflow_count: u64,
    pub overflow_count: u64,
    pub tracked_count: u64,
    pub total_count: u64,
}

fn bit_length(value: u64) -> u32 {
    if value == 0 {
        0
    } else {
        64 - value.leading_zeros()
    }
}

fn pow10(value: u8) -> u64 {
    let mut result = 1u64;
    for _ in 0..value {
        result *= 10;
    }
    result
}

impl HdrHistogram {
    pub fn new(config: HdrConfig) -> Result<Self, String> {
        let unit_magnitude = config.lowest_discernible_value.trailing_zeros();
        let two_sig = 2u64
            .checked_mul(pow10(config.significant_value_digits))
            .ok_or("significant digits overflow")?;
        let sub_bucket_count = two_sig
            .checked_next_power_of_two()
            .ok_or("sub-bucket count overflow")?;
        let half_count = (sub_bucket_count / 2) as usize;
        let half_magnitude = (half_count as u64).trailing_zeros();
        let mut probe = Self {
            config,
            unit_magnitude,
            half_count,
            half_magnitude,
            max_bucket: 0,
            counts: Vec::new(),
            underflow_count: 0,
            overflow_count: 0,
            tracked_count: 0,
            total_count: 0,
        };
        probe.max_bucket = probe.bucket_of(config.highest_trackable_value);
        let length = (probe.max_bucket + 2)
            .checked_mul(probe.half_count)
            .ok_or("histogram bucket overflow")?;
        if length > 4_000_000 {
            return Err("histogram allocation exceeds bound".into());
        }
        probe.counts = vec![0u64; length];
        Ok(probe)
    }
    fn bucket_of(&self, value: u64) -> usize {
        if value == 0 {
            return 0;
        }
        let ceiling = bit_length(value | (value - 1)) as i64;
        let bucket = ceiling - self.unit_magnitude as i64 - (self.half_magnitude as i64 + 1);
        bucket.max(0) as usize
    }
    fn index_for(&self, value: u64) -> usize {
        if value == 0 {
            return 0;
        }
        let bucket = self.bucket_of(value);
        let shift = bucket as u32 + self.unit_magnitude;
        let sub_bucket = (value >> shift) as usize;
        bucket * self.half_count + sub_bucket
    }
    fn bounds_for_index(&self, index: usize) -> (u64, u64) {
        let (bucket, sub_bucket) = if index < self.half_count * 2 {
            (0usize, index)
        } else {
            let bucket = index / self.half_count - 1;
            (bucket, index - bucket * self.half_count)
        };
        let shift = bucket as u32 + self.unit_magnitude;
        let width = 1u64 << shift;
        let low = (sub_bucket as u64) << shift;
        (low, low + width - 1)
    }
    pub fn representative(&self, index: usize) -> (u64, u64, u64) {
        let (low, high) = self.bounds_for_index(index);
        (low + (high - low) / 2, low, high)
    }
    pub fn record(&mut self, value: u64) {
        self.total_count += 1;
        if value > self.config.highest_trackable_value {
            self.overflow_count += 1;
            return;
        }
        if value != 0 && value < self.config.lowest_discernible_value {
            self.underflow_count += 1;
            return;
        }
        let index = self.index_for(value);
        if index >= self.counts.len() {
            self.overflow_count += 1;
            return;
        }
        self.counts[index] += 1;
        self.tracked_count += 1;
    }
    pub fn quantile_info(&self, numerator: u64, denominator: u64) -> Option<HdrQuantile> {
        let rank = ceil_rank(self.total_count as usize, numerator, denominator)?;
        let rank64 = rank as u64;
        if rank64 <= self.underflow_count {
            return Some(HdrQuantile {
                rank: rank64,
                count: self.total_count,
                value_ns: None,
                lower_ns: None,
                upper_ns: None,
                underflow: true,
                overflow: false,
            });
        }
        let mut cumulative = self.underflow_count;
        for (index, count) in self.counts.iter().copied().enumerate() {
            if count == 0 {
                continue;
            }
            cumulative += count;
            if cumulative >= rank64 {
                let (value, lower, upper) = self.representative(index);
                return Some(HdrQuantile {
                    rank: rank64,
                    count: self.total_count,
                    value_ns: Some(value),
                    lower_ns: Some(lower),
                    upper_ns: Some(upper),
                    underflow: false,
                    overflow: false,
                });
            }
        }
        if rank64 <= self.underflow_count + self.tracked_count + self.overflow_count {
            return Some(HdrQuantile {
                rank: rank64,
                count: self.total_count,
                value_ns: None,
                lower_ns: None,
                upper_ns: None,
                underflow: false,
                overflow: true,
            });
        }
        None
    }
    pub fn max_relative_error_bound(&self) -> f64 {
        1.0 / self.half_count as f64
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HdrSummary {
    pub significant_value_digits: u8,
    pub lowest_discernible_value: u64,
    pub highest_trackable_value: u64,
    pub total_count: u64,
    pub tracked_count: u64,
    pub underflow_count: u64,
    pub overflow_count: u64,
    pub max_relative_error_bound: String,
    pub p50: Option<HdrQuantile>,
    pub p95: Option<HdrQuantile>,
    pub p99: Option<HdrQuantile>,
    pub p999: Option<HdrQuantile>,
    pub max: Option<HdrQuantile>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetricSummary {
    pub status: String,
    pub count: u64,
    pub p50_ns: Option<u64>,
    pub p95_ns: Option<u64>,
    pub p99_ns: Option<u64>,
    pub p999_ns: Option<u64>,
    pub max_ns: Option<u64>,
    pub min_ns: Option<u64>,
    pub nearest_rank_rule: String,
    pub hdr: HdrSummary,
}

pub const METRIC_HDR_CONFIG: HdrConfig = HdrConfig {
    significant_value_digits: 3,
    lowest_discernible_value: 1,
    highest_trackable_value: 10_000_000_000,
};

pub fn summarize_metric(values: &[u64]) -> MetricSummary {
    let mut histogram = HdrHistogram::new(METRIC_HDR_CONFIG).expect("fixed metric HDR config");
    for value in values {
        histogram.record(*value);
    }
    let max = values.iter().copied().max();
    let min = values.iter().copied().min();
    let hdr = HdrSummary {
        significant_value_digits: histogram.config.significant_value_digits,
        lowest_discernible_value: histogram.config.lowest_discernible_value,
        highest_trackable_value: histogram.config.highest_trackable_value,
        total_count: histogram.total_count,
        tracked_count: histogram.tracked_count,
        underflow_count: histogram.underflow_count,
        overflow_count: histogram.overflow_count,
        max_relative_error_bound: format!("{:.6}", histogram.max_relative_error_bound()),
        p50: histogram.quantile_info(50, 100),
        p95: histogram.quantile_info(95, 100),
        p99: histogram.quantile_info(99, 100),
        p999: histogram.quantile_info(999, 1000),
        max: histogram.quantile_info(1000, 1000),
    };
    MetricSummary {
        status: if values.is_empty() {
            "N/A".into()
        } else {
            "AVAILABLE".into()
        },
        count: values.len() as u64,
        p50_ns: nearest_rank(values, 50, 100),
        p95_ns: nearest_rank(values, 95, 100),
        p99_ns: nearest_rank(values, 99, 100),
        p999_ns: nearest_rank(values, 999, 1000),
        max_ns: max,
        min_ns: min,
        nearest_rank_rule: "sort ascending; rank=ceil(p*n); 1-based".into(),
        hdr,
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct M0bCounts {
    pub scheduled: u64,
    pub scheduled_events: u64,
    pub attempted: u64,
    pub attempts: u64,
    pub sent: u64,
    pub sent_attempts: u64,
    pub outcomes: u64,
    pub admitted: u64,
    pub admitted_outcomes: u64,
    pub committed_local: u64,
    pub committed_local_outcomes: u64,
    pub committed_quorum: u64,
    pub committed_quorum_outcomes: u64,
    pub rejected: u64,
    pub unknown: u64,
    pub published_unconfirmed: u64,
    pub delivery_events: u64,
    pub unique_delivered: u64,
    pub expected_pairs: u64,
    pub missing_pairs: u64,
    pub missing_admitted_pairs: u64,
    pub missing_unknown_pairs: u64,
    pub missing_other_pairs: u64,
    pub duplicates: u64,
    pub corrupt: u64,
    pub malformed_payloads: u64,
    pub unexpected: u64,
    pub consumer_acks: u64,
    pub schedule_late: u64,
    pub late_delivery: u64,
    pub timing_violations: u64,
    pub timing_ambiguous: u64,
    pub delivery_without_send: u64,
    pub missing_attempts: u64,
    pub missing_sent: u64,
    pub missing_outcomes: u64,
    pub duplicate_outcomes: u64,
    pub consumer_ack_errors: u64,
    pub plan_mismatches: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClockSummary {
    pub syncs: u64,
    pub offset_ns: i64,
    pub clock_error_ns: u64,
    pub max_sync_rtt_ns: u64,
    pub drift_ns: i64,
    pub required_for_real: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct M0bVerdict {
    pub verdict: String,
    pub data_class: String,
    pub reasons: Vec<String>,
    pub counts: M0bCounts,
    pub metrics: BTreeMap<String, MetricSummary>,
    pub clock: ClockSummary,
    pub plan_digest: Option<String>,
    pub max_generator_lateness_ns: Option<u64>,
    pub max_delivery_latency_ns: Option<u64>,
    pub max_observed_lateness_ns: Option<u64>,
    pub max_observed_e2e_ns: Option<u64>,
}

pub fn invalid_verdict(data_class: &str, reason: impl Into<String>) -> M0bVerdict {
    M0bVerdict {
        verdict: "INVALID".into(),
        data_class: data_class.into(),
        reasons: vec![reason.into()],
        counts: M0bCounts::default(),
        metrics: BTreeMap::new(),
        clock: ClockSummary {
            syncs: 0,
            offset_ns: 0,
            clock_error_ns: 0,
            max_sync_rtt_ns: 0,
            drift_ns: 0,
            required_for_real: true,
        },
        plan_digest: None,
        max_generator_lateness_ns: None,
        max_delivery_latency_ns: None,
        max_observed_lateness_ns: None,
        max_observed_e2e_ns: None,
    }
}

struct StreamMeta<'a> {
    config: &'a WorkloadConfig,
    role: String,
    data_class: String,
    plan_digest: String,
    end_seen: bool,
}

fn start_meta<'a>(
    events: &'a [M0bEvent],
    label: &str,
    allowed_roles: &[&str],
) -> Result<StreamMeta<'a>, String> {
    let first = events
        .first()
        .ok_or_else(|| format!("{label}: empty journal"))?;
    let M0bEvent::RunStart {
        role,
        data_class,
        plan_digest,
        config,
        ..
    } = first
    else {
        return Err(format!("{label}: first event must be run_start"));
    };
    if !allowed_roles.contains(&role.as_str()) {
        return Err(format!("{label}: invalid role {role}"));
    }
    if data_class != "real" && data_class != "synthetic" {
        return Err(format!("{label}: invalid data_class {data_class}"));
    }
    if events.len() < 2 {
        return Err(format!("{label}: missing run_end"));
    }
    let mut meta = StreamMeta {
        config,
        role: role.clone(),
        data_class: data_class.clone(),
        plan_digest: plan_digest.clone(),
        end_seen: false,
    };
    for (index, event) in events.iter().enumerate().skip(1) {
        match event {
            M0bEvent::RunStart { .. } => {
                return Err(format!("{label}: duplicate run_start at index {index}"));
            }
            M0bEvent::RunEnd { .. } => {
                if index != events.len() - 1 {
                    return Err(format!("{label}: event after run_end at index {index}"));
                }
                meta.end_seen = true;
            }
            _ => {
                if meta.end_seen {
                    return Err(format!("{label}: event after run_end at index {index}"));
                }
            }
        }
    }
    if !meta.end_seen {
        return Err(format!("{label}: missing run_end"));
    }
    Ok(meta)
}

fn clock_summary(main: &[M0bEvent], data_class: &str) -> Result<ClockSummary, String> {
    let mut syncs = Vec::new();
    for event in main {
        if let M0bEvent::ClockSync {
            phase,
            t_g_send_ns,
            t_g_recv_ns,
            t_r_recv_ns,
            t_r_send_ns,
            rtt_ns,
            offset_ns,
            max_error_ns,
        } = event
        {
            if phase.is_empty() {
                return Err("clock_sync phase empty".into());
            }
            let rtt = t_g_recv_ns
                .checked_sub(*t_g_send_ns)
                .ok_or("clock_sync negative generator RTT")?;
            if rtt != *rtt_ns {
                return Err("clock_sync rtt does not match timestamps".into());
            }
            let left = *t_r_recv_ns as i128 - *t_g_send_ns as i128;
            let right = *t_r_send_ns as i128 - *t_g_recv_ns as i128;
            let sum = left + right;
            let offset = if sum >= 0 { sum / 2 } else { -((-sum + 1) / 2) };
            if offset != *offset_ns as i128 {
                return Err("clock_sync offset does not match timestamps".into());
            }
            let error = rtt / 2 + rtt % 2;
            if error != *max_error_ns {
                return Err("clock_sync error bound does not match RTT".into());
            }
            syncs.push((*offset_ns, *max_error_ns, *rtt_ns));
        }
    }
    if syncs.is_empty() {
        if data_class == "real" {
            return Err("real journal requires clock_sync evidence".into());
        }
        return Ok(ClockSummary {
            syncs: 0,
            offset_ns: 0,
            clock_error_ns: 0,
            max_sync_rtt_ns: 0,
            drift_ns: 0,
            required_for_real: true,
        });
    }
    // Each round trip bounds the true offset in [offset_i - ceil(rtt_i/2),
    // offset_i + ceil(rtt_i/2)]. Intersect all before/after bounds; the
    // resulting interval is deterministic and does not silently assume zero.
    let mut lower = i128::MIN;
    let mut upper = i128::MAX;
    let mut max_rtt = 0u64;
    let mut min_offset = syncs[0].0;
    let mut max_offset = syncs[0].0;
    for (sync_offset, _sync_error, rtt) in &syncs {
        let offset = *sync_offset as i128;
        let bound = (*rtt as i128 + 1) / 2;
        lower = lower.max(offset - bound);
        upper = upper.min(offset + bound);
        max_rtt = max_rtt.max(*rtt);
        min_offset = min_offset.min(*sync_offset);
        max_offset = max_offset.max(*sync_offset);
    }
    if lower > upper {
        return Err(format!(
            "clock_sync bound intervals do not intersect ({lower} > {upper})"
        ));
    }
    let sum = lower + upper;
    let offset = if sum >= 0 { sum / 2 } else { -((-sum + 1) / 2) };
    let offset_i64 = i64::try_from(offset).map_err(|_| "clock offset overflow")?;
    let error = (offset - lower)
        .max(upper - offset)
        .try_into()
        .unwrap_or(u64::MAX);
    Ok(ClockSummary {
        syncs: syncs.len() as u64,
        offset_ns: offset_i64,
        clock_error_ns: error,
        max_sync_rtt_ns: max_rtt,
        drift_ns: max_offset.saturating_sub(min_offset),
        required_for_real: true,
    })
}

/// Reconcile a generator main journal and an independent receiver journal.
/// Structural/truncation problems are INVALID; detected accounting or timing
/// corruption is FAIL; unresolved UNKNOWN outcomes are INCONCLUSIVE; a clean
/// complete match is PASS.
pub fn reconcile(main: &[M0bEvent], observed: &[M0bEvent]) -> M0bVerdict {
    let main_meta = match start_meta(main, "generator", &["generator", "synthetic"]) {
        Ok(meta) => meta,
        Err(reason) => return invalid_verdict("unknown", reason),
    };
    let obs_meta = match start_meta(observed, "receiver", &["receiver", "synthetic"]) {
        Ok(meta) => meta,
        Err(reason) => return invalid_verdict(&main_meta.data_class, reason),
    };
    if main_meta.data_class != obs_meta.data_class {
        return invalid_verdict(
            &main_meta.data_class,
            "generator/receiver data_class mismatch",
        );
    }
    if main_meta.config != obs_meta.config {
        return invalid_verdict(&main_meta.data_class, "generator/receiver config mismatch");
    }
    if main_meta.plan_digest != obs_meta.plan_digest {
        return invalid_verdict(
            &main_meta.data_class,
            "generator/receiver plan_digest mismatch",
        );
    }
    let config = main_meta.config.clone();
    let expected_plan = match plan(&config) {
        Ok(plan) => plan,
        Err(reason) => return invalid_verdict(&main_meta.data_class, reason),
    };
    if expected_plan.plan_digest != main_meta.plan_digest {
        return invalid_verdict(
            &main_meta.data_class,
            "run_start plan_digest does not match deterministic plan",
        );
    }
    let clock = match clock_summary(main, &main_meta.data_class) {
        Ok(clock) => clock,
        Err(reason) => return invalid_verdict(&main_meta.data_class, reason),
    };
    for event in observed {
        if matches!(
            event,
            M0bEvent::ClockSync { .. } | M0bEvent::Scheduled { .. }
        ) {
            return invalid_verdict(
                &main_meta.data_class,
                "receiver journal contains generator-only event",
            );
        }
    }
    let _ = (&main_meta.role, &obs_meta.role);
    let planned: BTreeMap<u64, &PlannedMessage> =
        expected_plan.messages.iter().map(|m| (m.id, m)).collect();
    let mut counts = M0bCounts {
        scheduled: planned.len() as u64,
        expected_pairs: expected_plan
            .messages
            .iter()
            .map(|m| m.recipients.len() as u64)
            .sum(),
        ..Default::default()
    };
    let mut failures: BTreeSet<String> = BTreeSet::new();
    let mut inconclusive: BTreeSet<String> = BTreeSet::new();
    let mut fail = |tag: &str| {
        failures.insert(tag.to_string());
    };
    // --- Main journal stages ---
    let mut scheduled_seen: BTreeSet<u64> = BTreeSet::new();
    let mut attempts: BTreeMap<(u64, u64), u64> = BTreeMap::new(); // (id,attempt) -> t1
    let mut attempted_ids: BTreeSet<u64> = BTreeSet::new();
    let mut sends: BTreeMap<(u64, u64), u64> = BTreeMap::new(); // (id,attempt) -> t2
    let mut sent_ids: BTreeSet<u64> = BTreeSet::new();
    let mut outcomes: BTreeMap<(u64, u64), (PublishOutcome, Option<u64>)> = BTreeMap::new();
    let mut outcome_ids: BTreeMap<u64, BTreeSet<PublishOutcome>> = BTreeMap::new();
    let mut lateness_values: Vec<u64> = Vec::new();
    let mut send_duration_values: Vec<u64> = Vec::new();
    let mut ack_latency_values: Vec<u64> = Vec::new();
    let mut max_lateness = 0u64;
    for event in main.iter().skip(1) {
        match event {
            M0bEvent::RunStart { .. }
            | M0bEvent::ClockSync { .. }
            | M0bEvent::Received { .. }
            | M0bEvent::ConsumerAck { .. }
            | M0bEvent::UnexpectedFrame { .. }
            | M0bEvent::RunEnd { .. } => {}
            M0bEvent::Error { message, .. } => {
                fail("generator_error");
                let _ = message;
            }
            M0bEvent::Scheduled {
                id,
                publisher,
                recipients,
                digest,
                payload_bytes,
                t0_ns,
            } => {
                counts.scheduled_events += 1;
                let Some(plan_item) = planned.get(id) else {
                    counts.plan_mismatches += 1;
                    fail("scheduled_id_not_in_plan");
                    continue;
                };
                if !scheduled_seen.insert(*id) {
                    counts.plan_mismatches += 1;
                    fail("duplicate_scheduled_id");
                }
                if publisher != &plan_item.publisher
                    || recipients != &plan_item.recipients
                    || digest != &plan_item.digest
                    || payload_bytes != &plan_item.payload_bytes
                    || t0_ns != &plan_item.t0_ns
                {
                    counts.plan_mismatches += 1;
                    fail("scheduled_event_differs_from_deterministic_plan");
                }
            }
            M0bEvent::Attempted { id, attempt, t1_ns } => {
                let Some(plan_item) = planned.get(id) else {
                    counts.plan_mismatches += 1;
                    fail("attempt_id_not_in_plan");
                    continue;
                };
                if attempts.contains_key(&(*id, *attempt)) {
                    counts.plan_mismatches += 1;
                    fail("duplicate_attempt_key");
                    continue;
                }
                if *t1_ns < plan_item.t0_ns {
                    counts.timing_violations += 1;
                    fail("attempt_before_scheduled_time");
                } else {
                    let late = *t1_ns - plan_item.t0_ns;
                    max_lateness = max_lateness.max(late);
                    lateness_values.push(late);
                    if late > config.max_generator_lateness_ns {
                        counts.schedule_late += 1;
                        fail("generator_schedule_late");
                    }
                }
                attempts.insert((*id, *attempt), *t1_ns);
                attempted_ids.insert(*id);
                counts.attempts += 1;
            }
            M0bEvent::Sent { id, attempt, t2_ns } => {
                let Some(t1_ns) = attempts.get(&(*id, *attempt)) else {
                    fail("sent_without_attempt");
                    continue;
                };
                if sends.contains_key(&(*id, *attempt)) {
                    fail("duplicate_sent_key");
                    continue;
                }
                if *t2_ns < *t1_ns {
                    counts.timing_violations += 1;
                    fail("sent_before_attempt");
                } else {
                    send_duration_values.push(*t2_ns - *t1_ns);
                }
                sends.insert((*id, *attempt), *t2_ns);
                sent_ids.insert(*id);
                counts.sent_attempts += 1;
            }
            M0bEvent::Outcome {
                id,
                attempt,
                outcome,
                ta_ns,
            } => {
                let Some(t2_ns) = sends.get(&(*id, *attempt)) else {
                    fail("outcome_without_sent");
                    continue;
                };
                if outcomes.contains_key(&(*id, *attempt)) {
                    counts.duplicate_outcomes += 1;
                    fail("duplicate_outcome");
                    continue;
                }
                if let Some(ta) = ta_ns {
                    if *ta < *t2_ns {
                        counts.timing_violations += 1;
                        fail("outcome_before_sent");
                    } else {
                        ack_latency_values.push(*ta - *t2_ns);
                    }
                } else if !matches!(outcome, PublishOutcome::Unknown) {
                    fail("known_outcome_without_ta");
                }
                outcomes.insert((*id, *attempt), (*outcome, *ta_ns));
                outcome_ids.entry(*id).or_default().insert(*outcome);
                counts.outcomes += 1;
                match outcome {
                    PublishOutcome::Admitted => counts.admitted_outcomes += 1,
                    PublishOutcome::CommittedLocal => counts.committed_local_outcomes += 1,
                    PublishOutcome::CommittedQuorum => counts.committed_quorum_outcomes += 1,
                    PublishOutcome::Rejected => counts.rejected += 1,
                    PublishOutcome::Unknown => counts.unknown += 1,
                    PublishOutcome::PublishedUnconfirmed => counts.published_unconfirmed += 1,
                }
            }
        }
    }
    if counts.scheduled_events as usize != expected_plan.messages.len()
        || scheduled_seen.len() != planned.len()
    {
        fail("scheduled_set_incomplete_or_extra");
    }
    counts.attempted = attempted_ids.len() as u64;
    counts.sent = sent_ids.len() as u64;
    for id in planned.keys() {
        if !attempted_ids.contains(id) {
            counts.missing_attempts += 1;
        }
        if !sent_ids.contains(id) {
            counts.missing_sent += 1;
        }
        if !outcome_ids.contains_key(id) {
            counts.missing_outcomes += 1;
        }
    }
    for (id, attempt) in attempts.keys() {
        if !sends.contains_key(&(*id, *attempt)) {
            counts.missing_sent += 1;
            fail("attempt_without_sent");
        }
    }
    for (id, attempt) in sends.keys() {
        if !outcomes.contains_key(&(*id, *attempt)) {
            counts.missing_outcomes += 1;
            fail("sent_without_outcome");
        }
    }
    if counts.missing_attempts > 0 {
        fail("scheduled_id_not_attempted");
    }
    if counts.missing_outcomes > 0 {
        fail("incomplete_outcomes");
    }
    // Per-ID unique outcome counts.
    for outcomes_for_id in outcome_ids.values() {
        if outcomes_for_id.contains(&PublishOutcome::Admitted) {
            counts.admitted += 1;
        }
        if outcomes_for_id.contains(&PublishOutcome::CommittedLocal) {
            counts.committed_local += 1;
        }
        if outcomes_for_id.contains(&PublishOutcome::CommittedQuorum) {
            counts.committed_quorum += 1;
        }
    }
    let accepted_id = |id: u64| -> bool {
        outcome_ids.get(&id).is_some_and(|set| {
            set.contains(&PublishOutcome::Admitted)
                || set.contains(&PublishOutcome::CommittedLocal)
                || set.contains(&PublishOutcome::CommittedQuorum)
        })
    };
    let unknown_id = |id: u64| -> bool {
        outcome_ids
            .get(&id)
            .is_some_and(|set| set.contains(&PublishOutcome::Unknown))
    };
    // Choose a t2 for delivery latency accounting: latest sent attempt of a
    // known accepted outcome, else the latest sent attempt for the ID.
    let mut delivery_attempt: BTreeMap<u64, u64> = BTreeMap::new();
    for ((id, attempt), _) in &sends {
        let outcome = outcomes.get(&(*id, *attempt)).map(|o| o.0);
        let accepted = matches!(
            outcome,
            Some(
                PublishOutcome::Admitted
                    | PublishOutcome::CommittedLocal
                    | PublishOutcome::CommittedQuorum
            )
        );
        let prior = delivery_attempt.get(id).copied();
        let prior_accepted = prior.is_some_and(|p| {
            matches!(
                outcomes.get(&(*id, p)).map(|o| o.0),
                Some(
                    PublishOutcome::Admitted
                        | PublishOutcome::CommittedLocal
                        | PublishOutcome::CommittedQuorum
                )
            )
        });
        if prior.is_none()
            || (accepted && !prior_accepted)
            || (accepted == prior_accepted && *attempt >= prior.unwrap())
        {
            delivery_attempt.insert(*id, *attempt);
        }
    }
    // --- Receiver journal ---
    let mut observed_received_pairs: BTreeMap<(u64, usize), u64> = BTreeMap::new(); // pair -> raw tr
    let mut consumer_ack_seen: BTreeSet<(u64, usize)> = BTreeSet::new();
    let mut seen_any: BTreeSet<(u64, usize)> = BTreeSet::new();
    let mut valid_pairs: BTreeSet<(u64, usize)> = BTreeSet::new();
    let mut e2e_values: Vec<u64> = Vec::new();
    let mut full_values: Vec<u64> = Vec::new();
    let mut tc_minus_tr_values: Vec<u64> = Vec::new();
    let mut tc_minus_t2_values: Vec<u64> = Vec::new();
    let mut max_e2e = 0u64;
    let mut received_frame_count = 0u64;
    for event in observed.iter().skip(1) {
        match event {
            M0bEvent::Received {
                id,
                publisher,
                recipient,
                tr_local_ns,
                digest,
                payload_bytes,
                identity_ok,
            } => {
                counts.delivery_events += 1;
                received_frame_count += 1;
                let Some(id) = id else {
                    counts.malformed_payloads += 1;
                    counts.corrupt += 1;
                    fail("received_payload_without_identity");
                    continue;
                };
                let Some(plan_item) = planned.get(id) else {
                    counts.unexpected += 1;
                    fail("received_unexpected_message_id");
                    continue;
                };
                if !plan_item.recipients.contains(recipient) {
                    counts.unexpected += 1;
                    fail("received_unexpected_recipient");
                    continue;
                }
                let pair = (*id, *recipient);
                if !seen_any.insert(pair) {
                    counts.duplicates += 1;
                    fail("duplicate_receipt");
                }
                let identity_and_meta_ok = *identity_ok
                    && *publisher == Some(plan_item.publisher)
                    && *payload_bytes == plan_item.payload_bytes;
                if !identity_and_meta_ok {
                    counts.malformed_payloads += 1;
                    counts.corrupt += 1;
                    fail("received_identity_or_size_mismatch");
                    continue;
                }
                if digest != &plan_item.digest {
                    counts.corrupt += 1;
                    fail("corrupt_receipt_digest");
                    continue;
                }
                if !valid_pairs.insert(pair) {
                    // Already counted duplicate above on repeat.
                    continue;
                }
                observed_received_pairs.insert(pair, *tr_local_ns);
                let tr_adj = *tr_local_ns as i128 - clock.offset_ns as i128;
                let Some((id_attempt, t2_ns)) = delivery_attempt
                    .get(id)
                    .map(|a| ((*id, *a), sends[&(*id, *a)]))
                else {
                    counts.delivery_without_send += 1;
                    fail("delivery_without_send");
                    continue;
                };
                let _ = id_attempt;
                let delta = tr_adj - t2_ns as i128;
                if delta < 0 {
                    let gap = delta.unsigned_abs() as u64;
                    if gap <= clock.clock_error_ns {
                        counts.timing_ambiguous += 1;
                        inconclusive.insert("delivery_timestamp_within_clock_error".into());
                    } else {
                        counts.timing_violations += 1;
                        fail("delivery_before_send");
                    }
                    continue;
                }
                let e2e = u64::try_from(delta).unwrap_or(u64::MAX);
                max_e2e = max_e2e.max(e2e);
                e2e_values.push(e2e);
                let t0 = plan_item.t0_ns;
                if tr_adj >= t0 as i128 {
                    full_values.push((tr_adj - t0 as i128) as u64);
                } else {
                    counts.timing_violations += 1;
                    fail("delivery_before_schedule");
                }
                if e2e > config.max_delivery_latency_ns {
                    if e2e.saturating_sub(clock.clock_error_ns) <= config.max_delivery_latency_ns {
                        counts.timing_ambiguous += 1;
                        inconclusive.insert("delivery_latency_boundary_ambiguous".into());
                    } else {
                        counts.late_delivery += 1;
                        fail("late_delivery");
                    }
                }
            }
            M0bEvent::UnexpectedFrame {
                recipient,
                tr_local_ns,
                ..
            } => {
                counts.delivery_events += 1;
                received_frame_count += 1;
                counts.unexpected += 1;
                fail("unexpected_frame");
                let _ = (recipient, tr_local_ns);
            }
            M0bEvent::ConsumerAck {
                id,
                recipient,
                tc_local_ns,
                ..
            } => {
                let Some(id) = id else {
                    counts.consumer_ack_errors += 1;
                    fail("consumer_ack_without_identity");
                    continue;
                };
                if !observed_received_pairs.contains_key(&(*id, *recipient)) {
                    counts.consumer_ack_errors += 1;
                    fail("consumer_ack_without_valid_receipt");
                    continue;
                }
                if !consumer_ack_seen.insert((*id, *recipient)) {
                    // A repeated delivery may legitimately repeat its consumer ACK;
                    // duplicate delivery itself is already counted separately.
                    continue;
                }
                counts.consumer_acks += 1;
                let tr_raw = observed_received_pairs[&(*id, *recipient)];
                if *tc_local_ns < tr_raw {
                    counts.timing_violations += 1;
                    fail("consumer_ack_before_receipt");
                    continue;
                }
                tc_minus_tr_values.push(*tc_local_ns - tr_raw);
                if let Some(attempt) = delivery_attempt.get(id) {
                    let t2 = sends[&(*id, *attempt)];
                    let tc_adj = *tc_local_ns as i128 - clock.offset_ns as i128;
                    let delta = tc_adj - t2 as i128;
                    if delta < 0 {
                        if delta.unsigned_abs() as u64 <= clock.clock_error_ns {
                            counts.timing_ambiguous += 1;
                            inconclusive.insert("consumer_ack_within_clock_error".into());
                        } else {
                            counts.timing_violations += 1;
                            fail("consumer_ack_before_send");
                        }
                    } else {
                        tc_minus_t2_values.push(delta as u64);
                    }
                }
            }
            M0bEvent::Error { .. } => {
                fail("receiver_error");
            }
            M0bEvent::RunStart { .. }
            | M0bEvent::Scheduled { .. }
            | M0bEvent::Attempted { .. }
            | M0bEvent::Sent { .. }
            | M0bEvent::Outcome { .. }
            | M0bEvent::ClockSync { .. } => {}
            M0bEvent::RunEnd {
                frames_expected,
                frames_received,
                ..
            } => {
                if let Some(expected) = frames_expected {
                    if *expected != counts.expected_pairs {
                        fail("receiver_frames_expected_mismatch");
                    }
                }
                if let Some(received) = frames_received {
                    if *received != received_frame_count {
                        fail("receiver_frames_received_mismatch");
                    }
                }
            }
        }
    }
    counts.unique_delivered = valid_pairs.len() as u64;
    for pair in expected_pairs_for(&expected_plan) {
        if valid_pairs.contains(&pair) {
            continue;
        }
        counts.missing_pairs += 1;
        let id = pair.0;
        if accepted_id(id) {
            counts.missing_admitted_pairs += 1;
        } else if unknown_id(id) {
            counts.missing_unknown_pairs += 1;
            inconclusive.insert("unknown_outcome_missing_delivery".into());
        } else {
            counts.missing_other_pairs += 1;
        }
    }
    if counts.missing_admitted_pairs > 0 {
        fail("missing_delivery_for_accepted_publication");
    }
    if counts.missing_other_pairs > 0 {
        fail("missing_delivery_for_non_unknown_publication");
    }
    if counts.corrupt > 0 {
        fail("corrupt_receipts");
    }
    if counts.duplicates > 0 {
        fail("duplicate_receipts");
    }
    if counts.unexpected > 0 {
        fail("unexpected_deliveries");
    }
    if counts.unknown > 0 {
        inconclusive.insert("unknown_outcomes_present".into());
    }
    if counts.timing_ambiguous > 0 || counts.delivery_without_send > 0 {
        if counts.delivery_without_send > 0 {
            fail("delivery_without_sent_message");
        }
    }
    let mut metrics = BTreeMap::new();
    metrics.insert(
        "t1_minus_t0_ns".to_string(),
        summarize_metric(&lateness_values),
    );
    metrics.insert(
        "t2_minus_t1_ns".to_string(),
        summarize_metric(&send_duration_values),
    );
    metrics.insert(
        "ta_minus_t2_ns".to_string(),
        summarize_metric(&ack_latency_values),
    );
    metrics.insert("tr_minus_t2_ns".to_string(), summarize_metric(&e2e_values));
    metrics.insert("tr_minus_t0_ns".to_string(), summarize_metric(&full_values));
    metrics.insert(
        "tc_minus_tr_ns".to_string(),
        summarize_metric(&tc_minus_tr_values),
    );
    metrics.insert(
        "tc_minus_t2_ns".to_string(),
        summarize_metric(&tc_minus_t2_values),
    );
    let mut reasons: Vec<String> = Vec::new();
    for (tag, count) in [
        ("corrupt", counts.corrupt),
        ("duplicate", counts.duplicates),
        ("missing_pairs", counts.missing_pairs),
        ("missing_admitted_pairs", counts.missing_admitted_pairs),
        ("missing_unknown_pairs", counts.missing_unknown_pairs),
        ("missing_other_pairs", counts.missing_other_pairs),
        ("unexpected", counts.unexpected),
        ("malformed_payloads", counts.malformed_payloads),
        ("unknown_outcomes", counts.unknown),
        ("schedule_late", counts.schedule_late),
        ("late_delivery", counts.late_delivery),
        ("timing_violations", counts.timing_violations),
        ("timing_ambiguous", counts.timing_ambiguous),
        ("missing_attempts", counts.missing_attempts),
        ("missing_sent", counts.missing_sent),
        ("missing_outcomes", counts.missing_outcomes),
        ("duplicate_outcomes", counts.duplicate_outcomes),
        ("consumer_ack_errors", counts.consumer_ack_errors),
        ("plan_mismatches", counts.plan_mismatches),
    ] {
        if count > 0 {
            reasons.push(format!("{tag}={count}"));
        }
    }
    for tag in &failures {
        reasons.push(format!("fail:{tag}"));
    }
    for tag in &inconclusive {
        reasons.push(format!("unknown:{tag}"));
    }
    reasons.sort();
    reasons.dedup();
    let verdict = if !failures.is_empty() {
        "FAIL"
    } else if !inconclusive.is_empty() {
        "INCONCLUSIVE"
    } else {
        "PASS"
    };
    M0bVerdict {
        verdict: verdict.to_string(),
        data_class: main_meta.data_class.clone(),
        reasons,
        counts,
        metrics,
        clock,
        plan_digest: Some(expected_plan.plan_digest),
        max_generator_lateness_ns: Some(config.max_generator_lateness_ns),
        max_delivery_latency_ns: Some(config.max_delivery_latency_ns),
        max_observed_lateness_ns: (!lateness_values.is_empty()).then_some(max_lateness),
        max_observed_e2e_ns: (!e2e_values.is_empty()).then_some(max_e2e),
    }
}

fn expected_pairs_for(plan: &Plan) -> Vec<(u64, usize)> {
    let mut result = Vec::new();
    for message in &plan.messages {
        for recipient in &message.recipients {
            result.push((message.id, *recipient));
        }
    }
    result
}

/// Independent deterministic payload reconstruction helper used by callers that
/// need to compare an actual received payload with the planned bytes.
pub fn expected_payload_identity(bytes: &[u8]) -> Result<(u64, usize), String> {
    payload_identity(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(messages: usize, recipients: usize) -> WorkloadConfig {
        WorkloadConfig {
            seed: 42,
            messages,
            recipients,
            payload_bytes: 256,
            rate: 100,
            interval_ns: 10_000_000,
            first_t0_ns: 50_000_000,
            publishers: 1,
            max_generator_lateness_ns: 5_000_000,
            max_delivery_latency_ns: 100_000_000,
        }
    }
    fn start(
        run: &str,
        role: &str,
        config: &WorkloadConfig,
        plan: &Plan,
        data_class: &str,
    ) -> M0bEvent {
        M0bEvent::RunStart {
            run: run.into(),
            role: role.into(),
            data_class: data_class.into(),
            fault: "none".into(),
            plan_digest: plan.plan_digest.clone(),
            config: config.clone(),
            at_local_ns: 0,
        }
    }
    fn clean_pair(config: &WorkloadConfig, data_class: &str) -> (Vec<M0bEvent>, Vec<M0bEvent>) {
        let plan = plan(config).unwrap();
        let mut main = vec![start("r", "generator", config, &plan, data_class)];
        let mut observed = vec![start("r", "receiver", config, &plan, data_class)];
        for m in &plan.messages {
            main.push(M0bEvent::Scheduled {
                id: m.id,
                publisher: m.publisher,
                recipients: m.recipients.clone(),
                digest: m.digest.clone(),
                payload_bytes: m.payload_bytes,
                t0_ns: m.t0_ns,
            });
            let t1 = m.t0_ns + 10;
            let t2 = t1 + 10;
            main.push(M0bEvent::Attempted {
                id: m.id,
                attempt: 0,
                t1_ns: t1,
            });
            main.push(M0bEvent::Sent {
                id: m.id,
                attempt: 0,
                t2_ns: t2,
            });
            for r in &m.recipients {
                let tr = t2 + 20;
                observed.push(M0bEvent::Received {
                    id: Some(m.id),
                    publisher: Some(m.publisher),
                    recipient: *r,
                    tr_local_ns: tr,
                    digest: m.digest.clone(),
                    payload_bytes: m.payload_bytes,
                    identity_ok: true,
                });
                observed.push(M0bEvent::ConsumerAck {
                    id: Some(m.id),
                    recipient: *r,
                    tc_local_ns: tr + 5,
                    group: "control".into(),
                    generation: 1,
                });
            }
            main.push(M0bEvent::Outcome {
                id: m.id,
                attempt: 0,
                outcome: PublishOutcome::Admitted,
                ta_ns: Some(t2 + 30),
            });
        }
        main.push(M0bEvent::RunEnd {
            at_local_ns: 100_000_000,
            frames_expected: None,
            frames_received: None,
            note: None,
        });
        observed.push(M0bEvent::RunEnd {
            at_local_ns: 100_000_000,
            frames_expected: Some((config.messages * config.recipients) as u64),
            frames_received: Some((config.messages * config.recipients) as u64),
            note: None,
        });
        (main, observed)
    }

    #[test]
    fn deterministic_plan_identity_recipients_and_digest_are_fixed() {
        let config = config(3, 2);
        let first = plan(&config).unwrap();
        let second = plan(&config).unwrap();
        assert_eq!(first, second);
        assert_eq!(first.messages.len(), 3);
        assert_eq!(first.messages[0].id, 0);
        assert_eq!(first.messages[0].recipients, vec![0, 1]);
        assert_eq!(first.messages[1].publisher, 0);
        assert_eq!(first.messages[1].t0_ns, 60_000_000);
        let payload_bytes = payload(config.seed, 0, 0, 256);
        assert_eq!(first.messages[0].digest, digest(&payload_bytes));
        assert_eq!(payload_identity(&payload_bytes).unwrap(), (0, 0));
        assert_eq!(first.plan_digest.len(), 64);
        let mut other = config.clone();
        other.seed = 43;
        assert_ne!(plan(&other).unwrap().plan_digest, first.plan_digest);
    }

    #[test]
    fn raw_nearest_rank_and_hdr_bounds_boundaries_and_overflow() {
        let values: Vec<u64> = (1..=1000).collect();
        assert_eq!(nearest_rank(&values, 50, 100), Some(500));
        assert_eq!(nearest_rank(&values, 95, 100), Some(950));
        assert_eq!(nearest_rank(&values, 99, 100), Some(990));
        assert_eq!(nearest_rank(&values, 999, 1000), Some(999));
        assert_eq!(nearest_rank(&values, 1000, 1000), Some(1000));
        assert_eq!(nearest_rank(&[], 99, 100), None);
        let shifted: Vec<u64> = values.iter().map(|v| v + 5_000_000).collect();
        assert_eq!(nearest_rank(&shifted, 99, 100), Some(5_000_990));
        let config = HdrConfig::new(3, 1, 10_000_000).unwrap();
        let mut histogram = HdrHistogram::new(config).unwrap();
        for v in &values {
            histogram.record(*v);
        }
        let q99 = histogram.quantile_info(99, 100).unwrap();
        assert_eq!(q99.value_ns, Some(990));
        assert_eq!((q99.lower_ns, q99.upper_ns), (Some(990), Some(990)));
        assert_eq!(histogram.overflow_count, 0);
        for v in [0u64, 1, 2047, 2048, 4095, 4096] {
            let index = histogram.index_for(v);
            let (rep, low, high) = histogram.representative(index);
            assert!(low <= v && v <= high && low <= rep && rep <= high, "{v}");
        }
        histogram.record(10_000_001);
        assert_eq!(histogram.overflow_count, 1);
        let max = histogram.quantile_info(1000, 1000).unwrap();
        assert!(max.overflow);
        assert_eq!(max.value_ns, None);
        let mut tiny = HdrHistogram::new(HdrConfig::new(2, 64, 1000).unwrap()).unwrap();
        tiny.record(32);
        assert_eq!(tiny.underflow_count, 1);
        assert!(tiny.quantile_info(100, 100).unwrap().underflow);
        assert!(HdrConfig::new(0, 1, 10).is_err());
        assert!(HdrConfig::new(3, 3, 10).is_err());
        assert!(HdrConfig::new(3, 1, 0).is_err());
    }

    #[test]
    fn clean_run_passes_and_reports_independent_stage_metrics() {
        let config = config(10, 2);
        let (main, observed) = clean_pair(&config, "synthetic");
        let verdict = reconcile(&main, &observed);
        assert_eq!(verdict.verdict, "PASS", "{:?}", verdict.reasons);
        assert_eq!(verdict.counts.scheduled, 10);
        assert_eq!(verdict.counts.attempted, 10);
        assert_eq!(verdict.counts.sent, 10);
        assert_eq!(verdict.counts.admitted, 10);
        assert_eq!(verdict.counts.unique_delivered, 20);
        assert_eq!(verdict.counts.missing_pairs, 0);
        assert_eq!(verdict.counts.delivery_events, 20);
        assert_eq!(verdict.metrics["t1_minus_t0_ns"].p99_ns, Some(10));
        assert_eq!(verdict.metrics["t2_minus_t1_ns"].p99_ns, Some(10));
        assert_eq!(verdict.metrics["ta_minus_t2_ns"].p99_ns, Some(30));
        assert_eq!(verdict.metrics["tr_minus_t2_ns"].p99_ns, Some(20));
        assert_eq!(verdict.metrics["tc_minus_tr_ns"].p99_ns, Some(5));
        assert_eq!(verdict.metrics["tr_minus_t0_ns"].count, 20);
        assert_eq!(verdict.metrics["tc_minus_t2_ns"].count, 20);
    }

    #[test]
    fn exact_1000_replacement_is_detected_with_999_unique_one_duplicate_one_missing() {
        let config = config(100, 10);
        let (main, mut observed) = clean_pair(&config, "synthetic");
        // Remove the last expected pair (id 99, recipient 9) and duplicate (id 0, recipient 0).
        let position = observed
            .iter()
            .position(|e| {
                matches!(
                    e,
                    M0bEvent::Received {
                        id: Some(99),
                        recipient: 9,
                        ..
                    }
                )
            })
            .unwrap();
        let duplicate = observed
            .iter()
            .find(|e| {
                matches!(
                    e,
                    M0bEvent::Received {
                        id: Some(0),
                        recipient: 0,
                        ..
                    }
                )
            })
            .unwrap()
            .clone();
        observed[position] = duplicate;
        let ack_position = observed
            .iter()
            .position(|e| {
                matches!(
                    e,
                    M0bEvent::ConsumerAck {
                        id: Some(99),
                        recipient: 9,
                        ..
                    }
                )
            })
            .unwrap();
        let duplicate_ack = observed
            .iter()
            .find(|e| {
                matches!(
                    e,
                    M0bEvent::ConsumerAck {
                        id: Some(0),
                        recipient: 0,
                        ..
                    }
                )
            })
            .unwrap()
            .clone();
        observed[ack_position] = duplicate_ack;
        // Keep the journal structurally complete.
        if let Some(M0bEvent::RunEnd {
            frames_received, ..
        }) = observed
            .iter_mut()
            .find(|e| matches!(e, M0bEvent::RunEnd { .. }))
        {
            *frames_received = Some(1000);
        }
        let verdict = reconcile(&main, &observed);
        assert_eq!(verdict.counts.delivery_events, 1000);
        assert_eq!(verdict.counts.unique_delivered, 999);
        assert_eq!(verdict.counts.duplicates, 1);
        assert_eq!(verdict.counts.missing_pairs, 1);
        assert_eq!(verdict.verdict, "FAIL");
    }

    #[test]
    fn corrupted_duplicate_foreign_missing_and_timing_vectors_are_rejected() {
        let config = config(2, 2);
        // Corrupt digest.
        let (main, mut observed) = clean_pair(&config, "synthetic");
        if let M0bEvent::Received { digest, .. } = observed
            .iter_mut()
            .find(|e| matches!(e, M0bEvent::Received { .. }))
            .unwrap()
        {
            *digest = "0".repeat(64);
        }
        let verdict = reconcile(&main, &observed);
        assert_eq!(verdict.verdict, "FAIL");
        assert_eq!(verdict.counts.corrupt, 1);
        // Foreign recipient.
        let (main, mut observed) = clean_pair(&config, "synthetic");
        if let M0bEvent::Received { recipient, .. } = observed
            .iter_mut()
            .find(|e| matches!(e, M0bEvent::Received { .. }))
            .unwrap()
        {
            *recipient = 7;
        }
        let verdict = reconcile(&main, &observed);
        assert_eq!(verdict.verdict, "FAIL");
        assert_eq!(verdict.counts.unexpected, 1);
        // Delivery before send on same clock.
        let (main, mut observed) = clean_pair(&config, "synthetic");
        if let M0bEvent::Received { tr_local_ns, .. } = observed
            .iter_mut()
            .find(|e| matches!(e, M0bEvent::Received { .. }))
            .unwrap()
        {
            *tr_local_ns = 1;
        }
        let verdict = reconcile(&main, &observed);
        assert_eq!(verdict.verdict, "FAIL");
        assert!(verdict.counts.timing_violations >= 1);
    }

    #[test]
    fn unknown_outcome_is_honest_and_truncation_is_invalid() {
        let config = config(2, 1);
        let (mut main, observed) = clean_pair(&config, "synthetic");
        for event in &mut main {
            if let M0bEvent::Outcome { outcome, ta_ns, .. } = event {
                *outcome = PublishOutcome::Unknown;
                *ta_ns = None;
            }
        }
        let verdict = reconcile(&main, &observed);
        assert_eq!(verdict.verdict, "INCONCLUSIVE");
        assert_eq!(verdict.counts.unknown, 2);
        assert_eq!(verdict.counts.admitted, 0);
        let (_, mut observed) = clean_pair(&config, "synthetic");
        observed.pop();
        let verdict = reconcile(&main, &observed);
        assert_eq!(verdict.verdict, "INVALID");
    }
}
