//! D-01 mixed-QoS event evidence and independent replay oracle.
//!
//! The generator writes class-specific JSONL events from one monotonic origin. Replay
//! never trusts a live aggregate: it re-derives outcomes from the events and then
//! cross-checks durable acknowledgements against persisted Q1 WAL records, persisted
//! Q2 voter states and durable consumer cursors supplied by the external runner.
#![forbid(unsafe_code)]

use super::LatencyDistribution;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

const MAX_EVENT_LINE: u64 = 64 * 1024;
const MAX_EVENT_RECORDS: usize = 2_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Lane {
    Q0,
    Q1,
    Q2,
}

impl Lane {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Q0 => "q0",
            Self::Q1 => "q1",
            Self::Q2 => "q2",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AckKind {
    Admitted,
    CommittedLocal,
    CommittedQuorum,
    Rejected,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LaneConfig {
    pub publishers: usize,
    pub subscribers: usize,
    pub rate: u64,
    pub payload_bytes: usize,
}

impl Default for LaneConfig {
    fn default() -> Self {
        Self {
            publishers: 1,
            subscribers: 1,
            rate: 0,
            payload_bytes: 256,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DurableLaneConfig {
    pub publishers: usize,
    pub rate: u64,
    pub payload_bytes: usize,
    pub topic: String,
    pub tenant_id: u64,
    pub topic_id: u64,
    pub partition_id: u32,
    pub incarnation: u64,
    pub ownership_epoch: u64,
    pub producer_base: u64,
    pub producer_epoch: u64,
    pub group_id: u64,
    pub max_messages: u32,
    pub max_bytes: u32,
}

impl Default for DurableLaneConfig {
    fn default() -> Self {
        Self {
            publishers: 1,
            rate: 0,
            payload_bytes: 256,
            topic: "durable".into(),
            tenant_id: 1,
            topic_id: 3,
            partition_id: 0,
            incarnation: 42,
            ownership_epoch: 7,
            producer_base: 100_000,
            producer_epoch: 0,
            group_id: 9001,
            max_messages: 64,
            max_bytes: 65536,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunConfig {
    pub seed: u64,
    pub warmup_secs: f64,
    pub steady_secs: f64,
    pub drain_ms: u64,
    pub max_inflight: usize,
    pub q0_topic: String,
    pub q0: LaneConfig,
    pub q1: DurableLaneConfig,
    pub q2: DurableLaneConfig,
    pub q2_voters: usize,
    pub q2_healthy: bool,
    /// Q0 pressure points reconcile rejects/shed/missing copies as pressure
    /// evidence. They are never reported as a sustainable sample.
    #[serde(default)]
    pub q0_allow_pressure: bool,
}

impl Default for RunConfig {
    fn default() -> Self {
        Self {
            seed: 42,
            warmup_secs: 1.0,
            steady_secs: 3.0,
            drain_ms: 3000,
            max_inflight: 128,
            q0_topic: "demo".into(),
            q0: LaneConfig::default(),
            q1: DurableLaneConfig::default(),
            q2: DurableLaneConfig {
                topic: "durable-q2".into(),
                topic_id: 4,
                ownership_epoch: 5,
                producer_base: 200_000,
                group_id: 9002,
                ..DurableLaneConfig::default()
            },
            q2_voters: 3,
            q2_healthy: true,
            q0_allow_pressure: false,
        }
    }
}

impl RunConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.warmup_secs.is_finite()
            || self.warmup_secs < 0.0
            || self.warmup_secs > 60.0
            || !self.steady_secs.is_finite()
            || self.steady_secs <= 0.0
            || self.steady_secs > 60.0
            || self.drain_ms > 60_000
            || self.max_inflight == 0
            || self.max_inflight > 4096
            || self.q0_topic.is_empty()
            || self.q0_topic.len() > 255
        {
            return Err("invalid D-01 timing, queue or topic configuration".into());
        }
        validate_lane("q0", &self.q0)?;
        validate_durable("q1", &self.q1)?;
        validate_durable("q2", &self.q2)?;
        if self.q2.rate > 0 && self.q2_voters != 3 {
            return Err("Q2 requires exactly three voters in this prototype".into());
        }
        for (name, cfg) in [("q1", &self.q1), ("q2", &self.q2)] {
            if cfg.rate > 0 && cfg.topic.is_empty() {
                return Err(format!("{name} topic is empty"));
            }
        }
        Ok(())
    }

    pub fn warmup_messages(&self, rate: u64) -> u64 {
        (self.warmup_secs * rate as f64).ceil() as u64
    }

    pub fn measured_messages(&self, rate: u64) -> u64 {
        (self.steady_secs * rate as f64).ceil() as u64
    }

    pub fn total_messages(&self, rate: u64) -> u64 {
        self.warmup_messages(rate) + self.measured_messages(rate)
    }
}

fn validate_lane(name: &str, cfg: &LaneConfig) -> Result<(), String> {
    if cfg.publishers == 0
        || cfg.publishers > 1000
        || cfg.subscribers > 4096
        || cfg.rate > 1_000_000
        || cfg.payload_bytes < 20
        || cfg.payload_bytes > 1024 * 1024
        || (cfg.rate == 0 && cfg.subscribers > 0 && cfg.publishers == 0)
    {
        return Err(format!("{name}: invalid bounded lane configuration"));
    }
    Ok(())
}

fn validate_durable(name: &str, cfg: &DurableLaneConfig) -> Result<(), String> {
    if cfg.publishers == 0
        || cfg.publishers > 1000
        || cfg.rate > 1_000_000
        || cfg.payload_bytes < 20
        || cfg.payload_bytes > 1024 * 1024
        || cfg.tenant_id == 0
        || cfg.topic_id == 0
        || cfg.incarnation == 0
        || cfg.producer_base == 0
        || cfg.group_id == 0
        || cfg.max_messages == 0
        || cfg.max_messages > 128
        || cfg.max_bytes < 128
        || cfg.max_bytes > 4 * 1024 * 1024
    {
        return Err(format!("{name}: invalid bounded durable configuration"));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum D01Event {
    RunStart {
        at_ns: u64,
        config: RunConfig,
    },
    Offer {
        lane: Lane,
        id: u64,
        publisher: usize,
        sequence: u64,
        measured: bool,
        scheduled_ns: u64,
        at_ns: u64,
        digest: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_id: Option<u64>,
    },
    Sent {
        lane: Lane,
        id: u64,
        at_ns: u64,
    },
    Ack {
        lane: Lane,
        id: u64,
        at_ns: u64,
        outcome: AckKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        offset: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        incarnation: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    Shed {
        lane: Lane,
        id: u64,
        at_ns: u64,
        reason: String,
    },
    Delivery {
        lane: Lane,
        id: u64,
        subscriber: usize,
        measured: bool,
        at_ns: u64,
        digest: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        offset: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        incarnation: Option<u64>,
    },
    ConsumerAck {
        lane: Lane,
        id: u64,
        subscriber: usize,
        at_ns: u64,
        offset: u64,
        incarnation: u64,
        generation: u64,
    },
    CursorObserved {
        lane: Lane,
        group_id: u64,
        generation: u64,
        next: u64,
        at_ns: u64,
    },
    Error {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lane: Option<Lane>,
        at_ns: u64,
        message: String,
    },
    RunEnd {
        at_ns: u64,
        outcome: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
}

impl D01Event {
    pub fn at_ns(&self) -> u64 {
        match self {
            Self::RunStart { at_ns, .. }
            | Self::Offer { at_ns, .. }
            | Self::Sent { at_ns, .. }
            | Self::Ack { at_ns, .. }
            | Self::Shed { at_ns, .. }
            | Self::Delivery { at_ns, .. }
            | Self::ConsumerAck { at_ns, .. }
            | Self::CursorObserved { at_ns, .. }
            | Self::Error { at_ns, .. }
            | Self::RunEnd { at_ns, .. } => *at_ns,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedRecord {
    pub offset: u64,
    pub message_id: u64,
    pub digest: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedCursor {
    pub group_id: u64,
    pub generation: u64,
    pub next: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedQ1 {
    pub records: Vec<PersistedRecord>,
    pub cursor: Option<PersistedCursor>,
    /// Total durable WAL records (messages, producer outcomes, ACKs and checkpoints)
    /// when the external runner can read the MANIFEST. The application cursor is
    /// bounded by this value, not by the message count.
    #[serde(default)]
    pub wal_records: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VoterState {
    pub node: u64,
    pub messages: Vec<PersistedRecord>,
    pub cursor: Option<PersistedCursor>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedQ2 {
    pub voters: Vec<VoterState>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Persisted {
    #[serde(default)]
    pub q1: Option<PersistedQ1>,
    #[serde(default)]
    pub q2: Option<PersistedQ2>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LaneReport {
    pub offered: u64,
    pub offered_measured: u64,
    pub offered_warmup: u64,
    pub sent: u64,
    pub admitted: u64,
    pub committed_local: u64,
    pub committed_quorum: u64,
    pub rejected: u64,
    pub unknown: u64,
    pub shed: u64,
    pub delivered: u64,
    pub delivered_measured: u64,
    pub delivered_warmup: u64,
    pub expected_measured_deliveries: u64,
    pub missing_measured_deliveries: u64,
    pub expected_warmup_deliveries: u64,
    pub missing_warmup_deliveries: u64,
    pub sustainable: bool,
    pub pressure_evidence: bool,
    pub duplicate_deliveries: u64,
    pub corrupt_deliveries: u64,
    pub unexpected_deliveries: u64,
    pub consumer_acked: u64,
    pub offer_span_secs: Option<f64>,
    pub offered_per_sec: Option<f64>,
    pub max_offer_lateness_ns: u64,
    pub late_offers: u64,
    pub ack_latency: LatencyDistribution,
    pub e2e_latency: LatencyDistribution,
    pub consumer_ack_latency: LatencyDistribution,
}

#[derive(Debug, Clone, Serialize)]
pub struct PersistedReport {
    pub q1_records: u64,
    pub q1_cursor: Option<u64>,
    pub q2_voters: u64,
    pub q2_min_messages: Option<u64>,
    pub q2_cursors: Vec<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct D01Report {
    pub schema: &'static str,
    pub valid: bool,
    pub config: RunConfig,
    pub lanes: BTreeMap<String, LaneReport>,
    pub persisted: PersistedReport,
}

#[derive(Clone)]
struct EventIdentity {
    message_id: u64,
    digest: String,
    outcome: AckKind,
    offset: Option<u64>,
}

#[derive(Debug, Clone)]
struct AckState {
    kind: AckKind,
    offset: Option<u64>,
}

#[derive(Debug, Clone)]
struct OfferState {
    measured: bool,
    digest: String,
    offer_at: u64,
    sent: Option<u64>,
    outcome: Option<AckState>,
    shed: bool,
    /// Delivery receive time per consumer slot; ordered and unique.
    deliveries: BTreeMap<usize, u64>,
    delivery_offset: Option<(u64, u64)>,
    consumer_acked: bool,
    consumer_ack_offset: Option<(u64, u64)>,
}

#[derive(Default)]
struct LaneAccum {
    offers: BTreeMap<u64, OfferState>,
    next_sequence: HashMap<usize, u64>,
    offered_total: u64,
    offered_measured: u64,
    offered_warmup: u64,
    sent: u64,
    admitted: u64,
    committed_local: u64,
    committed_quorum: u64,
    rejected: u64,
    unknown: u64,
    shed: u64,
    shed_measured: u64,
    delivered: u64,
    delivered_measured: u64,
    delivered_warmup: u64,
    admitted_warmup: u64,
    committed_warmup: u64,
    duplicate_deliveries: u64,
    corrupt_deliveries: u64,
    unexpected_deliveries: u64,
    consumer_acked: u64,
    acked_offsets: BTreeSet<u64>,
    first_measured_offer: Option<u64>,
    last_measured_offer: Option<u64>,
    max_offer_lateness: u64,
    late_offers: u64,
    ack_latency: LatencyDistribution,
    e2e_latency: LatencyDistribution,
    consumer_ack_latency: LatencyDistribution,
    cursor: Option<PersistedCursor>,
}

fn expected_kind(lane: Lane, kind: AckKind) -> bool {
    match lane {
        Lane::Q0 => matches!(kind, AckKind::Admitted),
        Lane::Q1 => matches!(kind, AckKind::CommittedLocal),
        Lane::Q2 => matches!(kind, AckKind::CommittedQuorum),
    }
}

fn terminal(kind: AckKind) -> bool {
    matches!(
        kind,
        AckKind::Admitted | AckKind::CommittedLocal | AckKind::CommittedQuorum
    )
}

fn lane_config(cfg: &RunConfig, lane: Lane) -> (usize, usize, u64) {
    match lane {
        Lane::Q0 => (cfg.q0.publishers, cfg.q0.subscribers, cfg.q0.rate),
        Lane::Q1 => (cfg.q1.publishers, 1, cfg.q1.rate),
        Lane::Q2 => (cfg.q2.publishers, 1, cfg.q2.rate),
    }
}

fn durable_config(cfg: &RunConfig, lane: Lane) -> Option<&DurableLaneConfig> {
    match lane {
        Lane::Q0 => None,
        Lane::Q1 => Some(&cfg.q1),
        Lane::Q2 => Some(&cfg.q2),
    }
}

fn lane_selected(cfg: &RunConfig, lane: Lane) -> bool {
    lane_config(cfg, lane).2 > 0
}

pub fn load_events(path: impl AsRef<Path>) -> Result<Vec<D01Event>, String> {
    let file = File::open(path).map_err(|e| e.to_string())?;
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    let mut number = 0u64;
    let mut events = Vec::new();
    loop {
        line.clear();
        let count = reader
            .by_ref()
            .take(MAX_EVENT_LINE + 1)
            .read_until(b'\n', &mut line)
            .map_err(|e| e.to_string())?;
        if count == 0 {
            break;
        }
        number += 1;
        if count as u64 > MAX_EVENT_LINE || line.last() != Some(&b'\n') {
            return Err(format!("truncated/oversized D-01 JSONL line {number}"));
        }
        if events.len() >= MAX_EVENT_RECORDS {
            return Err("D-01 event record bound exhausted".into());
        }
        let event: D01Event = serde_json::from_slice(&line)
            .map_err(|e| format!("invalid D-01 JSONL line {number}: {e}"))?;
        events.push(event);
    }
    Ok(events)
}

pub fn load_persisted(path: impl AsRef<Path>) -> Result<Persisted, String> {
    let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
    serde_json::from_slice(&bytes).map_err(|e| format!("invalid persisted evidence: {e}"))
}

pub fn reconcile(events: &[D01Event], persisted: &Persisted) -> Result<D01Report, String> {
    let mut config = None;
    let mut lanes: BTreeMap<Lane, LaneAccum> = BTreeMap::new();
    for lane in [Lane::Q0, Lane::Q1, Lane::Q2] {
        lanes.insert(lane, LaneAccum::default());
    }
    let mut errors = 0u64;
    let mut ended = false;

    for event in events {
        match event {
            D01Event::RunStart { config: run, .. } => {
                if config.is_some() {
                    return Err("duplicate D-01 run_start".into());
                }
                run.validate()?;
                config = Some(run.clone());
            }
            D01Event::Error { .. } => {
                errors += 1;
            }
            D01Event::RunEnd {
                outcome, detail, ..
            } => {
                if ended {
                    return Err("duplicate D-01 run_end".into());
                }
                if outcome != "complete" {
                    return Err(format!(
                        "generator run_end is {outcome}: {}",
                        detail.as_deref().unwrap_or("no detail")
                    ));
                }
                ended = true;
            }
            D01Event::Offer {
                lane,
                id,
                publisher,
                sequence,
                measured,
                scheduled_ns,
                at_ns,
                digest: payload_digest,
                message_id: _,
            } => {
                let cfg = config.as_ref().ok_or("offer before run_start")?;
                let (publishers, _, rate) = lane_config(cfg, *lane);
                if rate == 0 {
                    return Err(format!("offer on disabled lane {}", lane.as_str()));
                }
                if *publisher >= publishers {
                    return Err(format!(
                        "{} offer publisher {} exceeds {}",
                        lane.as_str(),
                        publisher,
                        publishers
                    ));
                }
                if payload_digest.len() != 64
                    || !payload_digest.bytes().all(|b| b.is_ascii_hexdigit())
                {
                    return Err("offer carries an invalid SHA-256 digest".into());
                }
                let accum = lanes.get_mut(lane).expect("lane accumulator");
                if accum.offers.contains_key(id) {
                    return Err(format!("{} duplicate offer id {id}", lane.as_str()));
                }
                let expected = accum.next_sequence.entry(*publisher).or_insert(0);
                if *sequence != *expected {
                    return Err(format!(
                        "{} publisher {} sequence {} is not the expected {}",
                        lane.as_str(),
                        publisher,
                        sequence,
                        expected
                    ));
                }
                *expected += 1;
                if *at_ns < *scheduled_ns {
                    return Err("offer precedes its own schedule on the generator clock".into());
                }
                let lateness = at_ns - scheduled_ns;
                accum.max_offer_lateness = accum.max_offer_lateness.max(lateness);
                if lateness > 1_000_000 {
                    accum.late_offers += 1;
                }
                if *measured {
                    accum.offered_measured += 1;
                    accum.first_measured_offer.get_or_insert(*at_ns);
                    accum.last_measured_offer = Some(*at_ns);
                } else {
                    accum.offered_warmup += 1;
                }
                accum.offered_total += 1;
                accum.offers.insert(
                    *id,
                    OfferState {
                        measured: *measured,
                        digest: payload_digest.clone(),
                        offer_at: *at_ns,
                        sent: None,
                        outcome: None,
                        shed: false,
                        deliveries: BTreeMap::new(),
                        delivery_offset: None,
                        consumer_acked: false,
                        consumer_ack_offset: None,
                    },
                );
            }
            D01Event::Sent { lane, id, at_ns } => {
                let accum = lanes.get_mut(lane).expect("lane accumulator");
                let offer = accum
                    .offers
                    .get_mut(id)
                    .ok_or_else(|| format!("{} sent without offer {id}", lane.as_str()))?;
                if offer.sent.is_some() || offer.outcome.is_some() {
                    return Err(format!("{} repeated/late sent for {id}", lane.as_str()));
                }
                if *at_ns < offer.offer_at {
                    return Err(format!("{} send predates offer for {id}", lane.as_str()));
                }
                offer.sent = Some(*at_ns);
                accum.sent += 1;
            }
            D01Event::Ack {
                lane,
                id,
                at_ns,
                outcome,
                offset,
                incarnation,
                ..
            } => {
                let cfg = config.as_ref().ok_or("ack before run_start")?;
                let accum = lanes.get_mut(lane).expect("lane accumulator");
                let offer = accum
                    .offers
                    .get_mut(id)
                    .ok_or_else(|| format!("{} ack without offer {id}", lane.as_str()))?;
                if offer.outcome.is_some() {
                    return Err(format!("{} repeated ack for {id}", lane.as_str()));
                }
                let sent = offer
                    .sent
                    .ok_or_else(|| format!("{} ack without send for {id}", lane.as_str()))?;
                if *at_ns < sent {
                    return Err(format!("{} ack predates send for {id}", lane.as_str()));
                }
                if terminal(*outcome) {
                    if !expected_kind(*lane, *outcome) {
                        return Err(format!(
                            "{} has wrong acknowledgment class {:?}",
                            lane.as_str(),
                            outcome
                        ));
                    }
                    let durable = durable_config(cfg, *lane);
                    if let Some(durable) = durable {
                        if offset.is_none() || incarnation.is_none() {
                            return Err(format!(
                                "{} durable terminal ack lacks offset/incarnation",
                                lane.as_str()
                            ));
                        }
                        if *incarnation != Some(durable.incarnation) {
                            return Err(format!(
                                "{} ack incarnation contradicts configuration",
                                lane.as_str()
                            ));
                        }
                        if let Some(offset) = offset {
                            if !accum.acked_offsets.insert(*offset) {
                                return Err(format!(
                                    "{} duplicate committed offset {offset}",
                                    lane.as_str()
                                ));
                            }
                        }
                    } else if offset.is_some() || incarnation.is_some() {
                        return Err("Q0 ack must not carry a durable offset".into());
                    }
                } else if offset.is_some() || incarnation.is_some() {
                    return Err(format!(
                        "{} non-terminal ack carries an offset",
                        lane.as_str()
                    ));
                }
                offer.outcome = Some(AckState {
                    kind: *outcome,
                    offset: *offset,
                });
                match outcome {
                    AckKind::Admitted => accum.admitted += 1,
                    AckKind::CommittedLocal => accum.committed_local += 1,
                    AckKind::CommittedQuorum => accum.committed_quorum += 1,
                    AckKind::Rejected => accum.rejected += 1,
                    AckKind::Unknown => accum.unknown += 1,
                }
                if !offer.measured {
                    match outcome {
                        AckKind::Admitted => accum.admitted_warmup += 1,
                        AckKind::CommittedLocal | AckKind::CommittedQuorum => {
                            accum.committed_warmup += 1;
                        }
                        AckKind::Rejected | AckKind::Unknown => {}
                    }
                }
                // Warm-up and non-success outcomes are not success-ACK latency samples.
                if offer.measured && expected_kind(*lane, *outcome) {
                    accum.ack_latency.record(*at_ns - sent);
                }
            }
            D01Event::Shed {
                lane, id, at_ns, ..
            } => {
                let accum = lanes.get_mut(lane).expect("lane accumulator");
                let offer = accum
                    .offers
                    .get_mut(id)
                    .ok_or_else(|| format!("{} shed without offer {id}", lane.as_str()))?;
                if offer.outcome.is_some() || offer.sent.is_some() {
                    return Err(format!(
                        "{} shed must precede send and be terminal for {id}",
                        lane.as_str()
                    ));
                }
                if *at_ns < offer.offer_at {
                    return Err(format!("{} shed predates offer for {id}", lane.as_str()));
                }
                offer.outcome = Some(AckState {
                    kind: AckKind::Unknown,
                    offset: None,
                });
                offer.shed = true;
                accum.shed += 1;
                if offer.measured {
                    accum.shed_measured += 1;
                }
            }
            D01Event::Delivery {
                lane,
                id,
                subscriber,
                measured,
                at_ns,
                digest: payload_digest,
                offset,
                incarnation,
            } => {
                let cfg = config.as_ref().ok_or("delivery before run_start")?;
                let (_, subscribers, _) = lane_config(cfg, *lane);
                let accum = lanes.get_mut(lane).expect("lane accumulator");
                let offer = match accum.offers.get_mut(id) {
                    Some(offer) => offer,
                    None => {
                        accum.unexpected_deliveries += 1;
                        return Err(format!("{} delivery for unknown id {id}", lane.as_str()));
                    }
                };
                if *subscriber >= subscribers {
                    accum.unexpected_deliveries += 1;
                    return Err(format!(
                        "{} delivery subscriber {} exceeds {}",
                        lane.as_str(),
                        subscriber,
                        subscribers
                    ));
                }
                if *at_ns < offer.offer_at {
                    return Err(format!(
                        "{} delivery predates offer for {id}",
                        lane.as_str()
                    ));
                }
                if *payload_digest != offer.digest {
                    accum.corrupt_deliveries += 1;
                    return Err(format!(
                        "{} delivery digest mismatch for {id}",
                        lane.as_str()
                    ));
                }
                if *measured != offer.measured {
                    return Err("delivery measured flag contradicts its offer".into());
                }
                // A delivery may legitimately reach a Q0 subscriber before the publisher
                // has observed its own PUB_ACK. Class and offset consistency is closed at
                // finalization, where both observations exist.
                let sent = offer
                    .sent
                    .ok_or_else(|| format!("{} delivery without send", lane.as_str()))?;
                if *at_ns < sent {
                    return Err(format!("{} delivery predates send", lane.as_str()));
                }
                if durable_config(cfg, *lane).is_none() {
                    if offset.is_some() || incarnation.is_some() {
                        return Err("Q0 delivery must not carry a durable offset".into());
                    }
                } else {
                    match (offset, incarnation) {
                        (Some(offset), Some(incarnation)) => {
                            if let Some(previous) = offer.delivery_offset {
                                if previous != (*offset, *incarnation) {
                                    return Err(format!(
                                        "{} deliveries disagree on durable offset",
                                        lane.as_str()
                                    ));
                                }
                            } else {
                                offer.delivery_offset = Some((*offset, *incarnation));
                            }
                        }
                        _ => {
                            return Err(format!(
                                "{} durable delivery lacks offset/incarnation",
                                lane.as_str()
                            ));
                        }
                    }
                }
                if offer.deliveries.insert(*subscriber, *at_ns).is_some() {
                    accum.duplicate_deliveries += 1;
                    return Err(format!(
                        "{} duplicate delivery for id {id} subscriber {subscriber}",
                        lane.as_str()
                    ));
                }
                accum.delivered += 1;
                if *measured {
                    accum.delivered_measured += 1;
                    accum.e2e_latency.record(*at_ns - sent);
                } else {
                    accum.delivered_warmup += 1;
                }
            }
            D01Event::ConsumerAck {
                lane,
                id,
                subscriber,
                at_ns,
                offset,
                incarnation,
                generation,
            } => {
                let cfg = config.as_ref().ok_or("consumer ack before run_start")?;
                let durable = durable_config(cfg, *lane).ok_or("Q0 has no durable consumer ACK")?;
                let accum = lanes.get_mut(lane).expect("lane accumulator");
                let offer = accum
                    .offers
                    .get_mut(id)
                    .ok_or_else(|| format!("{} consumer ACK for unknown id {id}", lane.as_str()))?;
                if offer.consumer_acked {
                    return Err(format!("{} duplicate consumer ACK for {id}", lane.as_str()));
                }
                if *incarnation != durable.incarnation {
                    return Err(format!(
                        "{} consumer ACK incarnation contradicts configuration",
                        lane.as_str()
                    ));
                }
                if let Some(outcome) = offer.outcome.as_ref() {
                    if outcome.offset != Some(*offset) {
                        return Err(format!(
                            "{} consumer ACK offset contradicts publication",
                            lane.as_str()
                        ));
                    }
                }
                let delivered_at = *offer.deliveries.get(subscriber).ok_or_else(|| {
                    format!("{} consumer ACK without a delivery for {id}", lane.as_str())
                })?;
                if *at_ns < delivered_at {
                    return Err("consumer ACK predates its delivery".into());
                }
                offer.consumer_acked = true;
                offer.consumer_ack_offset = Some((*offset, *incarnation));
                accum.consumer_acked += 1;
                let correct_outcome = match offer.outcome.as_ref() {
                    Some(outcome) => expected_kind(*lane, outcome.kind),
                    None => true,
                };
                // Warm-up and non-terminal outcomes are not success-ACK latency samples.
                if offer.measured && correct_outcome {
                    accum.consumer_ack_latency.record(*at_ns - delivered_at);
                }
                if let Some(previous) = accum.cursor.as_ref() {
                    if generation < &previous.generation {
                        return Err("consumer ACK generation regressed".into());
                    }
                }
            }
            D01Event::CursorObserved {
                lane,
                group_id,
                generation,
                next,
                ..
            } => {
                let cfg = config.as_ref().ok_or("cursor before run_start")?;
                let durable = durable_config(cfg, *lane).ok_or("Q0 has no durable cursor")?;
                if *group_id != durable.group_id {
                    return Err(format!(
                        "{} cursor group {} contradicts configured {}",
                        lane.as_str(),
                        group_id,
                        durable.group_id
                    ));
                }
                let accum = lanes.get_mut(lane).expect("lane accumulator");
                if let Some(previous) = &accum.cursor {
                    if *generation < previous.generation || *next < previous.next {
                        return Err("durable cursor regressed".into());
                    }
                }
                accum.cursor = Some(PersistedCursor {
                    group_id: *group_id,
                    generation: *generation,
                    next: *next,
                });
            }
        }
    }

    let config = config.ok_or("missing D-01 run_start")?;
    if !ended {
        return Err("missing D-01 run_end".into());
    }
    if errors > 0 {
        return Err(format!("generator recorded {errors} error event(s)"));
    }
    if !lane_selected(&config, Lane::Q0)
        && !lane_selected(&config, Lane::Q1)
        && !lane_selected(&config, Lane::Q2)
    {
        return Err("D-01 run selected no lane".into());
    }

    // The persisted evidence is authoritative for durability. Cross-check it before
    // finalizing counts so a missing or contradictory durable record is never reported
    // as a complete run.
    validate_durable_records(events, persisted)?;

    let mut reports = BTreeMap::new();
    for lane in [Lane::Q0, Lane::Q1, Lane::Q2] {
        let accum = lanes.remove(&lane).expect("lane accumulator");
        let (_, subscribers, rate) = lane_config(&config, lane);
        if !lane_selected(&config, lane) {
            if accum.offered_total > 0 {
                return Err(format!("disabled lane {} produced events", lane.as_str()));
            }
            reports.insert(lane.as_str().into(), empty_report(&accum));
            continue;
        }
        let report = finalize_lane(
            lane,
            subscribers,
            rate,
            lane == Lane::Q0 && config.q0_allow_pressure,
            accum,
        )?;
        reports.insert(lane.as_str().into(), report);
    }

    let persisted_report = validate_persisted(&config, persisted)?;
    Ok(D01Report {
        schema: "rovqet-d01-oracle-v1",
        valid: true,
        config,
        lanes: reports,
        persisted: persisted_report,
    })
}

fn empty_report(accum: &LaneAccum) -> LaneReport {
    LaneReport {
        offered: accum.offered_total,
        offered_measured: accum.offered_measured,
        offered_warmup: accum.offered_warmup,
        sent: accum.sent,
        admitted: accum.admitted,
        committed_local: accum.committed_local,
        committed_quorum: accum.committed_quorum,
        rejected: accum.rejected,
        unknown: accum.unknown,
        shed: accum.shed,
        delivered: accum.delivered,
        delivered_measured: accum.delivered_measured,
        delivered_warmup: accum.delivered_warmup,
        expected_measured_deliveries: 0,
        missing_measured_deliveries: 0,
        expected_warmup_deliveries: 0,
        missing_warmup_deliveries: 0,
        sustainable: true,
        pressure_evidence: false,
        duplicate_deliveries: accum.duplicate_deliveries,
        corrupt_deliveries: accum.corrupt_deliveries,
        unexpected_deliveries: accum.unexpected_deliveries,
        consumer_acked: accum.consumer_acked,
        offer_span_secs: None,
        offered_per_sec: None,
        max_offer_lateness_ns: accum.max_offer_lateness,
        late_offers: accum.late_offers,
        ack_latency: accum.ack_latency.clone().finalized(),
        e2e_latency: accum.e2e_latency.clone().finalized(),
        consumer_ack_latency: accum.consumer_ack_latency.clone().finalized(),
    }
}

fn finalize_lane(
    lane: Lane,
    subscribers: usize,
    rate: u64,
    allow_pressure: bool,
    accum: LaneAccum,
) -> Result<LaneReport, String> {
    let mut committed_measured = 0u64;
    let mut admitted_measured = 0u64;
    let mut rejected_measured = 0u64;
    let mut unknown_measured = 0u64;
    let mut committed_total = 0u64;
    for (id, offer) in &accum.offers {
        let outcome = offer
            .outcome
            .as_ref()
            .ok_or_else(|| format!("{} offer {id} has no terminal outcome", lane.as_str()))?;
        if terminal(outcome.kind) {
            committed_total += 1;
            if offer.measured {
                committed_measured += 1;
                if outcome.kind == AckKind::Admitted {
                    admitted_measured += 1;
                }
            }
        } else if offer.measured {
            match outcome.kind {
                AckKind::Rejected => rejected_measured += 1,
                AckKind::Unknown if !offer.shed => unknown_measured += 1,
                _ => {}
            }
            if lane != Lane::Q0 && !allow_pressure {
                return Err(if offer.shed {
                    format!("{} measured publication {id} was shed", lane.as_str())
                } else {
                    format!(
                        "{} measured publication {id} did not commit ({:?})",
                        lane.as_str(),
                        outcome.kind
                    )
                });
            }
        }
        if lane == Lane::Q0 {
            if !offer.deliveries.is_empty() && outcome.kind != AckKind::Admitted {
                return Err(format!(
                    "{} delivered publication {id} was not admitted ({:?})",
                    lane.as_str(),
                    outcome.kind
                ));
            }
        } else {
            if let Some((offset, _)) = offer.delivery_offset {
                if outcome.offset != Some(offset) {
                    return Err(format!(
                        "{} delivery offset contradicts committed offset for {id}",
                        lane.as_str()
                    ));
                }
            }
            if offer.consumer_acked && offer.consumer_ack_offset.map(|v| v.0) != outcome.offset {
                return Err(format!(
                    "{} consumer ACK offset contradicts committed offset for {id}",
                    lane.as_str()
                ));
            }
        }
    }
    if !accum.acked_offsets.is_empty() {
        // Q1 interleaves message, producer-outcome, ACK and checkpoint records, so its
        // application offsets are strictly increasing but not dense. Q2 commits a dense
        // logical offset sequence.
        if lane == Lane::Q1 {
            let mut previous = None;
            for offset in &accum.acked_offsets {
                if previous.is_some_and(|previous| previous >= *offset) {
                    return Err(format!(
                        "Q1 committed application offset {offset} is not strictly increasing"
                    ));
                }
                previous = Some(*offset);
            }
        } else {
            for (index, offset) in accum.acked_offsets.iter().enumerate() {
                if *offset != index as u64 {
                    return Err(format!(
                        "Q2 committed offset {offset} does not match expected {index} (cursor would cross an incomplete record)"
                    ));
                }
            }
        }
        if accum.acked_offsets.len() as u64 != committed_total {
            return Err(format!(
                "{} committed offset count {} differs from terminal outcomes {}",
                lane.as_str(),
                accum.acked_offsets.len(),
                committed_total
            ));
        }
    }

    if lane == Lane::Q0 {
        let expected = admitted_measured * subscribers as u64;
        if !allow_pressure && accum.delivered_measured != expected {
            return Err(format!(
                "{} missing admitted delivery: {} of {} expected copies",
                lane.as_str(),
                accum.delivered_measured,
                expected
            ));
        }
        if !allow_pressure && (rejected_measured > 0 || unknown_measured > 0) {
            return Err(format!(
                "{} safe profile has {rejected_measured} rejected and {unknown_measured} unknown measured publication(s)",
                lane.as_str()
            ));
        }
    } else {
        let expected = committed_measured;
        if accum.delivered_measured != expected {
            return Err(format!(
                "{} durable delivery backlog: {} of {} committed records delivered",
                lane.as_str(),
                accum.delivered_measured,
                expected
            ));
        }
        if accum.delivered != accum.offered_total {
            return Err(format!(
                "{} durable warm-up delivery backlog: {} of {} records delivered",
                lane.as_str(),
                accum.delivered,
                accum.offered_total
            ));
        }
        if accum.consumer_acked != accum.offered_total {
            return Err(format!(
                "{} consumer backlog: {} of {} records acknowledged",
                lane.as_str(),
                accum.consumer_acked,
                accum.offered_total
            ));
        }
        let cursor = accum
            .cursor
            .as_ref()
            .ok_or_else(|| format!("{} missing persisted cursor observation", lane.as_str()))?;
        if lane == Lane::Q1 {
            let last = accum
                .acked_offsets
                .iter()
                .next_back()
                .copied()
                .ok_or("Q1 committed no application offsets")?;
            if cursor.next <= last {
                return Err(format!(
                    "Q1 cursor {} did not advance past the last acknowledged application offset {last}",
                    cursor.next
                ));
            }
        } else {
            let expected_cursor = accum.offered_total;
            if cursor.next != expected_cursor {
                return Err(format!(
                    "Q2 cursor {} does not equal the completed prefix {expected_cursor}",
                    cursor.next
                ));
            }
        }
    }

    if rate > 0 && accum.shed_measured > 0 && !allow_pressure {
        return Err(format!(
            "{} generator shed {} measured offer(s)",
            lane.as_str(),
            accum.shed_measured
        ));
    }
    if rate > 0 && accum.offered_measured == 0 {
        return Err(format!("{} produced no measured offers", lane.as_str()));
    }
    let span = match (accum.first_measured_offer, accum.last_measured_offer) {
        (Some(first), Some(last)) if last > first => Some((last - first) as f64 / 1e9),
        _ => None,
    };
    let offered_per_sec = span.map(|seconds| {
        if seconds > 0.0 {
            (accum.offered_measured.saturating_sub(1)) as f64 / seconds
        } else {
            0.0
        }
    });
    if rate > 0 {
        let actual = offered_per_sec.unwrap_or(0.0);
        if actual < rate as f64 * 0.9 {
            return Err(format!(
                "{} generator offered {actual:.3}/s below 90% of requested {rate}/s",
                lane.as_str()
            ));
        }
        if accum.max_offer_lateness > 5_000_000.max((span.unwrap_or(0.0) * 1e8) as u64) {
            return Err(format!(
                "{} generator max offer lateness {} exceeds the validity bound",
                lane.as_str(),
                accum.max_offer_lateness
            ));
        }
    }

    let expected_deliveries = if lane == Lane::Q0 {
        admitted_measured * subscribers as u64
    } else {
        committed_measured
    };
    let expected_warmup = if lane == Lane::Q0 {
        accum.admitted_warmup * subscribers as u64
    } else {
        accum.committed_warmup
    };
    Ok(LaneReport {
        offered: accum.offered_total,
        offered_measured: accum.offered_measured,
        offered_warmup: accum.offered_warmup,
        sent: accum.sent,
        admitted: accum.admitted,
        committed_local: accum.committed_local,
        committed_quorum: accum.committed_quorum,
        rejected: accum.rejected,
        unknown: accum.unknown,
        shed: accum.shed,
        delivered: accum.delivered,
        delivered_measured: accum.delivered_measured,
        delivered_warmup: accum.delivered_warmup,
        expected_measured_deliveries: expected_deliveries,
        missing_measured_deliveries: expected_deliveries.saturating_sub(accum.delivered_measured),
        expected_warmup_deliveries: expected_warmup,
        missing_warmup_deliveries: expected_warmup.saturating_sub(accum.delivered_warmup),
        sustainable: !allow_pressure,
        pressure_evidence: allow_pressure,
        duplicate_deliveries: accum.duplicate_deliveries,
        corrupt_deliveries: accum.corrupt_deliveries,
        unexpected_deliveries: accum.unexpected_deliveries,
        consumer_acked: accum.consumer_acked,
        offer_span_secs: span,
        offered_per_sec,
        max_offer_lateness_ns: accum.max_offer_lateness,
        late_offers: accum.late_offers,
        ack_latency: accum.ack_latency.finalized(),
        e2e_latency: accum.e2e_latency.finalized(),
        consumer_ack_latency: accum.consumer_ack_latency.finalized(),
    })
}

fn validate_persisted(
    config: &RunConfig,
    persisted: &Persisted,
) -> Result<PersistedReport, String> {
    let mut q1_records = 0u64;
    let mut q1_cursor = None;
    let mut q2_voters = 0u64;
    let mut q2_min_messages = None;
    let mut q2_cursors = Vec::new();

    if config.q1.rate > 0 {
        let q1 = persisted
            .q1
            .as_ref()
            .ok_or("missing persisted Q1 evidence")?;
        let total = config.total_messages(config.q1.rate);
        if q1.records.len() as u64 != total {
            return Err(format!(
                "persisted Q1 has {} records, expected {total}",
                q1.records.len()
            ));
        }
        let mut previous = None;
        for record in &q1.records {
            if previous.is_some_and(|previous| previous >= record.offset) {
                return Err(format!(
                    "persisted Q1 application offsets are not strictly increasing at {}",
                    record.offset
                ));
            }
            previous = Some(record.offset);
        }
        let last = previous.ok_or("persisted Q1 has no application records")?;
        let cursor = q1.cursor.as_ref().ok_or("missing persisted Q1 cursor")?;
        if cursor.group_id != config.q1.group_id {
            return Err(format!(
                "persisted Q1 cursor group {} contradicts configured group {}",
                cursor.group_id, config.q1.group_id
            ));
        }
        if cursor.next <= last {
            return Err(format!(
                "persisted Q1 cursor {} did not advance past the last application offset {last}",
                cursor.next
            ));
        }
        if let Some(wal_records) = q1.wal_records {
            if cursor.next > wal_records {
                return Err(format!(
                    "persisted Q1 cursor {} exceeds the durable WAL record count {wal_records}",
                    cursor.next
                ));
            }
        }
        q1_records = q1.records.len() as u64;
        q1_cursor = Some(cursor.next);
    } else if persisted
        .q1
        .as_ref()
        .is_some_and(|q1| !q1.records.is_empty())
    {
        return Err("Q1 evidence exists for a disabled lane".into());
    }

    if config.q2.rate > 0 {
        let q2 = persisted
            .q2
            .as_ref()
            .ok_or("missing persisted Q2 evidence")?;
        let total = config.total_messages(config.q2.rate);
        if q2.voters.len() != config.q2_voters {
            return Err(format!(
                "persisted Q2 has {} voters, expected {}",
                q2.voters.len(),
                config.q2_voters
            ));
        }
        for voter in &q2.voters {
            if voter.messages.len() as u64 != total {
                return Err(format!(
                    "Q2 voter {} has {} records, expected {total}",
                    voter.node,
                    voter.messages.len()
                ));
            }
            let mut previous = None;
            for record in &voter.messages {
                if record.offset >= total
                    || previous.is_some_and(|previous| record.offset != previous + 1)
                {
                    return Err(format!(
                        "Q2 voter {} has a non-contiguous or out-of-order committed record at offset {}",
                        voter.node, record.offset
                    ));
                }
                previous = Some(record.offset);
            }
            for offset in 0..total {
                if !voter.messages.iter().any(|record| record.offset == offset) {
                    return Err(format!(
                        "Q2 voter {} is missing offset {offset}",
                        voter.node
                    ));
                }
            }
            let cursor = voter
                .cursor
                .as_ref()
                .ok_or_else(|| format!("Q2 voter {} has no cursor", voter.node))?;
            if cursor.group_id != config.q2.group_id || cursor.next != total {
                return Err(format!(
                    "Q2 voter {} cursor group/next ({}/{}) contradicts configured group {}/next {total}",
                    voter.node, cursor.group_id, cursor.next, config.q2.group_id
                ));
            }
            q2_cursors.push(cursor.next);
        }
        if config.q2_healthy && (q2.voters.len() != 3 || q2_cursors.iter().any(|&c| c != total)) {
            return Err("healthy Q2 run requires all three voters at the completed cursor".into());
        }
        q2_voters = q2.voters.len() as u64;
        q2_min_messages = q2.voters.iter().map(|v| v.messages.len() as u64).min();
    } else if persisted
        .q2
        .as_ref()
        .is_some_and(|q2| q2.voters.iter().any(|voter| !voter.messages.is_empty()))
    {
        return Err("Q2 evidence exists for a disabled lane".into());
    }

    Ok(PersistedReport {
        q1_records,
        q1_cursor,
        q2_voters,
        q2_min_messages,
        q2_cursors,
    })
}

/// Cross-check every committed event against the persisted evidence supplied by the
/// external runner. This is deliberately separate from `reconcile` so the negative
/// fixtures can corrupt persisted records without weakening event accounting.
pub fn validate_durable_records(events: &[D01Event], persisted: &Persisted) -> Result<(), String> {
    let config = events
        .iter()
        .find_map(|event| match event {
            D01Event::RunStart { config, .. } => Some(config),
            _ => None,
        })
        .ok_or("missing run_start")?;
    let mut identities: BTreeMap<Lane, BTreeMap<u64, EventIdentity>> = BTreeMap::new();
    for event in events {
        match event {
            D01Event::Offer {
                lane,
                id,
                digest,
                message_id,
                ..
            } => {
                if let Some(message_id) = message_id {
                    identities.entry(*lane).or_default().insert(
                        *id,
                        EventIdentity {
                            message_id: *message_id,
                            digest: digest.clone(),
                            outcome: AckKind::Unknown,
                            offset: None,
                        },
                    );
                }
            }
            D01Event::Ack {
                lane,
                id,
                outcome,
                offset,
                ..
            } => {
                if let Some(identity) = identities.get_mut(lane).and_then(|map| map.get_mut(id)) {
                    identity.outcome = *outcome;
                    identity.offset = *offset;
                }
            }
            _ => {}
        }
    }
    if config.q1.rate > 0 {
        let q1 = persisted.q1.as_ref().ok_or("missing Q1 evidence")?;
        let committed = committed_identities(&identities, Lane::Q1, AckKind::CommittedLocal)?;
        check_records("q1", q1.records.as_slice(), &committed)?;
    }
    if config.q2.rate > 0 {
        let q2 = persisted.q2.as_ref().ok_or("missing Q2 evidence")?;
        let committed = committed_identities(&identities, Lane::Q2, AckKind::CommittedQuorum)?;
        let required = if config.q2_healthy {
            config.q2_voters
        } else {
            config.q2_voters.div_ceil(2)
        };
        for (offset, message_id, digest) in &committed {
            let count = q2
                .voters
                .iter()
                .filter(|voter| {
                    voter.messages.iter().any(|record| {
                        record.offset == *offset
                            && record.message_id == *message_id
                            && record.digest == *digest
                    })
                })
                .count();
            if count < required {
                return Err(format!(
                    "Q2 offset {offset} has {count} matching voter records, needs {required}"
                ));
            }
        }
    }
    Ok(())
}

type CommittedIdentities = Vec<(u64, u64, String)>;

fn committed_identities(
    identities: &BTreeMap<Lane, BTreeMap<u64, EventIdentity>>,
    lane: Lane,
    expected: AckKind,
) -> Result<CommittedIdentities, String> {
    let map = identities
        .get(&lane)
        .ok_or("missing durable event identities")?;
    let mut committed = Vec::new();
    let mut seen_offsets = BTreeSet::new();
    for (id, identity) in map {
        if identity.outcome == expected {
            let offset = identity
                .offset
                .ok_or_else(|| format!("{} committed event {id} has no offset", lane.as_str()))?;
            if !seen_offsets.insert(offset) {
                return Err(format!(
                    "{} duplicate committed offset {offset}",
                    lane.as_str()
                ));
            }
            committed.push((offset, identity.message_id, identity.digest.clone()));
        }
    }
    if committed.is_empty() {
        return Err(format!("{} has no committed events", lane.as_str()));
    }
    Ok(committed)
}

fn check_records(
    name: &str,
    records: &[PersistedRecord],
    committed: &CommittedIdentities,
) -> Result<(), String> {
    if records.is_empty() {
        return Err(format!("{name}: persisted records are empty"));
    }
    let mut seen = BTreeSet::new();
    for record in records {
        if !seen.insert(record.offset) {
            return Err(format!(
                "{name}: duplicate persisted offset {}",
                record.offset
            ));
        }
        let Some((_, message_id, digest)) = committed.iter().find(|row| row.0 == record.offset)
        else {
            return Err(format!(
                "{name}: persisted offset {} has no committed event",
                record.offset
            ));
        };
        if record.message_id != *message_id || record.digest != *digest {
            return Err(format!(
                "{name}: persisted offset {} contradicts its event identity/digest",
                record.offset
            ));
        }
    }
    for (offset, _, _) in committed {
        if !seen.contains(offset) {
            return Err(format!(
                "{name}: committed event offset {offset} is absent from persisted records"
            ));
        }
    }
    Ok(())
}

// --- Bounded JSONL writer ------------------------------------------------------

enum LogCommand {
    Event(D01Event),
    Finish,
}

#[derive(Clone)]
pub struct D01Writer {
    tx: mpsc::SyncSender<LogCommand>,
    failure: Arc<Mutex<Option<String>>>,
    closed: Arc<Mutex<bool>>,
}

impl D01Writer {
    pub fn record(&self, event: &D01Event) -> Result<(), String> {
        let closed = self.closed.lock().unwrap();
        if *closed {
            return Err("D-01 JSONL log closed".into());
        }
        if let Some(error) = self.failure.lock().unwrap().as_ref() {
            return Err(error.clone());
        }
        self.tx
            .try_send(LogCommand::Event(event.clone()))
            .map_err(|error| {
                let message = format!("D-01 JSONL queue saturated or disconnected: {error}");
                *self.failure.lock().unwrap() = Some(message.clone());
                message
            })
    }
}

pub struct D01Log {
    writer: Option<D01Writer>,
    thread: Option<JoinHandle<Result<(), String>>>,
}

impl D01Log {
    pub fn create(path: impl AsRef<Path>, capacity: usize) -> Result<Self, String> {
        if capacity == 0 {
            return Err("zero D-01 evidence queue capacity".into());
        }
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .map_err(|e| e.to_string())?;
        let (tx, rx) = mpsc::sync_channel::<LogCommand>(capacity);
        let failure = Arc::new(Mutex::new(None));
        let thread = thread::spawn(move || {
            let mut output = BufWriter::with_capacity(256 * 1024, file);
            let mut count = 0usize;
            let mut last = std::time::Instant::now();
            loop {
                match rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(LogCommand::Event(event)) => {
                        serde_json::to_writer(&mut output, &event).map_err(|e| e.to_string())?;
                        output.write_all(b"\n").map_err(|e| e.to_string())?;
                        count += 1;
                    }
                    Ok(LogCommand::Finish) => break,
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                }
                if count >= 4096 || last.elapsed() >= Duration::from_millis(100) {
                    output.flush().map_err(|e| e.to_string())?;
                    count = 0;
                    last = std::time::Instant::now();
                }
            }
            output.flush().map_err(|e| e.to_string())?;
            output.get_ref().sync_data().map_err(|e| e.to_string())
        });
        Ok(Self {
            writer: Some(D01Writer {
                tx,
                failure,
                closed: Arc::new(Mutex::new(false)),
            }),
            thread: Some(thread),
        })
    }

    pub fn writer(&self) -> D01Writer {
        self.writer.as_ref().expect("finished D-01 log").clone()
    }

    pub fn finish(mut self) -> Result<(), String> {
        let writer = self.writer.take().unwrap();
        {
            let mut closed = writer.closed.lock().unwrap();
            *closed = true;
            let _ = writer.tx.send(LogCommand::Finish);
        }
        let failure = writer.failure.clone();
        let result = self
            .thread
            .take()
            .unwrap()
            .join()
            .map_err(|_| "D-01 JSONL writer panicked")?;
        result?;
        let error = failure.lock().unwrap().clone();
        if let Some(error) = error {
            Err(error)
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_config() -> RunConfig {
        RunConfig {
            warmup_secs: 0.0,
            steady_secs: 1.0,
            q0: LaneConfig {
                publishers: 1,
                subscribers: 1,
                rate: 10,
                payload_bytes: 256,
            },
            q1: DurableLaneConfig {
                rate: 10,
                ..DurableLaneConfig::default()
            },
            q2: DurableLaneConfig {
                rate: 10,
                topic: "durable-q2".into(),
                topic_id: 4,
                ..DurableLaneConfig::default()
            },
            q2_voters: 3,
            ..RunConfig::default()
        }
    }

    fn digest_of(seed: u64, id: u64) -> String {
        crate::digest(&super::super::payload(seed, id, 0, 256))
    }

    fn good_events(config: &RunConfig) -> Vec<D01Event> {
        let mut events = vec![D01Event::RunStart {
            at_ns: 0,
            config: config.clone(),
        }];
        let mut at = 1u64;
        for lane in [Lane::Q0, Lane::Q1, Lane::Q2] {
            let rate = match lane {
                Lane::Q0 => config.q0.rate,
                Lane::Q1 => config.q1.rate,
                Lane::Q2 => config.q2.rate,
            };
            let total = config.total_messages(rate);
            for id in 0..total {
                events.push(D01Event::Offer {
                    lane,
                    id,
                    publisher: 0,
                    sequence: id,
                    measured: true,
                    scheduled_ns: at,
                    at_ns: at,
                    digest: digest_of(config.seed, id),
                    message_id: (lane != Lane::Q0).then_some(1_000_000 + id),
                });
                events.push(D01Event::Sent {
                    lane,
                    id,
                    at_ns: at,
                });
                events.push(D01Event::Ack {
                    lane,
                    id,
                    at_ns: at + 10,
                    outcome: match lane {
                        Lane::Q0 => AckKind::Admitted,
                        Lane::Q1 => AckKind::CommittedLocal,
                        Lane::Q2 => AckKind::CommittedQuorum,
                    },
                    offset: (lane != Lane::Q0).then_some(if lane == Lane::Q1 {
                        id * 2
                    } else {
                        id
                    }),
                    incarnation: (lane != Lane::Q0).then_some(42),
                    detail: None,
                });
                events.push(D01Event::Delivery {
                    lane,
                    id,
                    subscriber: 0,
                    measured: true,
                    at_ns: at + 20,
                    digest: digest_of(config.seed, id),
                    offset: (lane != Lane::Q0).then_some(if lane == Lane::Q1 {
                        id * 2
                    } else {
                        id
                    }),
                    incarnation: (lane != Lane::Q0).then_some(42),
                });
                if lane != Lane::Q0 {
                    events.push(D01Event::ConsumerAck {
                        lane,
                        id,
                        subscriber: 0,
                        at_ns: at + 30,
                        offset: if lane == Lane::Q1 { id * 2 } else { id },
                        incarnation: 42,
                        generation: 1,
                    });
                }
                at += 100;
            }
            if lane != Lane::Q0 {
                events.push(D01Event::CursorObserved {
                    lane,
                    group_id: if lane == Lane::Q1 {
                        config.q1.group_id
                    } else {
                        config.q2.group_id
                    },
                    generation: 1,
                    next: if lane == Lane::Q1 { total * 2 } else { total },
                    at_ns: at,
                });
            }
        }
        events.push(D01Event::RunEnd {
            at_ns: at,
            outcome: "complete".into(),
            detail: None,
        });
        events
    }

    fn good_persisted(config: &RunConfig) -> Persisted {
        let q1_total = config.total_messages(config.q1.rate);
        let q2_total = config.total_messages(config.q2.rate);
        let records = |total: u64, stride: u64| {
            (0..total)
                .map(|index| PersistedRecord {
                    offset: index * stride,
                    message_id: 1_000_000 + index,
                    digest: digest_of(config.seed, index),
                })
                .collect::<Vec<_>>()
        };
        Persisted {
            q1: Some(PersistedQ1 {
                records: records(q1_total, 2),
                cursor: Some(PersistedCursor {
                    group_id: config.q1.group_id,
                    generation: 1,
                    next: q1_total * 2,
                }),
                wal_records: Some(q1_total * 3),
            }),
            q2: Some(PersistedQ2 {
                voters: (1..=3)
                    .map(|node| VoterState {
                        node,
                        messages: records(q2_total, 1),
                        cursor: Some(PersistedCursor {
                            group_id: config.q2.group_id,
                            generation: 1,
                            next: q2_total,
                        }),
                    })
                    .collect(),
            }),
        }
    }

    #[test]
    fn complete_fixture_reconciles_and_validates_persisted_records() {
        let config = base_config();
        let events = good_events(&config);
        let persisted = good_persisted(&config);
        let report = reconcile(&events, &persisted).expect("good fixture");
        assert!(report.valid);
        assert_eq!(report.lanes["q0"].offered_measured, 10);
        assert_eq!(report.lanes["q1"].committed_local, 10);
        assert_eq!(report.lanes["q2"].committed_quorum, 10);
        validate_durable_records(&events, &persisted).expect("durable records");
    }

    #[test]
    fn wrong_ack_class_is_rejected() {
        let config = base_config();
        let mut events = good_events(&config);
        let mut changed = false;
        for event in &mut events {
            if let D01Event::Ack {
                lane: Lane::Q1,
                id: 0,
                outcome,
                ..
            } = event
            {
                *outcome = AckKind::CommittedQuorum;
                changed = true;
                break;
            }
        }
        assert!(changed);
        assert!(reconcile(&events, &good_persisted(&config)).is_err());
    }

    #[test]
    fn missing_durable_record_is_rejected() {
        let config = base_config();
        let events = good_events(&config);
        let mut persisted = good_persisted(&config);
        persisted.q1.as_mut().unwrap().records.pop();
        assert!(reconcile(&events, &persisted).is_err());
        assert!(validate_durable_records(&events, &persisted).is_err());
    }

    #[test]
    fn cursor_violation_is_rejected() {
        let config = base_config();
        let events = good_events(&config);
        let mut persisted = good_persisted(&config);
        persisted.q1.as_mut().unwrap().cursor.as_mut().unwrap().next = 1;
        assert!(reconcile(&events, &persisted).is_err());
        let mut persisted = good_persisted(&config);
        persisted.q2.as_mut().unwrap().voters[0]
            .cursor
            .as_mut()
            .unwrap()
            .next = 1;
        assert!(reconcile(&events, &persisted).is_err());
    }

    #[test]
    fn accounting_and_cursor_gaps_are_rejected() {
        let config = base_config();
        let mut events = good_events(&config);
        events.retain(|event| {
            !matches!(
                event,
                D01Event::Ack {
                    lane: Lane::Q1,
                    id: 3,
                    ..
                }
            )
        });
        assert!(reconcile(&events, &good_persisted(&config)).is_err());

        let mut events = good_events(&config);
        events.retain(|event| {
            !matches!(
                event,
                D01Event::ConsumerAck {
                    lane: Lane::Q1,
                    id: 2,
                    ..
                }
            )
        });
        assert!(reconcile(&events, &good_persisted(&config)).is_err());
    }

    #[test]
    fn digest_mismatch_and_delivery_before_offer_are_rejected() {
        let config = base_config();
        let mut events = good_events(&config);
        events.push(D01Event::Delivery {
            lane: Lane::Q0,
            id: 99,
            subscriber: 0,
            measured: true,
            at_ns: 1,
            digest: digest_of(config.seed, 99),
            offset: None,
            incarnation: None,
        });
        assert!(reconcile(&events, &good_persisted(&config)).is_err());

        let mut events = good_events(&config);
        for event in &mut events {
            if let D01Event::Delivery { digest, .. } = event {
                *digest = "0".repeat(64);
                break;
            }
        }
        assert!(reconcile(&events, &good_persisted(&config)).is_err());
    }

    #[test]
    fn duplicate_consumer_ack_is_rejected() {
        let config = base_config();
        let mut events = good_events(&config);
        events.push(D01Event::ConsumerAck {
            lane: Lane::Q2,
            id: 0,
            subscriber: 0,
            at_ns: 99,
            offset: 0,
            incarnation: 42,
            generation: 1,
        });
        assert!(reconcile(&events, &good_persisted(&config)).is_err());
    }

    fn q0_only_config(allow_pressure: bool) -> RunConfig {
        RunConfig {
            warmup_secs: 0.0,
            steady_secs: 1.0,
            q0: LaneConfig {
                publishers: 1,
                subscribers: 1,
                rate: 5,
                payload_bytes: 256,
            },
            q1: DurableLaneConfig {
                rate: 0,
                ..DurableLaneConfig::default()
            },
            q2: DurableLaneConfig {
                rate: 0,
                ..DurableLaneConfig::default()
            },
            q0_allow_pressure: allow_pressure,
            ..RunConfig::default()
        }
    }

    fn q0_events(
        config: &RunConfig,
        warmup: u64,
        measured: u64,
        rejected_measured: &[u64],
    ) -> Vec<D01Event> {
        let total = warmup + measured;
        let mut events = vec![D01Event::RunStart {
            at_ns: 0,
            config: config.clone(),
        }];
        let mut at = 1u64;
        for id in 0..total {
            let is_measured = id >= warmup;
            let rejected = is_measured && rejected_measured.contains(&id);
            events.push(D01Event::Offer {
                lane: Lane::Q0,
                id,
                publisher: 0,
                sequence: id,
                measured: is_measured,
                scheduled_ns: at,
                at_ns: at,
                digest: digest_of(config.seed, id),
                message_id: None,
            });
            events.push(D01Event::Sent {
                lane: Lane::Q0,
                id,
                at_ns: at,
            });
            events.push(D01Event::Ack {
                lane: Lane::Q0,
                id,
                at_ns: at + if rejected { 100 } else { 10 },
                outcome: if rejected {
                    AckKind::Rejected
                } else {
                    AckKind::Admitted
                },
                offset: None,
                incarnation: None,
                detail: rejected.then(|| "pressure refusal".into()),
            });
            if !rejected {
                events.push(D01Event::Delivery {
                    lane: Lane::Q0,
                    id,
                    subscriber: 0,
                    measured: is_measured,
                    at_ns: at + 20,
                    digest: digest_of(config.seed, id),
                    offset: None,
                    incarnation: None,
                });
            }
            at += 100;
        }
        events.push(D01Event::RunEnd {
            at_ns: at,
            outcome: "complete".into(),
            detail: None,
        });
        events
    }

    #[test]
    fn steady_count_is_exact_and_warmup_and_rejections_are_not_ack_samples() {
        let config = q0_only_config(true);
        let events = q0_events(&config, 2, 5, &[3]);
        let report = reconcile(&events, &good_persisted(&config)).expect("pressure fixture");
        let q0 = &report.lanes["q0"];
        assert_eq!(q0.offered_measured, 5);
        assert_eq!(q0.offered_warmup, 2);
        assert_eq!(q0.ack_latency.count, 4);
        assert_eq!(q0.ack_latency.max_ns, Some(10));
        assert_eq!(q0.e2e_latency.count, 4);
        assert!(!q0.sustainable);
        assert!(q0.pressure_evidence);
    }

    #[test]
    fn q1_consumer_ack_latency_excludes_warmup() {
        let config = RunConfig {
            warmup_secs: 0.0,
            steady_secs: 1.0,
            q0: LaneConfig {
                rate: 0,
                ..LaneConfig::default()
            },
            q1: DurableLaneConfig {
                rate: 7,
                ..DurableLaneConfig::default()
            },
            q2: DurableLaneConfig {
                rate: 0,
                ..DurableLaneConfig::default()
            },
            ..RunConfig::default()
        };
        let warmup = 2u64;
        let measured = 5u64;
        let total = warmup + measured;
        let mut events = vec![D01Event::RunStart {
            at_ns: 0,
            config: config.clone(),
        }];
        let mut at = 1u64;
        for id in 0..total {
            let offset = id * 2;
            let is_measured = id >= warmup;
            events.push(D01Event::Offer {
                lane: Lane::Q1,
                id,
                publisher: 0,
                sequence: id,
                measured: is_measured,
                scheduled_ns: at,
                at_ns: at,
                digest: digest_of(config.seed, id),
                message_id: Some(1_000_000 + id),
            });
            events.push(D01Event::Sent {
                lane: Lane::Q1,
                id,
                at_ns: at,
            });
            events.push(D01Event::Ack {
                lane: Lane::Q1,
                id,
                at_ns: at + 10,
                outcome: AckKind::CommittedLocal,
                offset: Some(offset),
                incarnation: Some(42),
                detail: None,
            });
            events.push(D01Event::Delivery {
                lane: Lane::Q1,
                id,
                subscriber: 0,
                measured: is_measured,
                at_ns: at + 20,
                digest: digest_of(config.seed, id),
                offset: Some(offset),
                incarnation: Some(42),
            });
            events.push(D01Event::ConsumerAck {
                lane: Lane::Q1,
                id,
                subscriber: 0,
                at_ns: at + if is_measured { 30 } else { 1000 },
                offset,
                incarnation: 42,
                generation: 1,
            });
            at += 100;
        }
        events.push(D01Event::CursorObserved {
            lane: Lane::Q1,
            group_id: config.q1.group_id,
            generation: 1,
            next: total * 2 + 10,
            at_ns: at,
        });
        events.push(D01Event::RunEnd {
            at_ns: at,
            outcome: "complete".into(),
            detail: None,
        });
        let records = (0..total)
            .map(|id| PersistedRecord {
                offset: id * 2,
                message_id: 1_000_000 + id,
                digest: digest_of(config.seed, id),
            })
            .collect();
        let persisted = Persisted {
            q1: Some(PersistedQ1 {
                records,
                cursor: Some(PersistedCursor {
                    group_id: config.q1.group_id,
                    generation: 1,
                    next: total * 2 + 10,
                }),
                wal_records: Some(total * 2 + 10),
            }),
            q2: None,
        };
        let report = reconcile(&events, &persisted).expect("q1 fixture");
        let q1 = &report.lanes["q1"];
        assert_eq!(q1.offered_measured, measured);
        assert_eq!(q1.ack_latency.count, measured);
        assert_eq!(q1.consumer_ack_latency.count, measured);
        assert_eq!(q1.consumer_ack_latency.max_ns, Some(10));
        assert_eq!(q1.missing_warmup_deliveries, 0);
    }

    #[test]
    fn real_delivery_before_its_offer_is_rejected() {
        let config = q0_only_config(false);
        let events = q0_events(&config, 0, 3, &[]);
        let mut reordered = events.clone();
        let delivery = reordered
            .iter()
            .position(|event| matches!(event, D01Event::Delivery { .. }))
            .unwrap();
        let moved = reordered.remove(delivery);
        reordered.insert(1, moved);
        assert!(reconcile(&reordered, &good_persisted(&config)).is_err());
    }
}
