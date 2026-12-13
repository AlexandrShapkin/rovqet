//! D-02 evidence journal and independent JetStream/Core oracle.
//!
//! The generator records only what it observed: offers, sent operations, local Core
//! enqueue, JetStream PubAck, application delivery and confirmed consumer ACK. The
//! runner records external stream/consumer checks and post-restart observations. This
//! module re-derives the aggregates from those raw sources and never upgrades a stored
//! acknowledgement into a proof of a per-ACK filesystem barrier.
#![forbid(unsafe_code)]

use super::{LatencyDistribution, digest};
use crate::d01::{DurableLaneConfig, Lane, LaneConfig};
use crate::validity::{GenerationValidity, evaluate as evaluate_validity};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;

const MAX_EVENT_LINE: u64 = 64 * 1024;
const MAX_EVENT_RECORDS: usize = 2_000_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct D02DurableLane {
    pub lane: Lane,
    pub config: DurableLaneConfig,
    pub replicas: usize,
    pub subject_base: String,
    pub stream_base: String,
    pub consumer_base: String,
}

impl D02DurableLane {
    pub fn stream_name(&self) -> String {
        format!("{}-{}", self.stream_base, self.lane.as_str())
    }
    pub fn consumer_name(&self) -> String {
        format!("{}-{}", self.consumer_base, self.lane.as_str())
    }
    pub fn subject(&self) -> String {
        format!("{}.{}", self.subject_base, self.lane.as_str())
    }
    fn validate(&self, name: &str) -> Result<(), String> {
        if !matches!(self.lane, Lane::Q1 | Lane::Q2)
            || self.replicas == 0
            || self.replicas > 3
            || self.subject_base.is_empty()
            || self.stream_base.is_empty()
            || self.consumer_base.is_empty()
            || self.subject_base.len() > 128
            || self.stream_base.len() > 128
            || self.consumer_base.len() > 128
            || self.config.rate == 0
            || self.config.publishers == 0
            || self.config.publishers > 1000
            || self.config.rate > 1_000_000
            || self.config.payload_bytes < 20
            || self.config.payload_bytes > 1024 * 1024
            || self.config.topic.is_empty()
            || self.config.group_id == 0
        {
            return Err(format!("invalid D-02 durable lane {name}"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct D02RunConfig {
    pub seed: u64,
    pub warmup_secs: f64,
    pub steady_secs: f64,
    pub drain_ms: u64,
    pub max_inflight: usize,
    pub backend: String,
    pub lane: Lane,
    pub q0_topic: String,
    pub q0: LaneConfig,
    pub durable: DurableLaneConfig,
    pub subject_base: String,
    pub stream_base: String,
    pub consumer_base: String,
    pub replicas: usize,
    #[serde(default = "default_evidence_class")]
    pub evidence_class: String,
    #[serde(default)]
    pub second: Option<D02DurableLane>,
}

fn default_evidence_class() -> String {
    "exploratory".into()
}

impl D02RunConfig {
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
            || self.replicas == 0
            || self.replicas > 3
        {
            return Err("invalid D-02 timing or queue configuration".into());
        }
        self.primary_lane().validate("primary")?;
        if let Some(second) = &self.second {
            second.validate("second")?;
            if second.lane == self.lane {
                return Err("D-02 primary and second durable lanes must differ".into());
            }
        }
        if self.q0.rate > 0
            && (self.q0.publishers == 0
                || self.q0.subscribers == 0
                || self.q0.publishers > 1000
                || self.q0.subscribers > 4096
                || self.q0.rate > 1_000_000
                || self.q0.payload_bytes < 20
                || self.q0.payload_bytes > 1024 * 1024)
        {
            return Err("invalid D-02 Core lane configuration".into());
        }
        Ok(())
    }

    pub fn total_messages(&self, rate: u64) -> u64 {
        ((self.warmup_secs * rate as f64).ceil() as u64)
            + ((self.steady_secs * rate as f64).ceil() as u64)
    }

    pub fn warmup_messages(&self, rate: u64) -> u64 {
        (self.warmup_secs * rate as f64).ceil() as u64
    }

    pub fn primary_lane(&self) -> D02DurableLane {
        D02DurableLane {
            lane: self.lane,
            config: self.durable.clone(),
            replicas: self.replicas,
            subject_base: self.subject_base.clone(),
            stream_base: self.stream_base.clone(),
            consumer_base: self.consumer_base.clone(),
        }
    }

    pub fn durable_lanes(&self) -> Vec<D02DurableLane> {
        let mut lanes = vec![self.primary_lane()];
        if let Some(second) = &self.second {
            lanes.push(second.clone());
        }
        lanes
    }

    pub fn lane_config(&self, lane: Lane) -> Option<D02DurableLane> {
        self.durable_lanes()
            .into_iter()
            .find(|entry| entry.lane == lane)
    }

    pub fn stream_name(&self) -> String {
        self.primary_lane().stream_name()
    }

    pub fn consumer_name(&self) -> String {
        self.primary_lane().consumer_name()
    }

    pub fn subject(&self) -> String {
        self.primary_lane().subject()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum D02AckKind {
    /// NATS Core local client enqueue; never server admission or receipt.
    PublishedUnconfirmed,
    /// JetStream PubAck: the server stored the message under its configured mode.
    Stored,
    Rejected,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum D02Event {
    RunStart {
        at_ns: u64,
        config: D02RunConfig,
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
        outcome: D02AckKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stream_sequence: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duplicate: Option<bool>,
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
        stream_sequence: Option<u64>,
    },
    ConsumerAck {
        lane: Lane,
        id: u64,
        subscriber: usize,
        at_ns: u64,
        stream_sequence: u64,
        confirmed: bool,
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

impl D02Event {
    pub fn at_ns(&self) -> u64 {
        match self {
            Self::RunStart { at_ns, .. }
            | Self::Offer { at_ns, .. }
            | Self::Sent { at_ns, .. }
            | Self::Ack { at_ns, .. }
            | Self::Shed { at_ns, .. }
            | Self::Delivery { at_ns, .. }
            | Self::ConsumerAck { at_ns, .. }
            | Self::Error { at_ns, .. }
            | Self::RunEnd { at_ns, .. } => *at_ns,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct D02Peer {
    pub name: String,
    pub current: bool,
    #[serde(default)]
    pub offline: bool,
    #[serde(default)]
    pub lag: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct D02ClusterCheck {
    pub name: Option<String>,
    pub leader: Option<String>,
    #[serde(default)]
    pub replicas: Vec<D02Peer>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct D02StreamCheck {
    pub name: String,
    pub config_replicas: usize,
    pub state_messages: u64,
    pub state_first_sequence: u64,
    pub state_last_sequence: u64,
    pub storage: String,
    pub cluster: Option<D02ClusterCheck>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct D02ConsumerCheck {
    pub name: String,
    pub stream: String,
    pub delivered_stream_sequence: u64,
    pub ack_floor_stream_sequence: u64,
    pub num_ack_pending: u64,
    pub num_pending: u64,
    pub ack_policy: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct D02StoredMessage {
    pub sequence: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<usize>,
    pub digest: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct D02Check {
    pub schema: String,
    pub lane: Lane,
    pub stream: D02StreamCheck,
    pub consumer: D02ConsumerCheck,
    pub messages: Vec<D02StoredMessage>,
    pub fetch_checked: bool,
    pub fetch_empty: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct D02NodeProvenance {
    pub node: String,
    pub config_sha256: String,
    pub sync_always: bool,
    pub sync_interval_ns: u64,
    pub effective_store_dir: String,
    pub store_fstype: String,
    pub store_persistent: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct D02Provenance {
    pub schema: String,
    pub server_version: String,
    pub server_sha256: String,
    pub release_archive_url: String,
    pub release_archive_sha256: String,
    pub source_archive_url: String,
    pub source_archive_sha256: String,
    pub config_sha256: String,
    pub nodes: Vec<D02NodeProvenance>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct D02Restart {
    pub signal: String,
    pub same_store_dirs: bool,
    pub pre_store_dirs: Vec<String>,
    pub post_store_dirs: Vec<String>,
    #[serde(default)]
    pub pre_sync_always: Vec<bool>,
    #[serde(default)]
    pub post_sync_always: Vec<bool>,
    pub pre_pids: Vec<u32>,
    pub post_pids: Vec<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct D02Evidence {
    pub schema: String,
    pub primary_pre_restart: D02Check,
    #[serde(default)]
    pub primary_post_restart: Option<D02Check>,
    #[serde(default)]
    pub second_pre_restart: Option<D02Check>,
    #[serde(default)]
    pub second_post_restart: Option<D02Check>,
    #[serde(default)]
    pub restart: Option<D02Restart>,
    pub provenance: D02Provenance,
}

#[derive(Debug, Clone, Serialize)]
pub struct D02LaneReport {
    pub offered: u64,
    pub offered_measured: u64,
    pub offered_warmup: u64,
    pub sent: u64,
    pub published_unconfirmed: u64,
    pub stored: u64,
    pub rejected: u64,
    pub unknown: u64,
    pub shed: u64,
    pub shed_measured: u64,
    pub delivered: u64,
    pub delivered_measured: u64,
    pub delivered_warmup: u64,
    pub expected_measured_deliveries: u64,
    pub missing_measured_deliveries: u64,
    pub duplicate_deliveries: u64,
    pub corrupt_deliveries: u64,
    pub unexpected_deliveries: u64,
    pub consumer_acked_confirmed: u64,
    pub consumer_acked_measured: u64,
    pub offer_span_secs: Option<f64>,
    pub offered_per_sec: Option<f64>,
    pub max_offer_lateness_ns: u64,
    pub late_offers: u64,
    pub ack_latency: LatencyDistribution,
    pub e2e_latency: LatencyDistribution,
    pub send_to_receipt_latency: LatencyDistribution,
    pub consumer_ack_latency: LatencyDistribution,
    pub ack_clock_span: String,
    pub e2e_clock_span: String,
    pub validity: GenerationValidity,
}

#[derive(Debug, Clone, Serialize)]
pub struct D02EvidenceReport {
    pub stream_name: String,
    pub consumer_name: String,
    pub expected_replicas: usize,
    pub actual_replicas: usize,
    pub cluster_members: usize,
    pub all_members_current: bool,
    pub all_nodes_sync_always: bool,
    pub all_stores_persistent: bool,
    pub effective_store_dirs: Vec<String>,
    pub pre_last_sequence: u64,
    pub pre_ack_floor: u64,
    pub pre_ack_pending: u64,
    pub pre_ack_complete: bool,
    pub post_last_sequence: Option<u64>,
    pub post_ack_floor: Option<u64>,
    pub post_ack_pending: Option<u64>,
    pub restart_signal: Option<String>,
    pub same_store_dirs: bool,
    pub same_sync_mode: bool,
    pub post_replication_ok: bool,
    pub post_fetch_empty: bool,
    pub stored_digest_match: bool,
    pub post_messages_preserved: bool,
    pub post_ack_floor_not_regressed: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct D02Comparability {
    pub metric_delivery: String,
    pub publication_ack: String,
    pub consumer_ack: String,
    pub replication_factor: String,
    pub durability: String,
    pub reasons: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct D02Report {
    pub schema: &'static str,
    pub valid: bool,
    pub config: D02RunConfig,
    pub lanes: BTreeMap<String, D02LaneReport>,
    pub evidence: D02EvidenceReport,
    pub comparability: D02Comparability,
    #[serde(default)]
    pub second_evidence: Option<D02EvidenceReport>,
    #[serde(default)]
    pub second_comparability: Option<D02Comparability>,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone)]
struct AckState {
    stream_sequence: Option<u64>,
}

#[derive(Debug, Clone)]
struct DeliveryState {
    at_ns: u64,
    stream_sequence: Option<u64>,
}

#[derive(Debug, Clone)]
struct OfferState {
    measured: bool,
    digest: String,
    offer_at: u64,
    sent: Option<u64>,
    outcome: Option<AckState>,
    shed: bool,
    deliveries: BTreeMap<usize, DeliveryState>,
    consumer_acked: BTreeSet<usize>,
}

#[derive(Default)]
struct LaneAccum {
    offers: BTreeMap<u64, OfferState>,
    next_sequence: BTreeMap<usize, u64>,
    offered_total: u64,
    offered_measured: u64,
    offered_warmup: u64,
    sent: u64,
    published_unconfirmed: u64,
    stored: u64,
    rejected: u64,
    unknown: u64,
    shed: u64,
    shed_measured: u64,
    delivered: u64,
    delivered_measured: u64,
    delivered_warmup: u64,
    duplicate_deliveries: u64,
    corrupt_deliveries: u64,
    unexpected_deliveries: u64,
    consumer_acked_confirmed: u64,
    consumer_acked_measured: u64,
    first_measured_offer: Option<u64>,
    last_measured_offer: Option<u64>,
    max_offer_lateness: u64,
    max_lateness_offer_id: Option<u64>,
    late_offers: u64,
    ack_latency: LatencyDistribution,
    e2e_latency: LatencyDistribution,
    send_to_receipt_latency: LatencyDistribution,
    consumer_ack_latency: LatencyDistribution,
}

pub fn load_events(path: impl AsRef<Path>) -> Result<Vec<D02Event>, String> {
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
            return Err(format!("truncated/oversized D-02 JSONL line {number}"));
        }
        if events.len() >= MAX_EVENT_RECORDS {
            return Err("D-02 event record bound exhausted".into());
        }
        let event: D02Event = serde_json::from_slice(&line)
            .map_err(|e| format!("invalid D-02 JSONL line {number}: {e}"))?;
        events.push(event);
    }
    Ok(events)
}

pub fn load_evidence(path: impl AsRef<Path>) -> Result<D02Evidence, String> {
    let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
    serde_json::from_slice(&bytes).map_err(|e| format!("invalid D-02 external evidence: {e}"))
}

/// Reconcile raw generator events against the runner's external stream/consumer and
/// restart evidence. The function never infers an fsync, admission or quorum result
/// from a successful API call alone.
pub fn reconcile(events: &[D02Event], evidence: &D02Evidence) -> Result<D02Report, String> {
    if evidence.schema != "rovqet-d02-evidence-v1" {
        return Err("unexpected D-02 evidence schema".into());
    }
    let mut config: Option<D02RunConfig> = None;
    let mut lanes: BTreeMap<Lane, LaneAccum> = BTreeMap::new();
    for lane in [Lane::Q0, Lane::Q1, Lane::Q2] {
        lanes.insert(lane, LaneAccum::default());
    }
    let mut errors = 0u64;
    let mut ended = false;

    for event in events {
        if ended {
            return Err("D-02 event after run_end".into());
        }
        match event {
            D02Event::RunStart { config: run, .. } => {
                if config.is_some() {
                    return Err("duplicate D-02 run_start".into());
                }
                run.validate()?;
                config = Some(run.clone());
            }
            D02Event::Error { .. } => errors += 1,
            D02Event::RunEnd {
                outcome, detail, ..
            } => {
                if ended {
                    return Err("duplicate D-02 run_end".into());
                }
                if outcome != "complete" {
                    return Err(format!(
                        "generator run_end is {outcome}: {}",
                        detail.as_deref().unwrap_or("no detail")
                    ));
                }
                ended = true;
            }
            D02Event::Offer {
                lane,
                id,
                publisher,
                sequence,
                measured,
                scheduled_ns,
                at_ns,
                digest: payload_digest,
            } => {
                let cfg = config.as_ref().ok_or("offer before run_start")?;
                let (publishers, _, rate) = lane_shape(cfg, *lane);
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
                if lateness > accum.max_offer_lateness {
                    accum.max_offer_lateness = lateness;
                    accum.max_lateness_offer_id = Some(*id);
                }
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
                        consumer_acked: BTreeSet::new(),
                    },
                );
            }
            D02Event::Sent { lane, id, at_ns } => {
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
            D02Event::Ack {
                lane,
                id,
                at_ns,
                outcome,
                stream_sequence,
                duplicate,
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
                match (*lane, *outcome) {
                    (Lane::Q0, D02AckKind::PublishedUnconfirmed) => {
                        if stream_sequence.is_some() || duplicate.is_some() {
                            return Err("Core publish must not carry a JetStream sequence".into());
                        }
                        accum.published_unconfirmed += 1;
                    }
                    (Lane::Q1 | Lane::Q2, D02AckKind::Stored) => {
                        let sequence = stream_sequence.ok_or_else(|| {
                            format!("{} stored ack lacks a stream sequence", lane.as_str())
                        })?;
                        if sequence == 0 {
                            return Err("JetStream stream sequence starts at one".into());
                        }
                        if duplicate.unwrap_or(false) {
                            return Err(format!(
                                "{} stream sequence {sequence} is a duplicate PubAck",
                                lane.as_str()
                            ));
                        }
                        accum.stored += 1;
                        if offer.measured {
                            accum.ack_latency.record(*at_ns - sent);
                        }
                    }
                    (_, D02AckKind::Rejected) => accum.rejected += 1,
                    (_, D02AckKind::Unknown) => accum.unknown += 1,
                    _ => {
                        return Err(format!(
                            "{} has the wrong D-02 acknowledgement class {:?} for backend {}",
                            lane.as_str(),
                            outcome,
                            cfg.backend
                        ));
                    }
                }
                offer.outcome = Some(AckState {
                    stream_sequence: *stream_sequence,
                });
            }
            D02Event::Shed {
                lane, id, at_ns, ..
            } => {
                let accum = lanes.get_mut(lane).expect("lane accumulator");
                let offer = accum
                    .offers
                    .get_mut(id)
                    .ok_or_else(|| format!("{} shed without offer {id}", lane.as_str()))?;
                if offer.shed || offer.sent.is_some() || offer.outcome.is_some() {
                    return Err(format!("{} repeated/late shed for {id}", lane.as_str()));
                }
                if *at_ns < offer.offer_at {
                    return Err(format!("{} shed predates offer for {id}", lane.as_str()));
                }
                offer.shed = true;
                accum.shed += 1;
                if offer.measured {
                    accum.shed_measured += 1;
                }
            }
            D02Event::Delivery {
                lane,
                id,
                subscriber,
                measured,
                at_ns,
                digest: received_digest,
                stream_sequence,
            } => {
                let accum = lanes.get_mut(lane).expect("lane accumulator");
                let offer = accum
                    .offers
                    .get_mut(id)
                    .ok_or_else(|| format!("{} delivery without offer {id}", lane.as_str()))?;
                if *at_ns < offer.offer_at {
                    return Err(format!(
                        "{} delivery predates offer for {id}",
                        lane.as_str()
                    ));
                }
                if *measured != offer.measured {
                    return Err(format!(
                        "{} delivery measurement flag contradicts offer {id}",
                        lane.as_str()
                    ));
                }
                if *received_digest != offer.digest {
                    accum.corrupt_deliveries += 1;
                    return Err(format!(
                        "{} delivery digest mismatch for {id}",
                        lane.as_str()
                    ));
                }
                match *lane {
                    Lane::Q0 => {
                        if stream_sequence.is_some() {
                            return Err("Core delivery must not carry a stream sequence".into());
                        }
                        if *subscriber >= config.as_ref().unwrap().q0.subscribers {
                            return Err("Core delivery subscriber exceeds configuration".into());
                        }
                    }
                    Lane::Q1 | Lane::Q2 => {
                        if *subscriber != 0 {
                            return Err("durable consumer has exactly one subscriber".into());
                        }
                        if stream_sequence.is_none() {
                            return Err(format!(
                                "{} durable delivery lacks a stream sequence for {id}",
                                lane.as_str()
                            ));
                        }
                    }
                }
                if offer.deliveries.contains_key(subscriber) {
                    accum.duplicate_deliveries += 1;
                    return Err(format!(
                        "{} duplicate delivery for {id} to subscriber {subscriber}",
                        lane.as_str()
                    ));
                }
                offer.deliveries.insert(
                    *subscriber,
                    DeliveryState {
                        at_ns: *at_ns,
                        stream_sequence: *stream_sequence,
                    },
                );
                accum.delivered += 1;
                if offer.measured {
                    accum.delivered_measured += 1;
                    accum.e2e_latency.record(*at_ns - offer.offer_at);
                    accum
                        .send_to_receipt_latency
                        .record(*at_ns - offer.sent.expect("delivery requires send"));
                } else {
                    accum.delivered_warmup += 1;
                }
            }
            D02Event::ConsumerAck {
                lane,
                id,
                subscriber,
                at_ns,
                stream_sequence,
                confirmed,
            } => {
                let accum = lanes.get_mut(lane).expect("lane accumulator");
                let offer = accum
                    .offers
                    .get_mut(id)
                    .ok_or_else(|| format!("{} consumer ack without offer {id}", lane.as_str()))?;
                let delivery = offer.deliveries.get(subscriber).ok_or_else(|| {
                    format!(
                        "{} consumer ack without delivery for {id} subscriber {subscriber}",
                        lane.as_str()
                    )
                })?;
                if *at_ns < delivery.at_ns {
                    return Err("consumer ack predates delivery".into());
                }
                if delivery.stream_sequence != Some(*stream_sequence) {
                    return Err(format!(
                        "{} consumer ack stream sequence contradicts delivery for {id}",
                        lane.as_str()
                    ));
                }
                if !confirmed {
                    return Err("consumer ack is not server-confirmed".into());
                }
                if !offer.consumer_acked.insert(*subscriber) {
                    return Err(format!(
                        "{} duplicate consumer ack for {id} subscriber {subscriber}",
                        lane.as_str()
                    ));
                }
                accum.consumer_acked_confirmed += 1;
                if offer.measured {
                    accum.consumer_acked_measured += 1;
                    accum.consumer_ack_latency.record(*at_ns - delivery.at_ns);
                }
            }
        }
    }

    let config = config.ok_or("missing D-02 run_start")?;
    if !ended {
        return Err("missing D-02 run_end".into());
    }
    if errors > 0 {
        return Err(format!("D-02 generator emitted {errors} error event(s)"));
    }

    let mut reports = BTreeMap::new();
    let mut structural_errors = Vec::new();
    let mut stored_digests: BTreeMap<Lane, BTreeMap<u64, String>> = BTreeMap::new();
    for lane in [Lane::Q0, Lane::Q1, Lane::Q2] {
        let accum = lanes.remove(&lane).expect("lane accumulator");
        let (_, subscribers, rate) = lane_shape(&config, lane);
        if rate == 0 {
            continue;
        }
        let mut missing = 0u64;
        let mut consumer_missing = 0u64;
        for (id, offer) in &accum.offers {
            if offer.outcome.is_none() && !offer.shed {
                structural_errors.push(format!(
                    "{} offer {id} has no terminal outcome",
                    lane.as_str()
                ));
            }
            if lane != Lane::Q0 {
                let stored = offer.outcome.as_ref().and_then(|ack| ack.stream_sequence);
                for delivery in offer.deliveries.values() {
                    if stored != delivery.stream_sequence {
                        structural_errors.push(format!(
                            "{} delivered stream sequence contradicts PubAck for {id}",
                            lane.as_str()
                        ));
                    }
                }
            }
            if offer.measured {
                let expected = if lane == Lane::Q0 { subscribers } else { 1 };
                for subscriber in 0..expected {
                    if !offer.deliveries.contains_key(&subscriber) {
                        missing += 1;
                    }
                }
                if lane != Lane::Q0 && !offer.consumer_acked.contains(&0) {
                    consumer_missing += 1;
                }
            }
        }
        let expected_measured_deliveries = accum.offered_measured
            * (if lane == Lane::Q0 {
                subscribers as u64
            } else {
                1
            });
        let offer_span_secs = match (accum.first_measured_offer, accum.last_measured_offer) {
            (Some(first), Some(last)) if last > first => Some((last - first) as f64 / 1e9),
            _ => None,
        };
        let offered_per_sec = offer_span_secs.and_then(|span| {
            (accum.offered_measured > 1).then(|| (accum.offered_measured - 1) as f64 / span)
        });
        if accum.shed_measured > 0 {
            structural_errors.push(format!("{} shed measured offers", lane.as_str()));
        }
        if accum.rejected > 0 || accum.unknown > 0 {
            structural_errors.push(format!(
                "{} has rejected={} unknown={} outcomes",
                lane.as_str(),
                accum.rejected,
                accum.unknown
            ));
        }
        if missing > 0 {
            structural_errors.push(format!(
                "{} missing {missing} measured application deliveries",
                lane.as_str()
            ));
        }
        if consumer_missing > 0 {
            structural_errors.push(format!(
                "{} missing {consumer_missing} confirmed measured consumer ACKs",
                lane.as_str()
            ));
        }
        let lane_digests = accum
            .offers
            .values()
            .filter_map(|offer| {
                offer
                    .outcome
                    .as_ref()
                    .and_then(|ack| ack.stream_sequence)
                    .map(|sequence| (sequence, offer.digest.clone()))
            })
            .collect::<BTreeMap<_, _>>();
        if lane != Lane::Q0 && lane_digests.len() as u64 != accum.stored {
            structural_errors.push(format!(
                "{} stored ack count {} does not match unique stream sequences {}",
                lane.as_str(),
                accum.stored,
                lane_digests.len()
            ));
        }
        if lane != Lane::Q0 {
            stored_digests.insert(lane, lane_digests);
        }
        let mut pressure_reasons = Vec::new();
        if accum.shed_measured > 0 {
            pressure_reasons.push("measured client-shed offers".into());
        }
        if accum.rejected > 0 {
            pressure_reasons.push(format!("{} rejected outcomes", accum.rejected));
        }
        if accum.unknown > 0 {
            pressure_reasons.push(format!("{} unknown outcomes", accum.unknown));
        }
        if missing > 0 {
            pressure_reasons.push(format!("{missing} missing measured deliveries"));
        }
        if consumer_missing > 0 {
            pressure_reasons.push(format!(
                "{consumer_missing} missing confirmed consumer ACKs"
            ));
        }
        if accum.duplicate_deliveries > 0
            || accum.corrupt_deliveries > 0
            || accum.unexpected_deliveries > 0
        {
            pressure_reasons.push("duplicate/corrupt/unexpected delivery evidence".into());
        }
        let validity = evaluate_validity(
            rate,
            config.steady_secs,
            accum.offered_measured,
            accum.first_measured_offer,
            accum.last_measured_offer,
            accum.max_offer_lateness,
            accum.max_lateness_offer_id,
            accum.late_offers,
            pressure_reasons,
            false,
        );
        if !validity.schedule_valid {
            structural_errors.push(format!(
                "{} schedule invalid: {:?}",
                lane.as_str(),
                validity.validity_reasons
            ));
        }
        if validity.pressure_observed {
            structural_errors.push(format!(
                "{} pressure observed: {:?}",
                lane.as_str(),
                validity.pressure_reasons
            ));
        }
        let report = D02LaneReport {
            offered: accum.offered_total,
            offered_measured: accum.offered_measured,
            offered_warmup: accum.offered_warmup,
            sent: accum.sent,
            published_unconfirmed: accum.published_unconfirmed,
            stored: accum.stored,
            rejected: accum.rejected,
            unknown: accum.unknown,
            shed: accum.shed,
            shed_measured: accum.shed_measured,
            delivered: accum.delivered,
            delivered_measured: accum.delivered_measured,
            delivered_warmup: accum.delivered_warmup,
            expected_measured_deliveries,
            missing_measured_deliveries: missing,
            duplicate_deliveries: accum.duplicate_deliveries,
            corrupt_deliveries: accum.corrupt_deliveries,
            unexpected_deliveries: accum.unexpected_deliveries,
            consumer_acked_confirmed: accum.consumer_acked_confirmed,
            consumer_acked_measured: accum.consumer_acked_measured,
            offer_span_secs,
            offered_per_sec,
            max_offer_lateness_ns: accum.max_offer_lateness,
            late_offers: accum.late_offers,
            ack_latency: accum.ack_latency.finalized(),
            e2e_latency: accum.e2e_latency.finalized(),
            send_to_receipt_latency: accum.send_to_receipt_latency.finalized(),
            consumer_ack_latency: accum.consumer_ack_latency.finalized(),
            ack_clock_span: "send -> successful terminal ACK only".into(),
            e2e_clock_span: "offer -> first valid receipt; send -> receipt retained separately"
                .into(),
            validity,
        };
        reports.insert(lane.as_str().to_string(), report);
    }

    let primary_lane = config.primary_lane();
    let primary_report = reports
        .get(primary_lane.lane.as_str())
        .ok_or("configured primary durable lane is absent from the journal")?;
    let empty_digests = BTreeMap::new();
    let primary_evidence = reconcile_evidence(
        &config,
        &primary_lane,
        stored_digests
            .get(&primary_lane.lane)
            .unwrap_or(&empty_digests),
        &evidence.primary_pre_restart,
        evidence.primary_post_restart.as_ref(),
        evidence.restart.as_ref(),
        &evidence.provenance,
    )?;
    check_evidence_errors(&primary_lane, &primary_evidence, &mut structural_errors);
    let primary_comparability = comparability(&primary_evidence, primary_report);

    let mut second_evidence = None;
    let mut second_comparability = None;
    if let Some(second_lane) = &config.second {
        let second_report = reports
            .get(second_lane.lane.as_str())
            .ok_or("configured second durable lane is absent from the journal")?;
        let pre = evidence
            .second_pre_restart
            .as_ref()
            .ok_or("missing second-lane pre-restart evidence")?;
        let report = reconcile_evidence(
            &config,
            second_lane,
            stored_digests
                .get(&second_lane.lane)
                .unwrap_or(&empty_digests),
            pre,
            evidence.second_post_restart.as_ref(),
            evidence.restart.as_ref(),
            &evidence.provenance,
        )?;
        check_evidence_errors(second_lane, &report, &mut structural_errors);
        second_comparability = Some(comparability(&report, second_report));
        second_evidence = Some(report);
    }
    let valid = structural_errors.is_empty();

    Ok(D02Report {
        schema: "rovqet-d02-oracle-v1",
        valid,
        config,
        lanes: reports,
        evidence: primary_evidence,
        comparability: primary_comparability,
        second_evidence,
        second_comparability,
        errors: structural_errors,
    })
}

fn check_evidence_errors(
    lane: &D02DurableLane,
    evidence: &D02EvidenceReport,
    errors: &mut Vec<String>,
) {
    if !evidence.pre_ack_complete {
        errors.push(format!(
            "{} pre-restart consumer ack floor did not close the measured stream",
            lane.lane.as_str()
        ));
    }
    if !evidence.stored_digest_match {
        errors.push(format!(
            "{} stored stream identity/digest does not match the journal",
            lane.lane.as_str()
        ));
    }
    if !evidence.post_messages_preserved {
        errors.push(format!(
            "{} post-restart stream messages were not preserved",
            lane.lane.as_str()
        ));
    }
    if !evidence.post_ack_floor_not_regressed {
        errors.push(format!(
            "{} post-restart consumer ack floor regressed",
            lane.lane.as_str()
        ));
    }
    if !evidence.same_store_dirs {
        errors.push(format!(
            "{} restart did not use the same store directories",
            lane.lane.as_str()
        ));
    }
    if !evidence.post_replication_ok {
        errors.push(format!(
            "{} post-restart stream replication/placement was not observed",
            lane.lane.as_str()
        ));
    }
    if evidence.restart_signal.as_deref() != Some("SIGKILL") {
        errors.push(format!(
            "{} restart signal is not the declared SIGKILL",
            lane.lane.as_str()
        ));
    }
}

fn lane_shape(config: &D02RunConfig, lane: Lane) -> (usize, usize, u64) {
    match lane {
        Lane::Q0 => (config.q0.publishers, config.q0.subscribers, config.q0.rate),
        Lane::Q1 | Lane::Q2 => config
            .lane_config(lane)
            .map(|entry| (entry.config.publishers, 1, entry.config.rate))
            .unwrap_or((0, 0, 0)),
    }
}

fn cluster_state(check: &D02Check, expected: usize) -> (usize, bool) {
    let actual = check
        .stream
        .cluster
        .as_ref()
        .map(|cluster| {
            let leader = usize::from(cluster.leader.is_some());
            if cluster.replicas.is_empty() && leader == 0 {
                check.stream.config_replicas
            } else {
                cluster.replicas.len() + leader
            }
        })
        .unwrap_or(check.stream.config_replicas);
    let current = if expected == 1 && actual == 1 {
        true
    } else {
        check
            .stream
            .cluster
            .as_ref()
            .map(|cluster| {
                actual == expected
                    && cluster.leader.is_some()
                    && !cluster.replicas.is_empty()
                    && cluster
                        .replicas
                        .iter()
                        .all(|peer| peer.current && !peer.offline)
            })
            .unwrap_or(false)
    };
    (actual, current)
}

fn reconcile_evidence(
    config: &D02RunConfig,
    lane: &D02DurableLane,
    stored_digests: &BTreeMap<u64, String>,
    pre: &D02Check,
    post: Option<&D02Check>,
    restart: Option<&D02Restart>,
    provenance: &D02Provenance,
) -> Result<D02EvidenceReport, String> {
    if pre.lane != lane.lane {
        return Err(format!(
            "{} pre-restart evidence lane contradicts configuration",
            lane.lane.as_str()
        ));
    }
    if pre.stream.name != lane.stream_name() {
        return Err(format!(
            "{} pre-restart stream name contradicts configuration",
            lane.lane.as_str()
        ));
    }
    if pre.consumer.name != lane.consumer_name() {
        return Err(format!(
            "{} pre-restart consumer name contradicts configuration",
            lane.lane.as_str()
        ));
    }
    let (actual_replicas, all_members_current) = cluster_state(pre, lane.replicas);
    let cluster_members = actual_replicas;
    let all_nodes_sync_always =
        !provenance.nodes.is_empty() && provenance.nodes.iter().all(|node| node.sync_always);
    let all_stores_persistent =
        !provenance.nodes.is_empty() && provenance.nodes.iter().all(|node| node.store_persistent);
    let mut stored_digest_match = true;
    let mut by_sequence: BTreeMap<u64, &D02StoredMessage> = BTreeMap::new();
    for message in &pre.messages {
        if by_sequence.insert(message.sequence, message).is_some() {
            return Err(format!(
                "duplicate stored stream sequence {} in pre-restart evidence",
                message.sequence
            ));
        }
    }
    for (sequence, expected_digest) in stored_digests {
        let message = by_sequence.get(sequence).ok_or_else(|| {
            format!("stored ack sequence {sequence} is absent from stream evidence")
        })?;
        if &message.digest != expected_digest {
            stored_digest_match = false;
        }
    }
    let stream_total = config.total_messages(lane.config.rate);
    if pre.messages.len() as u64 != stream_total
        || pre.stream.state_messages != stream_total
        || pre.stream.state_last_sequence < stream_total
        || pre.consumer.ack_floor_stream_sequence < stream_total
        || pre.consumer.num_ack_pending != 0
        || pre.consumer.num_pending != 0
    {
        stored_digest_match = false;
    }
    let pre_ack_complete = pre.consumer.ack_floor_stream_sequence >= stream_total
        && pre.consumer.ack_floor_stream_sequence <= pre.stream.state_last_sequence
        && pre.consumer.num_ack_pending == 0
        && pre.consumer.num_pending == 0;
    let pre_ack_floor = pre.consumer.ack_floor_stream_sequence;
    let post_last_sequence = post.map(|check| check.stream.state_last_sequence);
    let post_replication_ok = post
        .map(|check| {
            let (replicas, current) = cluster_state(check, lane.replicas);
            replicas == lane.replicas && current
        })
        .unwrap_or(false);
    let post_ack_floor = post.map(|check| check.consumer.ack_floor_stream_sequence);
    let post_ack_pending = post.map(|check| check.consumer.num_ack_pending);
    let restart =
        restart.ok_or_else(|| format!("{} missing restart evidence", lane.lane.as_str()))?;
    let same_store_dirs = restart.same_store_dirs
        && !restart.pre_store_dirs.is_empty()
        && restart.pre_store_dirs == restart.post_store_dirs;
    let same_sync_mode = !restart.pre_sync_always.is_empty()
        && restart.pre_sync_always == restart.post_sync_always
        && restart.post_sync_always.iter().all(|value| *value);
    let mut post_messages_preserved = false;
    let mut post_ack_floor_not_regressed = false;
    let mut post_fetch_empty = false;
    if let Some(post) = post {
        post_fetch_empty = post.fetch_checked && post.fetch_empty;
        let post_by_sequence: BTreeMap<u64, &D02StoredMessage> = post
            .messages
            .iter()
            .map(|message| (message.sequence, message))
            .collect();
        post_messages_preserved = pre.messages.iter().all(|message| {
            post_by_sequence
                .get(&message.sequence)
                .is_some_and(|other| {
                    other.id == message.id
                        && other.publisher == message.publisher
                        && other.digest == message.digest
                })
        });
        post_ack_floor_not_regressed = post.consumer.ack_floor_stream_sequence >= pre_ack_floor
            && post.consumer.num_ack_pending == 0
            && post.consumer.num_pending == 0;
    }
    Ok(D02EvidenceReport {
        stream_name: pre.stream.name.clone(),
        consumer_name: pre.consumer.name.clone(),
        expected_replicas: lane.replicas,
        actual_replicas,
        cluster_members,
        all_members_current,
        all_nodes_sync_always,
        all_stores_persistent,
        effective_store_dirs: provenance
            .nodes
            .iter()
            .map(|node| node.effective_store_dir.clone())
            .collect(),
        pre_last_sequence: pre.stream.state_last_sequence,
        pre_ack_floor,
        pre_ack_pending: pre.consumer.num_ack_pending,
        pre_ack_complete,
        post_last_sequence,
        post_ack_floor,
        post_ack_pending,
        restart_signal: Some(restart.signal.clone()),
        same_store_dirs,
        same_sync_mode,
        post_replication_ok,
        post_fetch_empty,
        stored_digest_match,
        post_messages_preserved,
        post_ack_floor_not_regressed,
    })
}

fn comparability(evidence: &D02EvidenceReport, durable: &D02LaneReport) -> D02Comparability {
    let mut reasons = Vec::new();
    let delivery_complete = durable.missing_measured_deliveries == 0
        && durable.duplicate_deliveries == 0
        && durable.corrupt_deliveries == 0
        && durable.offered_measured > 0;
    let metric_delivery = if delivery_complete {
        "MATCHED".to_string()
    } else {
        reasons.push("application delivery is incomplete or duplicated".into());
        "NOT_COMPARABLE".to_string()
    };
    let rf_ok = evidence.actual_replicas == evidence.expected_replicas
        && evidence.all_members_current
        && (evidence.expected_replicas == 1
            || evidence.cluster_members == evidence.expected_replicas);
    let replication_factor = if rf_ok {
        "MATCHED".to_string()
    } else {
        reasons.push(format!(
            "actual replicas {} / members {} / current {} do not match expected {}",
            evidence.actual_replicas,
            evidence.cluster_members,
            evidence.all_members_current,
            evidence.expected_replicas
        ));
        "NOT_COMPARABLE".to_string()
    };
    let publication_ack = if !rf_ok
        || !evidence.all_nodes_sync_always
        || !evidence.stored_digest_match
    {
        reasons.push(
            "actual RF/sync mode/stored digest does not demonstrate the declared publication boundary"
                .into(),
        );
        "NOT_COMPARABLE".to_string()
    } else {
        reasons.push(
            "JetStream PubAck is a stored acknowledgement, not a per-ACK fsync or quorum proof"
                .into(),
        );
        "PARTIAL".to_string()
    };
    let consumer_ack = if !evidence.pre_ack_complete
        || evidence.pre_ack_pending != 0
        || evidence.post_ack_floor.is_none()
        || !evidence.post_ack_floor_not_regressed
    {
        reasons
            .push("confirmed consumer ACK lacks complete post-restart ack-floor progress".into());
        "NOT_COMPARABLE".to_string()
    } else {
        reasons.push(
            "double-ACK confirms server processing; consumer state persistence is asynchronous"
                .into(),
        );
        if !evidence.post_fetch_empty {
            reasons.push(
                "post-restart fetch returned a redelivery; ack floor remained complete".into(),
            );
        }
        "PARTIAL".to_string()
    };
    let durability = if !evidence.same_store_dirs
        || !evidence.same_sync_mode
        || !evidence.post_replication_ok
        || !evidence.post_messages_preserved
        || !evidence.post_ack_floor_not_regressed
        || !evidence.all_stores_persistent
    {
        reasons.push(
            "post-restart stored/ack progress did not survive the same-directory restart".into(),
        );
        "NOT_COMPARABLE".to_string()
    } else {
        reasons
            .push("SIGKILL/restart survival on the same store is not a per-ACK fsync proof".into());
        if !evidence.post_fetch_empty {
            reasons.push(
                "post-restart fetch returned a redelivery; this is recorded, not classified as lost ack progress"
                    .into(),
            );
        }
        "PARTIAL".to_string()
    };
    D02Comparability {
        metric_delivery,
        publication_ack,
        consumer_ack,
        replication_factor,
        durability,
        reasons,
    }
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    digest(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::payload;

    fn config() -> D02RunConfig {
        D02RunConfig {
            seed: 42,
            warmup_secs: 1.0,
            steady_secs: 2.0,
            drain_ms: 1000,
            max_inflight: 64,
            backend: "nats-jetstream".into(),
            lane: Lane::Q1,
            q0_topic: "demo".into(),
            q0: LaneConfig {
                rate: 0,
                ..Default::default()
            },
            durable: DurableLaneConfig {
                publishers: 1,
                rate: 10,
                payload_bytes: 256,
                topic: "durable".into(),
                group_id: 9001,
                ..Default::default()
            },
            subject_base: "d02.test".into(),
            stream_base: "d02-test".into(),
            consumer_base: "d02-test-consumer".into(),
            replicas: 1,
            evidence_class: "fixture".into(),
            second: None,
        }
    }

    fn events(cfg: &D02RunConfig) -> Vec<D02Event> {
        let total = cfg.total_messages(cfg.durable.rate);
        let warmup = cfg.warmup_messages(cfg.durable.rate);
        let mut rows = vec![D02Event::RunStart {
            at_ns: 1,
            config: cfg.clone(),
        }];
        for id in 0..total {
            let publisher = (id as usize) % cfg.durable.publishers;
            let body = payload(cfg.seed, id, publisher, cfg.durable.payload_bytes);
            rows.push(D02Event::Offer {
                lane: Lane::Q1,
                id,
                publisher,
                sequence: id / cfg.durable.publishers as u64,
                measured: id >= warmup,
                scheduled_ns: id * 100_000_000,
                at_ns: id * 100_000_000 + 1,
                digest: digest(&body),
            });
            rows.push(D02Event::Sent {
                lane: Lane::Q1,
                id,
                at_ns: id * 100_000_000 + 2,
            });
            rows.push(D02Event::Ack {
                lane: Lane::Q1,
                id,
                at_ns: id * 100_000_000 + 3,
                outcome: D02AckKind::Stored,
                stream_sequence: Some(id + 1),
                duplicate: Some(false),
                detail: None,
            });
            rows.push(D02Event::Delivery {
                lane: Lane::Q1,
                id,
                subscriber: 0,
                measured: id >= warmup,
                at_ns: id * 100_000_000 + 4,
                digest: digest(&body),
                stream_sequence: Some(id + 1),
            });
            rows.push(D02Event::ConsumerAck {
                lane: Lane::Q1,
                id,
                subscriber: 0,
                at_ns: id * 100_000_000 + 5,
                stream_sequence: id + 1,
                confirmed: true,
            });
        }
        rows.push(D02Event::RunEnd {
            at_ns: total * 100_000_000 + 6,
            outcome: "complete".into(),
            detail: None,
        });
        rows
    }

    fn check(cfg: &D02RunConfig) -> D02Check {
        let total = cfg.total_messages(cfg.durable.rate);
        let messages = (1..=total)
            .map(|sequence| {
                let id = sequence - 1;
                let publisher = (id as usize) % cfg.durable.publishers;
                D02StoredMessage {
                    sequence,
                    id: Some(id),
                    publisher: Some(publisher),
                    digest: digest(&payload(cfg.seed, id, publisher, cfg.durable.payload_bytes)),
                }
            })
            .collect();
        D02Check {
            schema: "rovqet-d02-check-v1".into(),
            lane: Lane::Q1,
            stream: D02StreamCheck {
                name: cfg.stream_name(),
                config_replicas: cfg.replicas,
                state_messages: total,
                state_first_sequence: 1,
                state_last_sequence: total,
                storage: "file".into(),
                cluster: None,
            },
            consumer: D02ConsumerCheck {
                name: cfg.consumer_name(),
                stream: cfg.stream_name(),
                delivered_stream_sequence: total,
                ack_floor_stream_sequence: total,
                num_ack_pending: 0,
                num_pending: 0,
                ack_policy: "explicit".into(),
            },
            messages,
            fetch_checked: true,
            fetch_empty: true,
        }
    }

    fn evidence(cfg: &D02RunConfig) -> D02Evidence {
        let pre = check(cfg);
        let post = check(cfg);
        D02Evidence {
            schema: "rovqet-d02-evidence-v1".into(),
            primary_pre_restart: pre,
            primary_post_restart: Some(post),
            second_pre_restart: None,
            second_post_restart: None,
            restart: Some(D02Restart {
                signal: "SIGKILL".into(),
                same_store_dirs: true,
                pre_store_dirs: vec!["/persistent/store".into()],
                post_store_dirs: vec!["/persistent/store".into()],
                pre_sync_always: vec![true],
                post_sync_always: vec![true],
                pre_pids: vec![1],
                post_pids: vec![2],
            }),
            provenance: D02Provenance {
                schema: "rovqet-d02-provenance-v1".into(),
                server_version: "nats-server: v2.11.10".into(),
                server_sha256: "a".repeat(64),
                release_archive_url: "release".into(),
                release_archive_sha256: "b".repeat(64),
                source_archive_url: "source".into(),
                source_archive_sha256: "c".repeat(64),
                config_sha256: "d".repeat(64),
                nodes: vec![D02NodeProvenance {
                    node: "n1".into(),
                    config_sha256: "d".repeat(64),
                    sync_always: true,
                    sync_interval_ns: 120_000_000_000,
                    effective_store_dir: "/persistent/store/jetstream".into(),
                    store_fstype: "ext4".into(),
                    store_persistent: true,
                }],
            },
        }
    }

    #[test]
    fn complete_fixture_is_valid_and_downgrades_ack_claims() {
        let cfg = config();
        let report = reconcile(&events(&cfg), &evidence(&cfg)).unwrap();
        assert!(report.valid, "{:?}", report.errors);
        assert_eq!(report.comparability.metric_delivery, "MATCHED");
        assert_eq!(report.comparability.publication_ack, "PARTIAL");
        assert_eq!(report.comparability.consumer_ack, "PARTIAL");
        assert_eq!(report.comparability.durability, "PARTIAL");
        assert_eq!(report.comparability.replication_factor, "MATCHED");
        let q1 = report.lanes.get("q1").unwrap();
        assert_eq!(q1.offered_measured, 20);
        assert_eq!(q1.ack_latency.count, 20);
        assert_eq!(q1.e2e_latency.count, 20);
        assert_eq!(q1.consumer_ack_latency.count, 20);
    }

    #[test]
    fn wrong_ack_class_and_duplicate_consumer_ack_are_rejected() {
        let cfg = config();
        let mut rows = events(&cfg);
        if let D02Event::Ack { outcome, .. } = &mut rows[3] {
            *outcome = D02AckKind::PublishedUnconfirmed;
        }
        assert!(reconcile(&rows, &evidence(&cfg)).is_err());

        let mut rows = events(&cfg);
        let position = rows
            .iter()
            .position(|event| matches!(event, D02Event::ConsumerAck { .. }))
            .unwrap();
        let duplicate = rows[position].clone();
        rows.insert(position + 1, duplicate);
        assert!(reconcile(&rows, &evidence(&cfg)).is_err());
    }

    #[test]
    fn duplicate_or_missing_stream_evidence_is_rejected() {
        let cfg = config();
        let mut rows = events(&cfg);
        rows.retain(|event| !matches!(event, D02Event::Ack { id, .. } if *id == 5));
        let report = reconcile(&rows, &evidence(&cfg)).unwrap();
        assert!(!report.valid);

        let mut seen = evidence(&cfg);
        seen.primary_pre_restart.messages[0].digest = "0".repeat(64);
        let report = reconcile(&events(&cfg), &seen).unwrap();
        assert!(!report.valid);

        let mut duplicate = evidence(&cfg);
        duplicate
            .primary_pre_restart
            .messages
            .push(duplicate.primary_pre_restart.messages[0].clone());
        assert!(reconcile(&events(&cfg), &duplicate).is_err());
    }

    #[test]
    fn ack_floor_bounds_pending_and_post_restart_are_enforced() {
        let cfg = config();
        let mut ahead = evidence(&cfg);
        ahead.primary_pre_restart.consumer.ack_floor_stream_sequence = 999;
        let report = reconcile(&events(&cfg), &ahead).unwrap();
        assert!(!report.valid);
        assert!(!report.evidence.pre_ack_complete);

        let mut low = evidence(&cfg);
        low.primary_pre_restart.consumer.ack_floor_stream_sequence -= 1;
        let report = reconcile(&events(&cfg), &low).unwrap();
        assert!(!report.valid);

        let mut pending = evidence(&cfg);
        pending.primary_pre_restart.consumer.num_ack_pending = 1;
        let report = reconcile(&events(&cfg), &pending).unwrap();
        assert!(!report.valid);

        let mut missing = evidence(&cfg);
        missing.primary_post_restart = None;
        let report = reconcile(&events(&cfg), &missing).unwrap();
        assert!(!report.valid);
        assert_eq!(report.comparability.durability, "NOT_COMPARABLE");
    }

    #[test]
    fn post_restart_redelivery_is_recorded_not_treated_as_ack_loss() {
        let cfg = config();
        let mut redelivery = evidence(&cfg);
        redelivery
            .primary_post_restart
            .as_mut()
            .unwrap()
            .fetch_empty = false;
        let report = reconcile(&events(&cfg), &redelivery).unwrap();
        assert!(report.valid, "{:?}", report.errors);
        assert_eq!(
            report.comparability.durability, "PARTIAL",
            "{:?}",
            report.comparability
        );
        assert!(
            report
                .comparability
                .reasons
                .iter()
                .any(|reason| reason.contains("redelivery"))
        );
    }

    #[test]
    fn rf_mismatch_and_missing_sync_provenance_downgrade_not_equal() {
        let cfg = config();
        let mut rf = evidence(&cfg);
        rf.primary_pre_restart.stream.config_replicas = 3;
        rf.primary_pre_restart.stream.cluster = Some(D02ClusterCheck {
            name: Some("cluster".into()),
            leader: Some("n1".into()),
            replicas: vec![D02Peer {
                name: "n2".into(),
                current: true,
                offline: false,
                lag: None,
            }],
        });
        let report = reconcile(&events(&cfg), &rf).unwrap();
        assert_eq!(report.comparability.replication_factor, "NOT_COMPARABLE");
        assert_eq!(report.comparability.publication_ack, "NOT_COMPARABLE");

        let mut sync = evidence(&cfg);
        sync.provenance.nodes[0].sync_always = false;
        let report = reconcile(&events(&cfg), &sync).unwrap();
        assert_eq!(report.comparability.publication_ack, "NOT_COMPARABLE");
    }

    #[test]
    fn changed_store_or_lost_post_restart_message_is_not_durability_evidence() {
        let cfg = config();
        let mut changed = evidence(&cfg);
        changed.restart.as_mut().unwrap().post_store_dirs = vec!["/other".into()];
        let report = reconcile(&events(&cfg), &changed).unwrap();
        assert!(!report.valid);
        assert_eq!(report.comparability.durability, "NOT_COMPARABLE");

        let mut lost = evidence(&cfg);
        lost.primary_post_restart.as_mut().unwrap().messages.pop();
        let report = reconcile(&events(&cfg), &lost).unwrap();
        assert!(!report.valid);
        assert_eq!(report.comparability.durability, "NOT_COMPARABLE");
    }

    #[test]
    fn core_configuration_rejects_a_wrong_backend_ack() {
        let mut cfg = config();
        cfg.backend = "nats-core".into();
        cfg.lane = Lane::Q1;
        cfg.durable.rate = 10;
        let mut rows = events(&cfg);
        if let D02Event::Ack { outcome, .. } = &mut rows[3] {
            *outcome = D02AckKind::PublishedUnconfirmed;
        }
        assert!(reconcile(&rows, &evidence(&cfg)).is_err());
    }
    fn lane_events(cfg: &D02RunConfig, lane: &D02DurableLane) -> Vec<D02Event> {
        let total = cfg.total_messages(lane.config.rate);
        let warmup = cfg.warmup_messages(lane.config.rate);
        let mut rows = Vec::new();
        for id in 0..total {
            let publisher = (id as usize) % lane.config.publishers;
            let body = payload(cfg.seed, id, publisher, lane.config.payload_bytes);
            rows.push(D02Event::Offer {
                lane: lane.lane,
                id,
                publisher,
                sequence: id / lane.config.publishers as u64,
                measured: id >= warmup,
                scheduled_ns: id * 100_000_000,
                at_ns: id * 100_000_000 + 1,
                digest: digest(&body),
            });
            rows.push(D02Event::Sent {
                lane: lane.lane,
                id,
                at_ns: id * 100_000_000 + 2,
            });
            rows.push(D02Event::Ack {
                lane: lane.lane,
                id,
                at_ns: id * 100_000_000 + 3,
                outcome: D02AckKind::Stored,
                stream_sequence: Some(id + 1),
                duplicate: Some(false),
                detail: None,
            });
            rows.push(D02Event::Delivery {
                lane: lane.lane,
                id,
                subscriber: 0,
                measured: id >= warmup,
                at_ns: id * 100_000_000 + 4,
                digest: digest(&body),
                stream_sequence: Some(id + 1),
            });
            rows.push(D02Event::ConsumerAck {
                lane: lane.lane,
                id,
                subscriber: 0,
                at_ns: id * 100_000_000 + 5,
                stream_sequence: id + 1,
                confirmed: true,
            });
        }
        rows
    }

    fn lane_check(cfg: &D02RunConfig, lane: &D02DurableLane) -> D02Check {
        let total = cfg.total_messages(lane.config.rate);
        let messages = (1..=total)
            .map(|sequence| {
                let id = sequence - 1;
                let publisher = (id as usize) % lane.config.publishers;
                D02StoredMessage {
                    sequence,
                    id: Some(id),
                    publisher: Some(publisher),
                    digest: digest(&payload(cfg.seed, id, publisher, lane.config.payload_bytes)),
                }
            })
            .collect();
        let cluster = if lane.replicas == 3 {
            Some(D02ClusterCheck {
                name: Some("cluster".into()),
                leader: Some("n1".into()),
                replicas: vec![
                    D02Peer {
                        name: "n2".into(),
                        current: true,
                        offline: false,
                        lag: None,
                    },
                    D02Peer {
                        name: "n3".into(),
                        current: true,
                        offline: false,
                        lag: None,
                    },
                ],
            })
        } else {
            None
        };
        D02Check {
            schema: "rovqet-d02-check-v1".into(),
            lane: lane.lane,
            stream: D02StreamCheck {
                name: lane.stream_name(),
                config_replicas: lane.replicas,
                state_messages: total,
                state_first_sequence: 1,
                state_last_sequence: total,
                storage: "file".into(),
                cluster,
            },
            consumer: D02ConsumerCheck {
                name: lane.consumer_name(),
                stream: lane.stream_name(),
                delivered_stream_sequence: total,
                ack_floor_stream_sequence: total,
                num_ack_pending: 0,
                num_pending: 0,
                ack_policy: "explicit".into(),
            },
            messages,
            fetch_checked: true,
            fetch_empty: true,
        }
    }

    #[test]
    fn mixed_second_lane_is_reconciled_independently() {
        let mut cfg = config();
        cfg.second = Some(D02DurableLane {
            lane: Lane::Q2,
            config: DurableLaneConfig {
                publishers: 2,
                rate: 10,
                payload_bytes: 256,
                topic: "durable-q2".into(),
                group_id: 9002,
                ..Default::default()
            },
            replicas: 3,
            subject_base: "d02.test".into(),
            stream_base: "d02-test".into(),
            consumer_base: "d02-test-consumer".into(),
        });
        let primary = cfg.primary_lane();
        let second = cfg.second.clone().unwrap();
        let mut rows = vec![D02Event::RunStart {
            at_ns: 1,
            config: cfg.clone(),
        }];
        rows.extend(lane_events(&cfg, &primary));
        rows.extend(lane_events(&cfg, &second));
        rows.push(D02Event::RunEnd {
            at_ns: 999_999_999,
            outcome: "complete".into(),
            detail: None,
        });
        let restart = D02Restart {
            signal: "SIGKILL".into(),
            same_store_dirs: true,
            pre_store_dirs: vec!["/persistent/store".into()],
            post_store_dirs: vec!["/persistent/store".into()],
            pre_sync_always: vec![true],
            post_sync_always: vec![true],
            pre_pids: vec![1],
            post_pids: vec![2],
        };
        let mut base = evidence(&cfg);
        base.primary_pre_restart = lane_check(&cfg, &primary);
        base.primary_post_restart = Some(lane_check(&cfg, &primary));
        base.second_pre_restart = Some(lane_check(&cfg, &second));
        base.second_post_restart = Some(lane_check(&cfg, &second));
        base.restart = Some(restart);
        let report = reconcile(&rows, &base).unwrap();
        assert!(report.valid, "{:?}", report.errors);
        assert!(report.second_evidence.is_some());
        assert_eq!(report.second_evidence.unwrap().actual_replicas, 3);
        assert_eq!(
            report.second_comparability.unwrap().replication_factor,
            "MATCHED"
        );
    }

    #[test]
    fn d02_event_after_run_end_is_rejected() {
        let cfg = config();
        let mut rows = events(&cfg);
        rows.push(D02Event::Error {
            lane: None,
            at_ns: 999_999,
            message: "late".into(),
        });
        assert!(reconcile(&rows, &evidence(&cfg)).is_err());
    }

    #[test]
    fn late_schedule_is_visible_separately_from_pressure() {
        let cfg = config();
        let mut rows = events(&cfg);
        let position = rows
            .iter()
            .position(|event| matches!(event, D02Event::Offer { measured: true, .. }))
            .unwrap();
        if let D02Event::Offer { scheduled_ns, .. } = &mut rows[position] {
            *scheduled_ns = 0;
        }
        let report = reconcile(&rows, &evidence(&cfg)).unwrap();
        assert!(
            !report.valid,
            "{:?}",
            report.lanes.get("q1").unwrap().validity
        );
        let q1 = report.lanes.get("q1").unwrap();
        assert!(!q1.validity.schedule_valid);
        assert!(
            q1.validity
                .validity_reasons
                .iter()
                .any(|reason| reason.contains("exceeds threshold"))
        );
    }
    #[test]
    fn puback_histogram_excludes_warmup_and_counts_measured_successes() {
        let cfg = config();
        let mut rows = events(&cfg);
        let warmup_ack = rows
            .iter()
            .position(|event| matches!(event, D02Event::Ack { id, .. } if *id == 0))
            .unwrap();
        if let D02Event::Ack { at_ns, .. } = &mut rows[warmup_ack] {
            *at_ns += 5_000_000_000;
        }
        let report = reconcile(&rows, &evidence(&cfg)).unwrap();
        let q1 = report.lanes.get("q1").unwrap();
        assert_eq!(q1.offered_measured, 20);
        assert_eq!(q1.ack_latency.count, 20);
        assert!(q1.ack_latency.max_ns.unwrap() < 1_000_000_000);
    }
}
