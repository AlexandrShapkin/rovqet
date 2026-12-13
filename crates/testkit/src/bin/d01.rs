//! D-01 real-SDK mixed-QoS generator and independent replay entry point.
//!
//! `d01-load` keeps long-lived authenticated SDK sessions, schedules Q0/Q1/Q2 work
//! from one monotonic origin and writes class-specific JSONL events. `d01-replay`
//! re-derives every aggregate from those events and cross-checks persisted Q1 WAL and
//! Q2 voter/cursor evidence supplied by the external benchmark runner.

use rovqet_sdk::{
    AckOutcome, Client, ClientConfig, ClientError, DeliveryToken, GroupOptions, PartitionRef,
    Priority, PublishOptions, PublishOutcome, Q1PublishOptions, Q2PublishOptions, QoS,
};
use rovqet_testkit::d01::{
    AckKind, D01Event, D01Log, D01Writer, DurableLaneConfig, Lane, Persisted, RunConfig,
    load_events, load_persisted, reconcile,
};
use rovqet_testkit::diag::{
    DEFAULT_MAX_RECORDS, DiagWriter, DiagnosticEvent, DiagnosticLog, Phase,
};
use rovqet_testkit::{digest, payload, payload_identity};
use serde_json::json;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;

#[derive(Clone)]
struct Events {
    writer: D01Writer,
    failed: Arc<AtomicBool>,
    origin: Instant,
    diag: Option<DiagWriter>,
}

impl Events {
    fn now(&self) -> u64 {
        self.origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }

    fn emit(&self, event: D01Event) {
        if self.writer.record(&event).is_err() {
            self.failed.store(true, Ordering::Relaxed);
        }
    }

    fn diag(&self, event: DiagnosticEvent) {
        if let Some(diag) = &self.diag {
            diag.record(event);
        }
    }

    fn diag_failed(&self) -> bool {
        self.diag
            .as_ref()
            .is_some_and(|diag| diag.failed() || diag.truncated())
    }

    fn error(&self, lane: Option<Lane>, message: impl Into<String>) {
        let message = message.into();
        eprintln!("d01 error: {message}");
        self.failed.store(true, Ordering::Relaxed);
        self.emit(D01Event::Error {
            lane,
            at_ns: self.now(),
            message,
        });
    }
}

struct LoadConfig {
    endpoint: SocketAddr,
    output: PathBuf,
    run: RunConfig,
    diag_journal: Option<PathBuf>,
    diag_max_records: u64,
}

#[derive(Clone)]
struct Job {
    id: u64,
    publisher: usize,
    sequence: u64,
    payload: Vec<u8>,
}

struct LoadOutcome {
    failed: bool,
}

fn usage() -> &'static str {
    "usage:\n  d01-load --endpoint 127.0.0.1:PORT --output DIR [options]\n  d01-replay --run DIR\n\n\
     options:\n  --seed N --warmup-secs F --steady-secs F --drain-ms N --max-inflight N\n  \
     --q0-topic NAME --q0-publishers N --q0-subscribers N --q0-rate N --q0-payload-bytes N\n  \
     --q0-allow-pressure true|false\n  \
     --q1-topic NAME --q1-publishers N --q1-rate N --q1-payload-bytes N --q1-tenant-id N\n  \
     --q1-topic-id N --q1-partition-id N --q1-incarnation N --q1-ownership-epoch N\n  \
     --q1-producer-base N --q1-producer-epoch N --q1-group-id N --q1-max-messages N --q1-max-bytes N\n  \
     --q2-topic NAME --q2-publishers N --q2-rate N --q2-payload-bytes N --q2-tenant-id N\n  \
     --q2-topic-id N --q2-partition-id N --q2-incarnation N --q2-ownership-epoch N\n  \
     --q2-producer-base N --q2-producer-epoch N --q2-group-id N --q2-max-messages N --q2-max-bytes N\n  \
     --q2-voters N --q2-healthy true|false
  \
     optional diagnostic side journal: --diag-journal PATH --diag-max-records N"
}

fn parse_values(args: &[String]) -> Result<HashMap<String, String>, String> {
    if args.len() % 2 != 0 {
        return Err("expected --flag value pairs".into());
    }
    let mut values = HashMap::new();
    for pair in args.chunks_exact(2) {
        if !pair[0].starts_with("--") {
            return Err(format!("expected flag, got {}", pair[0]));
        }
        if values.insert(pair[0].clone(), pair[1].clone()).is_some() {
            return Err(format!("duplicate flag {}", pair[0]));
        }
    }
    Ok(values)
}

fn take<T: std::str::FromStr>(
    values: &mut HashMap<String, String>,
    flag: &str,
) -> Result<Option<T>, String> {
    values
        .remove(flag)
        .map(|value| {
            value
                .parse()
                .map_err(|_| format!("invalid value for {flag}: {value}"))
        })
        .transpose()
}

fn take_path(values: &mut HashMap<String, String>, flag: &str) -> Option<PathBuf> {
    values.remove(flag).map(PathBuf::from)
}

fn parse_load(args: &[String]) -> Result<LoadConfig, String> {
    let mut values = parse_values(args)?;
    let endpoint: SocketAddr = values
        .remove("--endpoint")
        .ok_or("missing --endpoint")?
        .parse()
        .map_err(|_| "invalid --endpoint".to_string())?;
    if !endpoint.ip().is_loopback() {
        return Err("D-01 endpoint must be loopback".into());
    }
    let output = take_path(&mut values, "--output").ok_or("missing --output")?;
    let diag_journal = take_path(&mut values, "--diag-journal");
    let diag_max_records =
        take::<u64>(&mut values, "--diag-max-records")?.unwrap_or(DEFAULT_MAX_RECORDS);
    if diag_max_records == 0 {
        return Err("--diag-max-records must be nonzero".into());
    }
    let mut run = RunConfig::default();
    macro_rules! field {
        ($flag:literal, $target:expr) => {
            if let Some(value) = take(&mut values, $flag)? {
                $target = value;
            }
        };
    }
    field!("--seed", run.seed);
    field!("--warmup-secs", run.warmup_secs);
    field!("--steady-secs", run.steady_secs);
    field!("--drain-ms", run.drain_ms);
    field!("--max-inflight", run.max_inflight);
    field!("--q0-topic", run.q0_topic);
    field!("--q0-publishers", run.q0.publishers);
    field!("--q0-subscribers", run.q0.subscribers);
    field!("--q0-rate", run.q0.rate);
    field!("--q0-payload-bytes", run.q0.payload_bytes);
    field!("--q0-allow-pressure", run.q0_allow_pressure);
    field!("--q1-topic", run.q1.topic);
    field!("--q1-publishers", run.q1.publishers);
    field!("--q1-rate", run.q1.rate);
    field!("--q1-payload-bytes", run.q1.payload_bytes);
    field!("--q1-tenant-id", run.q1.tenant_id);
    field!("--q1-topic-id", run.q1.topic_id);
    field!("--q1-partition-id", run.q1.partition_id);
    field!("--q1-incarnation", run.q1.incarnation);
    field!("--q1-ownership-epoch", run.q1.ownership_epoch);
    field!("--q1-producer-base", run.q1.producer_base);
    field!("--q1-producer-epoch", run.q1.producer_epoch);
    field!("--q1-group-id", run.q1.group_id);
    field!("--q1-max-messages", run.q1.max_messages);
    field!("--q1-max-bytes", run.q1.max_bytes);
    field!("--q2-topic", run.q2.topic);
    field!("--q2-publishers", run.q2.publishers);
    field!("--q2-rate", run.q2.rate);
    field!("--q2-payload-bytes", run.q2.payload_bytes);
    field!("--q2-tenant-id", run.q2.tenant_id);
    field!("--q2-topic-id", run.q2.topic_id);
    field!("--q2-partition-id", run.q2.partition_id);
    field!("--q2-incarnation", run.q2.incarnation);
    field!("--q2-ownership-epoch", run.q2.ownership_epoch);
    field!("--q2-producer-base", run.q2.producer_base);
    field!("--q2-producer-epoch", run.q2.producer_epoch);
    field!("--q2-group-id", run.q2.group_id);
    field!("--q2-max-messages", run.q2.max_messages);
    field!("--q2-max-bytes", run.q2.max_bytes);
    field!("--q2-voters", run.q2_voters);
    field!("--q2-healthy", run.q2_healthy);
    if !values.is_empty() {
        return Err(format!(
            "unknown flags: {:?}",
            values.keys().collect::<Vec<_>>()
        ));
    }
    run.validate()?;
    Ok(LoadConfig {
        endpoint,
        output,
        run,
        diag_journal,
        diag_max_records,
    })
}

fn client_config(endpoint: SocketAddr) -> ClientConfig {
    ClientConfig {
        endpoint,
        request_timeout: Duration::from_secs(30),
        ..ClientConfig::default()
    }
}

async fn connect(endpoint: SocketAddr) -> Result<Client, String> {
    Client::connect(client_config(endpoint))
        .await
        .map_err(|error| format!("connect: {error:?}"))
}

fn lane_rate(config: &RunConfig, lane: Lane) -> u64 {
    match lane {
        Lane::Q0 => config.q0.rate,
        Lane::Q1 => config.q1.rate,
        Lane::Q2 => config.q2.rate,
    }
}

fn lane_publishers(config: &RunConfig, lane: Lane) -> usize {
    match lane {
        Lane::Q0 => config.q0.publishers,
        Lane::Q1 => config.q1.publishers,
        Lane::Q2 => config.q2.publishers,
    }
}

fn lane_payload_bytes(config: &RunConfig, lane: Lane) -> usize {
    match lane {
        Lane::Q0 => config.q0.payload_bytes,
        Lane::Q1 => config.q1.payload_bytes,
        Lane::Q2 => config.q2.payload_bytes,
    }
}

fn lane_topic<'a>(config: &'a RunConfig, lane: Lane) -> &'a str {
    match lane {
        Lane::Q0 => &config.q0_topic,
        Lane::Q1 => &config.q1.topic,
        Lane::Q2 => &config.q2.topic,
    }
}

fn lane_durable<'a>(config: &'a RunConfig, lane: Lane) -> Option<&'a DurableLaneConfig> {
    match lane {
        Lane::Q0 => None,
        Lane::Q1 => Some(&config.q1),
        Lane::Q2 => Some(&config.q2),
    }
}

fn lane_partition(durable: &DurableLaneConfig) -> PartitionRef {
    PartitionRef {
        tenant_id: durable.tenant_id,
        topic_id: durable.topic_id,
        partition_id: durable.partition_id,
    }
}

async fn run_condurable_consumer(
    lane: Lane,
    durable: DurableLaneConfig,
    endpoint: SocketAddr,
    events: Events,
    mut stop: watch::Receiver<bool>,
    total: u64,
) {
    let topic = durable.topic.clone();
    let partition = lane_partition(&durable);
    let mut client = match connect(endpoint).await {
        Ok(client) => client,
        Err(error) => {
            events.error(Some(lane), format!("consumer connect: {error}"));
            return;
        }
    };
    let mut generation: Option<u64> = None;
    let mut acked = 0u64;
    let mut finished = false;
    let mut batch_seq = 0u64;
    loop {
        if acked >= total {
            finished = true;
            break;
        }
        if *stop.borrow() {
            break;
        }
        let options = GroupOptions {
            partition,
            incarnation: durable.incarnation as u128,
            group_id: durable.group_id,
            generation,
            max_messages: durable.max_messages,
            max_bytes: durable.max_bytes,
            wait: Duration::from_millis(200),
        };
        batch_seq += 1;
        let batch_id = batch_seq;
        events.diag(DiagnosticEvent::FetchBatch {
            at_ns: events.now(),
            lane: lane.as_str().into(),
            batch: batch_id,
            phase: Phase::Begin,
            requested_max: durable.max_messages as u32,
            received: None,
        });
        let fetched = tokio::select! {
            _ = stop.changed() => {
                events.diag(DiagnosticEvent::FetchBatch {
                    at_ns: events.now(),
                    lane: lane.as_str().into(),
                    batch: batch_id,
                    phase: Phase::End,
                    requested_max: durable.max_messages as u32,
                    received: None,
                });
                break;
            }
            result = async {
                match lane {
                    Lane::Q1 => client.fetch_q1_group(&topic, options).await.map_err(|e| format!("{e:?}")),
                    Lane::Q2 => client.fetch_q2_group(&topic, options).await.map_err(|e| format!("{e:?}")),
                    Lane::Q0 => Err("Q0 has no durable consumer".into()),
                }
            } => result,
        };
        let batch = match fetched {
            Ok(batch) => {
                events.diag(DiagnosticEvent::FetchBatch {
                    at_ns: events.now(),
                    lane: lane.as_str().into(),
                    batch: batch_id,
                    phase: Phase::End,
                    requested_max: durable.max_messages as u32,
                    received: Some(batch.messages.len() as u32),
                });
                batch
            }
            Err(error)
                if error.contains("ReplayNotAvailable")
                    || error.contains("OutcomeUnknown")
                    || error.contains("Closed")
                    || error.contains("Incomplete") =>
            {
                events.diag(DiagnosticEvent::FetchBatch {
                    at_ns: events.now(),
                    lane: lane.as_str().into(),
                    batch: batch_id,
                    phase: Phase::End,
                    requested_max: durable.max_messages as u32,
                    received: None,
                });
                // A fresh Q2 group has no applied partition until the first commit, and
                // the group may briefly have no elected leader. The SDK closes a stream
                // after a framing-uncertain failure, so reconnect rather than reusing it.
                match connect(endpoint).await {
                    Ok(reconnected) => client = reconnected,
                    Err(connect_error) => {
                        events.error(Some(lane), format!("consumer reconnect: {connect_error}"));
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
            Err(error) => {
                events.diag(DiagnosticEvent::FetchBatch {
                    at_ns: events.now(),
                    lane: lane.as_str().into(),
                    batch: batch_id,
                    phase: Phase::End,
                    requested_max: durable.max_messages as u32,
                    received: None,
                });
                events.error(Some(lane), format!("fetch: {error}"));
                break;
            }
        };
        generation = Some(batch.generation);
        if batch.messages.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
            continue;
        }
        for (member_index, message) in batch.messages.into_iter().enumerate() {
            let (id, _) = match payload_identity(&message.payload) {
                Ok(identity) => identity,
                Err(error) => {
                    events.error(Some(lane), format!("invalid delivered payload: {error}"));
                    return;
                }
            };
            events.diag(DiagnosticEvent::BatchMember {
                at_ns: events.now(),
                lane: lane.as_str().into(),
                batch: batch_id,
                index: member_index as u32,
                id,
            });
            let received_digest = digest(&message.payload);
            let token: DeliveryToken = message.token.clone();
            events.emit(D01Event::Delivery {
                lane,
                id,
                subscriber: 0,
                measured: id >= lane_warmup_boundary(&events, lane),
                at_ns: events.now(),
                digest: received_digest,
                offset: Some(token.offset.sequence),
                incarnation: Some(token.offset.log_incarnation as u64),
            });
            events.diag(DiagnosticEvent::ConsumerAckAttempt {
                at_ns: events.now(),
                lane: lane.as_str().into(),
                id,
                subscriber: 0,
                attempt: 1,
                phase: Phase::Begin,
                confirmed: None,
            });
            let ack = match lane {
                Lane::Q1 => client.ack_q1_group(&topic, &token).await,
                Lane::Q2 => client.ack_q2_group(&topic, &message).await,
                Lane::Q0 => unreachable!(),
            };
            events.diag(DiagnosticEvent::ConsumerAckAttempt {
                at_ns: events.now(),
                lane: lane.as_str().into(),
                id,
                subscriber: 0,
                attempt: 1,
                phase: Phase::End,
                confirmed: Some(matches!(&ack, Ok(AckOutcome::Committed { .. }))),
            });
            match ack {
                Ok(AckOutcome::Committed { offset, generation }) => {
                    events.emit(D01Event::ConsumerAck {
                        lane,
                        id,
                        subscriber: 0,
                        at_ns: events.now(),
                        offset: offset.sequence,
                        incarnation: offset.log_incarnation as u64,
                        generation,
                    });
                    acked += 1;
                }
                Err(error) => {
                    events.error(Some(lane), format!("ack: {error:?}"));
                    return;
                }
            }
        }
    }
    if finished || acked >= total {
        let options = GroupOptions {
            partition,
            incarnation: durable.incarnation as u128,
            group_id: durable.group_id,
            generation,
            max_messages: 1,
            max_bytes: 128,
            wait: Duration::ZERO,
        };
        let observed = match lane {
            Lane::Q1 => client.fetch_q1_group(&topic, options).await,
            Lane::Q2 => client.fetch_q2_group(&topic, options).await,
            Lane::Q0 => unreachable!(),
        };
        match observed {
            Ok(batch) => events.emit(D01Event::CursorObserved {
                lane,
                group_id: durable.group_id,
                generation: batch.generation,
                next: batch.next.sequence,
                at_ns: events.now(),
            }),
            Err(error) => events.error(Some(lane), format!("cursor observation: {error:?}")),
        }
    }
    let _ = client.close().await;
}

// The warm-up boundary is process-global per lane and set before consumers start.
// Keeping it in a small lock-free slot avoids threading a second scheduler handle
// through every consumer call.
fn warmup_slot(lane: Lane) -> &'static std::sync::atomic::AtomicU64 {
    static SLOTS: [std::sync::atomic::AtomicU64; 3] = [
        std::sync::atomic::AtomicU64::new(0),
        std::sync::atomic::AtomicU64::new(0),
        std::sync::atomic::AtomicU64::new(0),
    ];
    &SLOTS[lane as usize]
}

fn lane_warmup_boundary(_events: &Events, lane: Lane) -> u64 {
    warmup_slot(lane).load(Ordering::Relaxed)
}

fn set_warmup_boundary(lane: Lane, value: u64) {
    warmup_slot(lane).store(value, Ordering::Relaxed);
}

async fn run_q0_subscriber(
    topic: String,
    endpoint: SocketAddr,
    events: Events,
    mut stop: watch::Receiver<bool>,
    lane: Lane,
    subscriber: usize,
) {
    let mut client = match connect(endpoint).await {
        Ok(client) => client,
        Err(error) => {
            events.error(Some(lane), format!("subscriber connect: {error}"));
            return;
        }
    };
    if let Err(error) = client.subscribe(&topic).await {
        events.error(Some(lane), format!("subscribe: {error:?}"));
        let _ = client.close().await;
        return;
    }
    loop {
        let delivery = tokio::select! {
            _ = stop.changed() => break,
            result = client.receive() => result,
        };
        match delivery {
            Ok(delivery) => {
                let (id, _) = match payload_identity(&delivery.payload) {
                    Ok(identity) => identity,
                    Err(error) => {
                        events.error(Some(lane), format!("invalid delivered payload: {error}"));
                        break;
                    }
                };
                events.emit(D01Event::Delivery {
                    lane,
                    id,
                    subscriber,
                    measured: id >= lane_warmup_boundary(&events, lane),
                    at_ns: events.now(),
                    digest: digest(&delivery.payload),
                    offset: None,
                    incarnation: None,
                });
            }
            Err(error) => {
                events.error(Some(lane), format!("receive: {error:?}"));
                break;
            }
        }
    }
    let _ = client.close().await;
}

fn diag_publish(
    events: &Events,
    lane: Lane,
    id: u64,
    publisher: u64,
    attempt: u32,
    phase: Phase,
    outcome: Option<String>,
    detail: Option<String>,
) {
    events.diag(DiagnosticEvent::PublishAttempt {
        at_ns: events.now(),
        lane: lane.as_str().into(),
        id,
        publisher,
        attempt,
        phase,
        outcome,
        detail,
    });
}

async fn publish_worker(
    lane: Lane,
    topic: String,
    durable: Option<DurableLaneConfig>,
    endpoint: SocketAddr,
    events: Events,
    mut jobs: mpsc::Receiver<Job>,
) {
    let mut client = match connect(endpoint).await {
        Ok(client) => client,
        Err(error) => {
            events.error(Some(lane), format!("publisher connect: {error}"));
            return;
        }
    };
    while let Some(job) = jobs.recv().await {
        events.emit(D01Event::Sent {
            lane,
            id: job.id,
            at_ns: events.now(),
        });
        let (outcome, offset, incarnation, detail) = match lane {
            Lane::Q0 => {
                diag_publish(
                    &events,
                    lane,
                    job.id,
                    job.publisher as u64,
                    1,
                    Phase::Begin,
                    None,
                    None,
                );
                match client
                    .publish(
                        &topic,
                        &job.payload,
                        PublishOptions {
                            qos: QoS::Q0,
                            priority: Priority::Telemetry,
                            ttl: Duration::from_secs(2),
                            key: job.id.to_be_bytes().to_vec(),
                        },
                    )
                    .await
                {
                    Ok(PublishOutcome::Admitted) => (AckKind::Admitted, None, None, None),
                    Ok(_) => (
                        AckKind::Unknown,
                        None,
                        None,
                        Some("unexpected Q0 outcome".into()),
                    ),
                    Err(error) => classify_error(error),
                }
            }
            Lane::Q1 => {
                let durable = durable.as_ref().expect("Q1 durable config");
                let mut attempts = 0;
                loop {
                    attempts += 1;
                    diag_publish(
                        &events,
                        lane,
                        job.id,
                        job.publisher as u64,
                        attempts,
                        Phase::Begin,
                        None,
                        None,
                    );
                    let result = client
                        .publish_q1(
                            &durable.topic,
                            &job.payload,
                            Q1PublishOptions {
                                producer_id: durable.producer_base as u128 + job.publisher as u128,
                                producer_epoch: durable.producer_epoch,
                                sequence: job.sequence,
                                message_id: (1_000_000 + job.id) as u128,
                                partition_id: durable.partition_id,
                                log_incarnation: durable.incarnation as u128,
                                ownership_epoch: durable.ownership_epoch,
                                ttl: Duration::from_secs(30),
                            },
                        )
                        .await;
                    diag_publish(
                        &events,
                        lane,
                        job.id,
                        job.publisher as u64,
                        attempts,
                        Phase::End,
                        Some(format!("{result:?}")),
                        None,
                    );
                    match result {
                        Ok(PublishOutcome::CommittedLocal(offset)) => {
                            break (
                                AckKind::CommittedLocal,
                                Some(offset.sequence),
                                Some(offset.log_incarnation as u64),
                                None,
                            );
                        }
                        Ok(_) => {
                            break (
                                AckKind::Unknown,
                                None,
                                None,
                                Some("unexpected Q1 outcome".into()),
                            );
                        }
                        Err(error @ ClientError::Remote { .. }) => break classify_error(error),
                        Err(error) if attempts < 4 => {
                            match connect(endpoint).await {
                                Ok(reconnected) => client = reconnected,
                                Err(connect_error) => {
                                    break (
                                        AckKind::Unknown,
                                        None,
                                        None,
                                        Some(format!("reconnect after {error:?}: {connect_error}")),
                                    );
                                }
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        Err(error) => break classify_error(error),
                    }
                }
            }
            Lane::Q2 => {
                let durable = durable.as_ref().expect("Q2 durable config");
                let mut attempts = 0;
                loop {
                    attempts += 1;
                    diag_publish(
                        &events,
                        lane,
                        job.id,
                        job.publisher as u64,
                        attempts,
                        Phase::Begin,
                        None,
                        None,
                    );
                    let options = Q2PublishOptions {
                        partition: lane_partition(durable),
                        incarnation: durable.incarnation as u128,
                        ownership_epoch: durable.ownership_epoch,
                        producer_id: durable.producer_base as u128 + job.publisher as u128,
                        producer_epoch: durable.producer_epoch,
                        sequence: job.sequence,
                        message_id: (2_000_000 + job.id) as u128,
                        payload: job.payload.clone(),
                        ttl_ms: 30_000,
                    };
                    let result = client.publish_q2(&durable.topic, options).await;
                    diag_publish(
                        &events,
                        lane,
                        job.id,
                        job.publisher as u64,
                        attempts,
                        Phase::End,
                        Some(format!("{result:?}")),
                        None,
                    );
                    match result {
                        Ok(PublishOutcome::CommittedQuorum(offset)) => {
                            break (
                                AckKind::CommittedQuorum,
                                Some(offset.sequence),
                                Some(offset.log_incarnation as u64),
                                None,
                            );
                        }
                        Ok(_) => {
                            break (
                                AckKind::Unknown,
                                None,
                                None,
                                Some("unexpected Q2 outcome".into()),
                            );
                        }
                        Err(error @ ClientError::Remote { .. }) => break classify_error(error),
                        Err(error) if attempts < 4 => {
                            match connect(endpoint).await {
                                Ok(reconnected) => client = reconnected,
                                Err(connect_error) => {
                                    break (
                                        AckKind::Unknown,
                                        None,
                                        None,
                                        Some(format!("reconnect after {error:?}: {connect_error}")),
                                    );
                                }
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        Err(error) => break classify_error(error),
                    }
                }
            }
        };
        if lane == Lane::Q0 {
            diag_publish(
                &events,
                lane,
                job.id,
                job.publisher as u64,
                1,
                Phase::End,
                Some(format!("{outcome:?}")),
                detail.clone(),
            );
        }
        events.emit(D01Event::Ack {
            lane,
            id: job.id,
            at_ns: events.now(),
            outcome,
            offset,
            incarnation,
            detail,
        });
    }
    let _ = client.close().await;
}

fn classify_error(error: ClientError) -> (AckKind, Option<u64>, Option<u64>, Option<String>) {
    match error {
        ClientError::Remote {
            code: Some(code), ..
        } => (AckKind::Rejected, None, None, Some(format!("{code:?}"))),
        ClientError::Remote { .. } => (AckKind::Rejected, None, None, Some("remote error".into())),
        other => (AckKind::Unknown, None, None, Some(format!("{other:?}"))),
    }
}

async fn schedule_lane(
    config: RunConfig,
    lane: Lane,
    events: Events,
    queues: Vec<mpsc::Sender<Job>>,
) -> Result<(), String> {
    let rate = lane_rate(&config, lane);
    let publishers = lane_publishers(&config, lane);
    let payload_bytes = lane_payload_bytes(&config, lane);
    let warmup = config.warmup_messages(rate);
    let total = config.total_messages(rate);
    let start = events.origin;
    for index in 0..total {
        let scheduled_ns = ((index as u128 * 1_000_000_000) / rate.max(1) as u128) as u64;
        let scheduled = start + Duration::from_nanos(scheduled_ns);
        tokio::time::sleep_until(scheduled.into()).await;
        let publisher = index as usize % publishers;
        let sequence = index / publishers as u64;
        let measured = index >= warmup;
        let body = payload(config.seed, index, publisher, payload_bytes);
        let body_digest = digest(&body);
        let message_id = (lane != Lane::Q0).then_some(
            (if lane == Lane::Q1 {
                1_000_000
            } else {
                2_000_000
            }) + index,
        );
        events.emit(D01Event::Offer {
            lane,
            id: index,
            publisher,
            sequence,
            measured,
            scheduled_ns,
            at_ns: events.now(),
            digest: body_digest,
            message_id,
        });
        let job = Job {
            id: index,
            publisher,
            sequence,
            payload: body,
        };
        if queues[publisher].try_send(job).is_err() {
            events.emit(D01Event::Shed {
                lane,
                id: index,
                at_ns: events.now(),
                reason: "bounded generator publisher queue is full".into(),
            });
        }
        if index % 64 == 0 {
            tokio::task::yield_now().await;
        }
    }
    Ok(())
}

async fn run_load(load: LoadConfig) -> Result<LoadOutcome, String> {
    std::fs::create_dir_all(&load.output).map_err(|e| e.to_string())?;
    let log = D01Log::create(load.output.join("events.jsonl"), 65_536)?;
    let origin = Instant::now();
    let (diag_log, diag_writer) = match &load.diag_journal {
        Some(path) => {
            let (log, writer) = DiagnosticLog::create(
                path,
                65_536,
                origin,
                load.diag_max_records,
                std::process::id(),
            )?;
            writer.start();
            (Some(log), Some(writer))
        }
        None => (None, None),
    };
    let events = Events {
        writer: log.writer(),
        failed: Arc::new(AtomicBool::new(false)),
        origin,
        diag: diag_writer,
    };
    events.emit(D01Event::RunStart {
        at_ns: events.now(),
        config: load.run.clone(),
    });

    let (stop_tx, stop_rx) = watch::channel(false);
    let mut schedulers = JoinSet::new();
    let mut publishers_set = JoinSet::new();
    let mut consumers_set = JoinSet::new();
    let mut setup_error = None;

    for lane in [Lane::Q0, Lane::Q1, Lane::Q2] {
        let rate = lane_rate(&load.run, lane);
        if rate == 0 {
            continue;
        }
        set_warmup_boundary(lane, load.run.warmup_messages(rate));
        let publishers = lane_publishers(&load.run, lane);
        let queue_capacity = (load.run.max_inflight / publishers).max(1);
        let mut queues = Vec::with_capacity(publishers);
        match lane {
            Lane::Q0 => {
                for subscriber in 0..load.run.q0.subscribers {
                    let events = events.clone();
                    let endpoint = load.endpoint;
                    let topic = load.run.q0_topic.clone();
                    let stop = stop_rx.clone();
                    consumers_set.spawn(async move {
                        run_q0_subscriber(topic, endpoint, events, stop, Lane::Q0, subscriber)
                            .await;
                    });
                }
                for _ in 0..publishers {
                    let (tx, rx) = mpsc::channel(queue_capacity);
                    queues.push(tx);
                    let events = events.clone();
                    let endpoint = load.endpoint;
                    let topic = load.run.q0_topic.clone();
                    publishers_set.spawn(async move {
                        publish_worker(Lane::Q0, topic, None, endpoint, events, rx).await;
                    });
                }
            }
            Lane::Q1 | Lane::Q2 => {
                let durable = lane_durable(&load.run, lane)
                    .cloned()
                    .expect("durable lane config");
                let total = load.run.total_messages(rate);
                let events_consumer = events.clone();
                let endpoint = load.endpoint;
                let stop = stop_rx.clone();
                consumers_set.spawn(async move {
                    run_condurable_consumer(lane, durable, endpoint, events_consumer, stop, total)
                        .await;
                });
                for _ in 0..publishers {
                    let (tx, rx) = mpsc::channel(queue_capacity);
                    queues.push(tx);
                    let events = events.clone();
                    let endpoint = load.endpoint;
                    let durable = lane_durable(&load.run, lane).cloned();
                    let topic = lane_topic(&load.run, lane).to_string();
                    publishers_set.spawn(async move {
                        publish_worker(lane, topic, durable, endpoint, events, rx).await;
                    });
                }
            }
        }
        let config = load.run.clone();
        let events = events.clone();
        schedulers.spawn(async move { schedule_lane(config, lane, events, queues).await });
    }

    if load.run.q0.rate > 0 || load.run.q1.rate > 0 || load.run.q2.rate > 0 {
        while let Some(result) = schedulers.join_next().await {
            if let Err(error) = result {
                events.error(None, format!("scheduler task: {error}"));
                setup_error = Some("scheduler task failed".to_string());
            }
        }
        while let Some(result) = publishers_set.join_next().await {
            if let Err(error) = result {
                events.error(None, format!("publisher task: {error}"));
                setup_error = Some("publisher task failed".to_string());
            }
        }
        tokio::time::sleep(Duration::from_millis(load.run.drain_ms)).await;
        let _ = stop_tx.send(true);
        let consumers =
            tokio::time::timeout(Duration::from_millis(load.run.drain_ms + 10_000), async {
                while let Some(result) = consumers_set.join_next().await {
                    if let Err(error) = result {
                        events.error(None, format!("consumer task: {error}"));
                    }
                }
            })
            .await;
        if consumers.is_err() {
            events.error(None, "consumer settlement deadline exceeded");
            setup_error = Some("consumer settlement deadline".into());
            consumers_set.abort_all();
            while consumers_set.join_next().await.is_some() {}
        }
    }

    let diagnostic_failed = events.diag_failed();
    let diagnostic_truncated = events.diag.as_ref().is_some_and(DiagWriter::truncated);
    let failed =
        events.failed.load(Ordering::Relaxed) || setup_error.is_some() || diagnostic_failed;
    let outcome = if failed { "invalid" } else { "complete" };
    events.emit(D01Event::RunEnd {
        at_ns: events.now(),
        outcome: outcome.into(),
        detail: setup_error,
    });
    if let Some(diag) = &events.diag {
        diag.finish();
    }
    log.finish()?;
    if let Some(diag) = diag_log {
        diag.finish()?;
    }
    let state = json!({
        "schema": "rovqet-d01-run-v1",
        "endpoint": load.endpoint.to_string(),
        "config": load.run,
        "status": if failed { "INVALID" } else { "COMPLETE" },
        "event_queue_overflow_or_writer_error": failed,
        "diagnostic_journal": load.diag_journal,
        "diagnostic_failed": diagnostic_failed,
        "diagnostic_truncated": diagnostic_truncated,
    });
    std::fs::write(
        load.output.join("run.json"),
        serde_json::to_vec_pretty(&state).map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    Ok(LoadOutcome { failed })
}

fn replay_run(args: &[String]) -> Result<(), String> {
    let mut values = parse_values(args)?;
    let run = take_path(&mut values, "--run").ok_or("missing --run")?;
    if !values.is_empty() {
        return Err(format!(
            "unknown flags: {:?}",
            values.keys().collect::<Vec<_>>()
        ));
    }
    let events = load_events(run.join("generator/events.jsonl"))?;
    let persisted_path = run.join("persisted.json");
    let persisted = if persisted_path.exists() {
        load_persisted(&persisted_path)?
    } else {
        Persisted::default()
    };
    match reconcile(&events, &persisted) {
        Ok(report) => {
            std::fs::write(
                run.join("summary.json"),
                serde_json::to_vec_pretty(&report).map_err(|e| e.to_string())?,
            )
            .map_err(|e| e.to_string())?;
            println!(
                "{}",
                serde_json::to_string(&report).map_err(|e| e.to_string())?
            );
            Ok(())
        }
        Err(error) => {
            let failure = json!({"schema": "rovqet-d01-oracle-v1", "valid": false, "error": error});
            let _ = std::fs::write(
                run.join("summary.json"),
                serde_json::to_vec_pretty(&failure).unwrap_or_default(),
            );
            Err(error)
        }
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(command) = args.first().map(String::as_str) else {
        eprintln!("{}", usage());
        std::process::exit(2);
    };
    let rest = &args[1..];
    let result = match command {
        "d01-load" => match parse_load(rest) {
            Ok(load) => match run_load(load).await {
                Ok(outcome) => {
                    if outcome.failed {
                        std::process::exit(1);
                    }
                    Ok(())
                }
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        },
        "d01-replay" => replay_run(rest),
        "--help" | "-h" => {
            println!("{}", usage());
            return;
        }
        other => Err(format!("unknown command {other}; see --help")),
    };
    if let Err(error) = result {
        eprintln!("d01: {error}");
        std::process::exit(2);
    }
}
