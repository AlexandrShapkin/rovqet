//! D-02 minimal NATS Core + JetStream adapter.
//!
//! The generator uses the same bounded open-loop scheduler and bounded persistent JSONL
//! journal as D-01, but records NATS-specific outcomes explicitly:
//! `published_unconfirmed` for Core local enqueue and `stored` for a JetStream PubAck.
//! It never labels either outcome as a Rovqet admission or durable commit.
#![forbid(unsafe_code)]

use futures_util::StreamExt;
use rovqet_testkit::d01::{DurableLaneConfig, Lane, LaneConfig};
use rovqet_testkit::d02::{
    D02AckKind, D02Check, D02ClusterCheck, D02ConsumerCheck, D02DurableLane, D02Event, D02Peer,
    D02RunConfig, D02StoredMessage, D02StreamCheck, load_events,
};
use rovqet_testkit::diag::{
    DEFAULT_MAX_RECORDS, DiagWriter, DiagnosticEvent, DiagnosticLog, Phase,
};
use rovqet_testkit::journal::JsonlLog;
use rovqet_testkit::{digest, payload, payload_identity};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;

const USER: &str = "rovqet";
const PASSWORD: &str = "development";

#[derive(Clone)]
struct Events {
    writer: rovqet_testkit::journal::JsonlWriter<D02Event>,
    failed: Arc<AtomicBool>,
    origin: Instant,
    diag: Option<DiagWriter>,
}

impl Events {
    fn now(&self) -> u64 {
        self.origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }

    fn emit(&self, event: D02Event) {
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
        eprintln!("d02 error: {message}");
        self.failed.store(true, Ordering::Relaxed);
        self.emit(D02Event::Error {
            lane,
            at_ns: self.now(),
            message,
        });
    }
}

struct LoadConfig {
    endpoint: SocketAddr,
    output: PathBuf,
    run: D02RunConfig,
    diag_journal: Option<PathBuf>,
    diag_max_records: u64,
}

#[derive(Clone)]
struct Job {
    id: u64,
    publisher: usize,
    payload: Vec<u8>,
}

fn usage() -> &'static str {
    "usage:\n  d02-load --endpoint 127.0.0.1:PORT --output DIR [options]\n  \
     d02-check --endpoint 127.0.0.1:PORT --output FILE --lane q1|q2 --stream NAME --consumer NAME\n  \
     d02-replay --run DIR\n\n\
     load options:\n  --seed N --warmup-secs F --steady-secs F --drain-ms N --max-inflight N\n  \
     --backend NAME --lane q1|q2 --replicas 1|3 --evidence-class NAME\n  \
     --q0-topic NAME --q0-publishers N --q0-subscribers N --q0-rate N --q0-payload-bytes N\n  \
     --durable-topic NAME --durable-publishers N --durable-rate N --durable-payload-bytes N\n  \
     --durable-group-id N --subject-base NAME --stream-base NAME --consumer-base NAME
       optional second stream: --second-lane q1|q2 --second-replicas N
       --second-subject-base NAME --second-stream-base NAME --second-consumer-base NAME
       --second-durable-topic NAME --second-durable-publishers N --second-durable-rate N
       --second-durable-payload-bytes N --second-durable-group-id N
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

fn parse_lane(value: &str) -> Result<Lane, String> {
    match value {
        "q1" => Ok(Lane::Q1),
        "q2" => Ok(Lane::Q2),
        other => Err(format!("invalid lane {other}; expected q1 or q2")),
    }
}

fn parse_load(args: &[String]) -> Result<LoadConfig, String> {
    let mut values = parse_values(args)?;
    let endpoint: SocketAddr = values
        .remove("--endpoint")
        .ok_or("missing --endpoint")?
        .parse()
        .map_err(|_| "invalid --endpoint".to_string())?;
    if !endpoint.ip().is_loopback() {
        return Err("D-02 endpoint must be loopback".into());
    }
    let output = values
        .remove("--output")
        .map(PathBuf::from)
        .ok_or("missing --output")?;
    let lane = parse_lane(values.remove("--lane").as_deref().ok_or("missing --lane")?)?;
    let diag_journal = values.remove("--diag-journal").map(PathBuf::from);
    let diag_max_records =
        take::<u64>(&mut values, "--diag-max-records")?.unwrap_or(DEFAULT_MAX_RECORDS);
    if diag_max_records == 0 {
        return Err("--diag-max-records must be nonzero".into());
    }
    let mut run = D02RunConfig {
        seed: 42,
        warmup_secs: 1.0,
        steady_secs: 3.0,
        drain_ms: 3000,
        max_inflight: 128,
        backend: "nats-jetstream".into(),
        lane,
        q0_topic: "demo".into(),
        q0: LaneConfig {
            publishers: 1,
            subscribers: 1,
            rate: 0,
            payload_bytes: 256,
        },
        durable: DurableLaneConfig {
            publishers: 1,
            rate: 0,
            payload_bytes: 256,
            topic: "durable".into(),
            ..DurableLaneConfig::default()
        },
        subject_base: "d02".into(),
        stream_base: "d02".into(),
        consumer_base: "d02".into(),
        replicas: 1,
        evidence_class: "exploratory".into(),
        second: None,
    };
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
    field!("--backend", run.backend);
    field!("--replicas", run.replicas);
    field!("--evidence-class", run.evidence_class);
    field!("--q0-topic", run.q0_topic);
    field!("--q0-publishers", run.q0.publishers);
    field!("--q0-subscribers", run.q0.subscribers);
    field!("--q0-rate", run.q0.rate);
    field!("--q0-payload-bytes", run.q0.payload_bytes);
    field!("--durable-topic", run.durable.topic);
    field!("--durable-publishers", run.durable.publishers);
    field!("--durable-rate", run.durable.rate);
    field!("--durable-payload-bytes", run.durable.payload_bytes);
    field!("--durable-group-id", run.durable.group_id);
    field!("--subject-base", run.subject_base);
    field!("--stream-base", run.stream_base);
    field!("--consumer-base", run.consumer_base);
    if let Some(second_lane) = values.remove("--second-lane") {
        let lane = parse_lane(&second_lane)?;
        let mut second = D02DurableLane {
            lane,
            config: DurableLaneConfig {
                publishers: 1,
                rate: 0,
                payload_bytes: 256,
                topic: "durable".into(),
                ..DurableLaneConfig::default()
            },
            replicas: 1,
            subject_base: format!("{}.second", run.subject_base),
            stream_base: format!("{}-second", run.stream_base),
            consumer_base: format!("{}-second", run.consumer_base),
        };
        macro_rules! second_field {
            ($flag:literal, $target:expr) => {
                if let Some(value) = take(&mut values, $flag)? {
                    $target = value;
                }
            };
        }
        second_field!("--second-replicas", second.replicas);
        second_field!("--second-subject-base", second.subject_base);
        second_field!("--second-stream-base", second.stream_base);
        second_field!("--second-consumer-base", second.consumer_base);
        second_field!("--second-durable-topic", second.config.topic);
        second_field!("--second-durable-publishers", second.config.publishers);
        second_field!("--second-durable-rate", second.config.rate);
        second_field!(
            "--second-durable-payload-bytes",
            second.config.payload_bytes
        );
        second_field!("--second-durable-group-id", second.config.group_id);
        run.second = Some(second);
    }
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

fn parse_check(args: &[String]) -> Result<(SocketAddr, PathBuf, Lane, String, String), String> {
    let mut values = parse_values(args)?;
    let endpoint: SocketAddr = values
        .remove("--endpoint")
        .ok_or("missing --endpoint")?
        .parse()
        .map_err(|_| "invalid --endpoint".to_string())?;
    if !endpoint.ip().is_loopback() {
        return Err("D-02 endpoint must be loopback".into());
    }
    let output = values
        .remove("--output")
        .map(PathBuf::from)
        .ok_or("missing --output")?;
    let lane = match values.remove("--lane").as_deref() {
        Some("q1") => Lane::Q1,
        Some("q2") => Lane::Q2,
        Some(other) => return Err(format!("invalid --lane {other}")),
        None => return Err("missing --lane".into()),
    };
    let stream = values.remove("--stream").ok_or("missing --stream")?;
    let consumer = values.remove("--consumer").ok_or("missing --consumer")?;
    if !values.is_empty() {
        return Err(format!(
            "unknown flags: {:?}",
            values.keys().collect::<Vec<_>>()
        ));
    }
    Ok((endpoint, output, lane, stream, consumer))
}

async fn connect(endpoint: SocketAddr) -> Result<async_nats::Client, String> {
    async_nats::ConnectOptions::new()
        .user_and_password(USER.into(), PASSWORD.into())
        .connect(endpoint.to_string())
        .await
        .map_err(|error| format!("connect: {error}"))
}

async fn create_stream_and_consumer(
    client: &async_nats::Client,
    run: &D02RunConfig,
    lane: &D02DurableLane,
) -> Result<async_nats::jetstream::Context, String> {
    let js = async_nats::jetstream::new(client.clone());
    let stream_name = lane.stream_name();
    let consumer_name = lane.consumer_name();
    let subject = lane.subject();
    let total = run.total_messages(lane.config.rate).max(1);
    let max_messages = (total + 1024).min(i64::MAX as u64) as i64;
    let max_bytes =
        ((total + 1024) * (lane.config.payload_bytes as u64 + 256)).min(i64::MAX as u64) as i64;
    let stream_config = async_nats::jetstream::stream::Config {
        name: stream_name.clone(),
        subjects: vec![subject.clone()],
        retention: async_nats::jetstream::stream::RetentionPolicy::Limits,
        max_messages,
        max_bytes,
        storage: async_nats::jetstream::stream::StorageType::File,
        num_replicas: lane.replicas,
        discard: async_nats::jetstream::stream::DiscardPolicy::New,
        duplicate_window: Duration::from_secs(120),
        max_age: Duration::from_secs(3600),
        ..Default::default()
    };
    let mut stream = None;
    for attempt in 0..120 {
        match js.create_stream(stream_config.clone()).await {
            Ok(created) => {
                stream = Some(created);
                break;
            }
            Err(error) => {
                let text = error.to_string();
                if attempt < 119
                    && (text.contains("no suitable peers")
                        || text.contains("peer offline")
                        || text.contains("timeout"))
                {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    continue;
                }
                return Err(format!("create stream {stream_name}: {error}"));
            }
        }
    }
    let stream = stream.expect("stream create loop");
    let consumer_config = async_nats::jetstream::consumer::pull::Config {
        durable_name: Some(consumer_name.clone()),
        name: Some(consumer_name.clone()),
        ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
        ack_wait: Duration::from_secs(30),
        max_deliver: -1,
        max_ack_pending: 64,
        filter_subject: subject.clone(),
        deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
        replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
        ..Default::default()
    };
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(consumer_config)
        .await
        .map_err(|error| format!("create consumer {consumer_name}: {error}"))?;
    for attempt in 0..120 {
        match stream.consumer_info(&consumer_name).await {
            Ok(_) => break,
            Err(error) if attempt < 119 => {
                let text = error.to_string();
                if text.contains("503")
                    || text.contains("no responders")
                    || text.contains("timeout")
                {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    continue;
                }
                return Err(format!("consumer {consumer_name} readiness: {error}"));
            }
            Err(error) => {
                return Err(format!("consumer {consumer_name} readiness: {error}"));
            }
        }
    }
    let _ = consumer;
    Ok(js)
}

async fn run_q0_subscriber(
    client: async_nats::Client,
    topic: String,
    events: Events,
    mut stop: watch::Receiver<bool>,
    subscriber: usize,
    warmup: u64,
) {
    let mut subscription = match client.subscribe(topic).await {
        Ok(subscription) => subscription,
        Err(error) => {
            events.error(Some(Lane::Q0), format!("subscribe: {error}"));
            return;
        }
    };
    loop {
        let message = tokio::select! {
            _ = stop.changed() => break,
            message = subscription.next() => message,
        };
        let Some(message) = message else {
            break;
        };
        let (id, _) = match payload_identity(&message.payload) {
            Ok(identity) => identity,
            Err(error) => {
                events.error(
                    Some(Lane::Q0),
                    format!("invalid delivered payload: {error}"),
                );
                break;
            }
        };
        events.emit(D02Event::Delivery {
            lane: Lane::Q0,
            id,
            subscriber,
            measured: id >= warmup,
            at_ns: events.now(),
            digest: digest(&message.payload),
            stream_sequence: None,
        });
    }
}

async fn run_durable_consumer(
    client: async_nats::Client,
    lane: D02DurableLane,
    events: Events,
    mut stop: watch::Receiver<bool>,
    total: u64,
    warmup: u64,
    progress: Arc<AtomicBool>,
) {
    let js = async_nats::jetstream::new(client);
    let stream = match js.get_stream(lane.stream_name()).await {
        Ok(stream) => stream,
        Err(error) => {
            events.error(Some(lane.lane), format!("get stream: {error}"));
            return;
        }
    };
    let consumer: async_nats::jetstream::consumer::PullConsumer =
        match stream.get_consumer(&lane.consumer_name()).await {
            Ok(consumer) => consumer,
            Err(error) => {
                events.error(Some(lane.lane), format!("get consumer: {error}"));
                return;
            }
        };
    let mut acked = 0u64;
    let mut batch_seq = 0u64;
    loop {
        if acked >= total {
            progress.store(true, Ordering::Relaxed);
            break;
        }
        if *stop.borrow() {
            break;
        }
        batch_seq += 1;
        let batch_id = batch_seq;
        events.diag(DiagnosticEvent::FetchBatch {
            at_ns: events.now(),
            lane: lane.lane.as_str().into(),
            batch: batch_id,
            phase: Phase::Begin,
            requested_max: 32,
            received: None,
        });
        let batch = tokio::select! {
            _ = stop.changed() => {
                events.diag(DiagnosticEvent::FetchBatch {
                    at_ns: events.now(),
                    lane: lane.lane.as_str().into(),
                    batch: batch_id,
                    phase: Phase::End,
                    requested_max: 32,
                    received: None,
                });
                break;
            }
            batch = consumer.fetch().max_messages(32).expires(Duration::from_millis(500)).messages() => batch,
        };
        let mut batch = match batch {
            Ok(batch) => batch,
            Err(error) => {
                events.diag(DiagnosticEvent::FetchBatch {
                    at_ns: events.now(),
                    lane: lane.lane.as_str().into(),
                    batch: batch_id,
                    phase: Phase::End,
                    requested_max: 32,
                    received: None,
                });
                let text = error.to_string();
                if text.contains("503")
                    || text.contains("no responders")
                    || text.contains("timeout")
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                events.error(Some(lane.lane), format!("fetch: {error}"));
                break;
            }
        };
        let mut member_index = 0u32;
        while let Some(message) = batch.next().await {
            let message = match message {
                Ok(message) => message,
                Err(error) => {
                    let text = error.to_string();
                    if text.contains("503")
                        || text.contains("no responders")
                        || text.contains("timeout")
                    {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                    events.error(Some(lane.lane), format!("message: {error}"));
                    return;
                }
            };
            let info = match message.info() {
                Ok(info) => info,
                Err(error) => {
                    events.error(Some(lane.lane), format!("message info: {error}"));
                    return;
                }
            };
            let stream_sequence = info.stream_sequence;
            let (id, _) = match payload_identity(&message.payload) {
                Ok(identity) => identity,
                Err(error) => {
                    events.error(
                        Some(lane.lane),
                        format!("invalid delivered payload: {error}"),
                    );
                    return;
                }
            };
            events.diag(DiagnosticEvent::BatchMember {
                at_ns: events.now(),
                lane: lane.lane.as_str().into(),
                batch: batch_id,
                index: member_index,
                id,
            });
            member_index += 1;
            events.emit(D02Event::Delivery {
                lane: lane.lane,
                id,
                subscriber: 0,
                measured: id >= warmup,
                at_ns: events.now(),
                digest: digest(&message.payload),
                stream_sequence: Some(stream_sequence),
            });
            events.diag(DiagnosticEvent::ConsumerAckAttempt {
                at_ns: events.now(),
                lane: lane.lane.as_str().into(),
                id,
                subscriber: 0,
                attempt: 1,
                phase: Phase::Begin,
                confirmed: None,
            });
            let double_ack = message.double_ack().await;
            events.diag(DiagnosticEvent::ConsumerAckAttempt {
                at_ns: events.now(),
                lane: lane.lane.as_str().into(),
                id,
                subscriber: 0,
                attempt: 1,
                phase: Phase::End,
                confirmed: Some(double_ack.is_ok()),
            });
            match double_ack {
                Ok(()) => {
                    events.emit(D02Event::ConsumerAck {
                        lane: lane.lane,
                        id,
                        subscriber: 0,
                        at_ns: events.now(),
                        stream_sequence,
                        confirmed: true,
                    });
                    acked += 1;
                }
                Err(error) => {
                    events.error(Some(lane.lane), format!("double ack: {error}"));
                    return;
                }
            }
        }
        events.diag(DiagnosticEvent::FetchBatch {
            at_ns: events.now(),
            lane: lane.lane.as_str().into(),
            batch: batch_id,
            phase: Phase::End,
            requested_max: 32,
            received: Some(member_index),
        });
    }
    progress.store(acked >= total, Ordering::Relaxed);
}

async fn publish_worker(
    lane: Lane,
    topic: String,
    js: Option<async_nats::jetstream::Context>,
    subject: String,
    core_client: async_nats::Client,
    events: Events,
    mut jobs: mpsc::Receiver<Job>,
) {
    while let Some(job) = jobs.recv().await {
        events.emit(D02Event::Sent {
            lane,
            id: job.id,
            at_ns: events.now(),
        });
        events.diag(DiagnosticEvent::PublishAttempt {
            at_ns: events.now(),
            lane: lane.as_str().into(),
            id: job.id,
            publisher: job.publisher as u64,
            attempt: 1,
            phase: Phase::Begin,
            outcome: None,
            detail: None,
        });
        macro_rules! diag_end {
            ($outcome:expr) => {
                events.diag(DiagnosticEvent::PublishAttempt {
                    at_ns: events.now(),
                    lane: lane.as_str().into(),
                    id: job.id,
                    publisher: job.publisher as u64,
                    attempt: 1,
                    phase: Phase::End,
                    outcome: Some($outcome.into()),
                    detail: None,
                });
            };
        }
        match lane {
            Lane::Q0 => match core_client.publish(topic.clone(), job.payload.into()).await {
                Ok(()) => {
                    diag_end!("published_unconfirmed");
                    events.emit(D02Event::Ack {
                        lane,
                        id: job.id,
                        at_ns: events.now(),
                        outcome: D02AckKind::PublishedUnconfirmed,
                        stream_sequence: None,
                        duplicate: None,
                        detail: None,
                    })
                }
                Err(error) => {
                    diag_end!("unknown");
                    events.emit(D02Event::Ack {
                        lane,
                        id: job.id,
                        at_ns: events.now(),
                        outcome: D02AckKind::Unknown,
                        stream_sequence: None,
                        duplicate: None,
                        detail: Some(format!("core publish: {error}")),
                    })
                }
            },
            Lane::Q1 | Lane::Q2 => {
                let js = js.as_ref().expect("JetStream context");
                let published = js.publish(subject.clone(), job.payload.into()).await;
                match published {
                    Ok(ack) => match ack.await {
                        Ok(ack) => {
                            diag_end!("stored");
                            events.emit(D02Event::Ack {
                                lane,
                                id: job.id,
                                at_ns: events.now(),
                                outcome: D02AckKind::Stored,
                                stream_sequence: Some(ack.sequence),
                                duplicate: Some(ack.duplicate),
                                detail: None,
                            })
                        }
                        Err(error) => {
                            diag_end!("unknown");
                            events.emit(D02Event::Ack {
                                lane,
                                id: job.id,
                                at_ns: events.now(),
                                outcome: D02AckKind::Unknown,
                                stream_sequence: None,
                                duplicate: None,
                                detail: Some(format!("JetStream ack: {error}")),
                            })
                        }
                    },
                    Err(error) => {
                        diag_end!("unknown");
                        events.emit(D02Event::Ack {
                            lane,
                            id: job.id,
                            at_ns: events.now(),
                            outcome: D02AckKind::Unknown,
                            stream_sequence: None,
                            duplicate: None,
                            detail: Some(format!("JetStream publish: {error}")),
                        })
                    }
                }
            }
        }
    }
}

async fn schedule_lane(
    config: D02RunConfig,
    lane: Lane,
    durable: Option<D02DurableLane>,
    events: Events,
    queues: Vec<mpsc::Sender<Job>>,
) -> Result<(), String> {
    let (rate, publishers, payload_bytes) = match lane {
        Lane::Q0 => (
            config.q0.rate,
            config.q0.publishers,
            config.q0.payload_bytes,
        ),
        Lane::Q1 | Lane::Q2 => {
            let durable = durable.ok_or_else(|| format!("missing {} lane", lane.as_str()))?;
            (
                durable.config.rate,
                durable.config.publishers,
                durable.config.payload_bytes,
            )
        }
    };
    let warmup = config.warmup_messages(rate);
    let total = config.total_messages(rate);
    let base_ns = Instant::now()
        .duration_since(events.origin)
        .as_nanos()
        .min(u64::MAX as u128) as u64;
    for index in 0..total {
        let schedule_offset = ((index as u128 * 1_000_000_000) / rate.max(1) as u128) as u64;
        let scheduled_ns = base_ns.saturating_add(schedule_offset);
        let scheduled = events.origin + Duration::from_nanos(scheduled_ns);
        tokio::time::sleep_until(scheduled.into()).await;
        let publisher = index as usize % publishers;
        let sequence = index / publishers as u64;
        let body = payload(config.seed, index, publisher, payload_bytes);
        events.emit(D02Event::Offer {
            lane,
            id: index,
            publisher,
            sequence,
            measured: index >= warmup,
            scheduled_ns,
            at_ns: events.now(),
            digest: digest(&body),
        });
        let job = Job {
            id: index,
            publisher,
            payload: body,
        };
        if queues[publisher].try_send(job).is_err() {
            events.emit(D02Event::Shed {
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

async fn run_load(load: LoadConfig) -> Result<bool, String> {
    std::fs::create_dir_all(&load.output).map_err(|error| error.to_string())?;
    let log = JsonlLog::create(load.output.join("events.jsonl"), 65_536)?;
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
    events.emit(D02Event::RunStart {
        at_ns: events.now(),
        config: load.run.clone(),
    });

    let client = connect(load.endpoint).await?;
    let durable_lanes = load.run.durable_lanes();
    let mut js = None;
    if !durable_lanes.is_empty() {
        let mut context = None;
        for lane in &durable_lanes {
            let created = create_stream_and_consumer(&client, &load.run, lane).await?;
            if context.is_none() {
                context = Some(created);
            }
        }
        js = context;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    let (stop_tx, stop_rx) = watch::channel(false);
    let mut schedulers = JoinSet::new();
    let mut publishers_set = JoinSet::new();
    let mut consumers_set = JoinSet::new();
    let mut queue_senders: BTreeMap<Lane, Vec<mpsc::Sender<Job>>> = BTreeMap::new();
    let mut setup_error = None;
    let mut durable_progress: BTreeMap<Lane, Arc<AtomicBool>> = BTreeMap::new();

    for lane in [Lane::Q0, Lane::Q1, Lane::Q2] {
        let durable = durable_lanes
            .iter()
            .find(|entry| entry.lane == lane)
            .cloned();
        let (rate, publishers) = match lane {
            Lane::Q0 => (load.run.q0.rate, load.run.q0.publishers),
            Lane::Q1 | Lane::Q2 => durable
                .as_ref()
                .map(|entry| (entry.config.rate, entry.config.publishers))
                .unwrap_or((0, 0)),
        };
        if rate == 0 {
            continue;
        }
        let queue_capacity = (load.run.max_inflight / publishers).max(1);
        let mut queues = Vec::with_capacity(publishers);
        match lane {
            Lane::Q0 => {
                let warmup = load.run.warmup_messages(rate);
                for subscriber in 0..load.run.q0.subscribers {
                    let client = client.clone();
                    let events = events.clone();
                    let stop = stop_rx.clone();
                    let topic = load.run.q0_topic.clone();
                    consumers_set.spawn(async move {
                        run_q0_subscriber(client, topic, events, stop, subscriber, warmup).await;
                    });
                }
                for _ in 0..publishers {
                    let (tx, rx) = mpsc::channel(queue_capacity);
                    queues.push(tx);
                    let events = events.clone();
                    let client = client.clone();
                    let topic = load.run.q0_topic.clone();
                    publishers_set.spawn(async move {
                        publish_worker(Lane::Q0, topic, None, String::new(), client, events, rx)
                            .await;
                    });
                }
            }
            Lane::Q1 | Lane::Q2 => {
                let durable = durable.expect("durable lane selected");
                let total = load.run.total_messages(durable.config.rate);
                let warmup = load.run.warmup_messages(durable.config.rate);
                let js = js.clone().expect("JetStream context");
                let subject = durable.subject();
                let consumer_client = client.clone();
                let consumer_events = events.clone();
                let stop = stop_rx.clone();
                let progress = Arc::new(AtomicBool::new(false));
                durable_progress.insert(lane, progress.clone());
                consumers_set.spawn(async move {
                    run_durable_consumer(
                        consumer_client,
                        durable.clone(),
                        consumer_events,
                        stop,
                        total,
                        warmup,
                        progress,
                    )
                    .await;
                });
                for _ in 0..publishers {
                    let (tx, rx) = mpsc::channel(queue_capacity);
                    queues.push(tx);
                    let events = events.clone();
                    let client = client.clone();
                    let js = js.clone();
                    let subject = subject.clone();
                    publishers_set.spawn(async move {
                        publish_worker(lane, String::new(), Some(js), subject, client, events, rx)
                            .await;
                    });
                }
            }
        }
        queue_senders.insert(lane, queues);
    }

    for lane in [Lane::Q0, Lane::Q1, Lane::Q2] {
        let Some(queues) = queue_senders.remove(&lane) else {
            continue;
        };
        let config = load.run.clone();
        let durable = durable_lanes
            .iter()
            .find(|entry| entry.lane == lane)
            .cloned();
        let events = events.clone();
        schedulers.spawn(async move { schedule_lane(config, lane, durable, events, queues).await });
    }

    while let Some(result) = schedulers.join_next().await {
        if let Err(error) = result {
            events.error(None, format!("scheduler task: {error}"));
            setup_error = Some("scheduler task failed".into());
        }
    }
    while let Some(result) = publishers_set.join_next().await {
        if let Err(error) = result {
            events.error(None, format!("publisher task: {error}"));
            setup_error = Some("publisher task failed".into());
        }
    }
    tokio::time::sleep(Duration::from_millis(load.run.drain_ms)).await;
    for (lane, progress) in &durable_progress {
        let deadline =
            tokio::time::Instant::now() + Duration::from_millis(load.run.drain_ms + 10_000);
        while !progress.load(Ordering::Relaxed) && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if !progress.load(Ordering::Relaxed) {
            events.error(Some(*lane), "durable consumer settlement deadline exceeded");
            setup_error = Some("durable consumer settlement deadline".into());
        }
    }
    let _ = stop_tx.send(true);
    let consumers = tokio::time::timeout(Duration::from_millis(5_000), async {
        while let Some(result) = consumers_set.join_next().await {
            if let Err(error) = result {
                events.error(None, format!("consumer task: {error}"));
            }
        }
    })
    .await;
    if consumers.is_err() {
        events.error(None, "consumer shutdown deadline exceeded");
        setup_error = Some("consumer shutdown deadline".into());
        consumers_set.abort_all();
        while consumers_set.join_next().await.is_some() {}
    }

    let diagnostic_failed = events.diag_failed();
    let diagnostic_truncated = events.diag.as_ref().is_some_and(DiagWriter::truncated);
    let failed =
        events.failed.load(Ordering::Relaxed) || setup_error.is_some() || diagnostic_failed;
    let outcome = if failed { "invalid" } else { "complete" };
    events.emit(D02Event::RunEnd {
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
        "schema": "rovqet-d02-run-v1",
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
        serde_json::to_vec_pretty(&state).map_err(|error| error.to_string())?,
    )
    .map_err(|error| error.to_string())?;
    Ok(failed)
}

fn peer_json(peer: &async_nats::jetstream::stream::PeerInfo) -> D02Peer {
    D02Peer {
        name: peer.name.clone(),
        current: peer.current,
        offline: peer.offline,
        lag: peer.lag,
    }
}

async fn run_check(
    endpoint: SocketAddr,
    output: PathBuf,
    lane: Lane,
    stream_name: String,
    consumer_name: String,
) -> Result<(), String> {
    let client = connect(endpoint).await?;
    let js = async_nats::jetstream::new(client);
    let mut stream = js
        .get_stream(&stream_name)
        .await
        .map_err(|error| format!("get stream {stream_name}: {error}"))?;
    let info = stream
        .info()
        .await
        .map_err(|error| format!("stream info: {error}"))?
        .clone();
    let cluster = info.cluster.as_ref().map(|cluster| D02ClusterCheck {
        name: cluster.name.clone(),
        leader: cluster.leader.clone(),
        replicas: cluster.replicas.iter().map(peer_json).collect(),
    });
    let mut messages = Vec::new();
    if info.state.messages > 0 {
        for sequence in info.state.first_sequence..=info.state.last_sequence {
            match stream.get_raw_message(sequence).await {
                Ok(message) => {
                    let (id, publisher) = match payload_identity(&message.payload) {
                        Ok((id, publisher)) => (Some(id), Some(publisher)),
                        Err(_) => (None, None),
                    };
                    messages.push(D02StoredMessage {
                        sequence,
                        id,
                        publisher,
                        digest: digest(&message.payload),
                    });
                }
                Err(error) => {
                    return Err(format!("stored message {sequence} unavailable: {error}"));
                }
            }
        }
    }
    let consumer_info = stream
        .consumer_info(&consumer_name)
        .await
        .map_err(|error| format!("consumer info: {error}"))?;
    let consumer = D02ConsumerCheck {
        name: consumer_info.name.clone(),
        stream: consumer_info.stream_name.clone(),
        delivered_stream_sequence: consumer_info.delivered.stream_sequence,
        ack_floor_stream_sequence: consumer_info.ack_floor.stream_sequence,
        num_ack_pending: consumer_info.num_ack_pending as u64,
        num_pending: consumer_info.num_pending,
        ack_policy: format!("{:?}", consumer_info.config.ack_policy).to_lowercase(),
    };
    let consumer_handle: async_nats::jetstream::consumer::PullConsumer = stream
        .get_consumer(&consumer_name)
        .await
        .map_err(|error| format!("get consumer: {error}"))?;
    let mut batch = consumer_handle
        .fetch()
        .max_messages(1)
        .expires(Duration::from_millis(500))
        .messages()
        .await
        .map_err(|error| format!("consumer fetch: {error}"))?;
    let fetch_empty = batch.next().await.is_none();
    let check = D02Check {
        schema: "rovqet-d02-check-v1".into(),
        lane,
        stream: D02StreamCheck {
            name: stream_name,
            config_replicas: info.config.num_replicas,
            state_messages: info.state.messages,
            state_first_sequence: info.state.first_sequence,
            state_last_sequence: info.state.last_sequence,
            storage: format!("{:?}", info.config.storage).to_lowercase(),
            cluster,
        },
        consumer,
        messages,
        fetch_checked: true,
        fetch_empty,
    };
    let bytes = serde_json::to_vec_pretty(&check).map_err(|error| error.to_string())?;
    std::fs::write(&output, bytes).map_err(|error| error.to_string())?;
    println!(
        "{}",
        serde_json::to_string(
            &json!({"fetch_empty": fetch_empty, "messages": check.messages.len()})
        )
        .map_err(|error| error.to_string())?
    );
    Ok(())
}

fn write_replay_failure(run: &PathBuf, error: &str) {
    let failure = json!({"schema": "rovqet-d02-oracle-v1", "valid": false, "error": error});
    let _ = std::fs::write(
        run.join("summary.json"),
        serde_json::to_vec_pretty(&failure).unwrap_or_default(),
    );
}

fn replay_run(args: &[String]) -> Result<(), String> {
    let mut values = parse_values(args)?;
    let run = values
        .remove("--run")
        .map(PathBuf::from)
        .ok_or("missing --run")?;
    if !values.is_empty() {
        return Err(format!(
            "unknown flags: {:?}",
            values.keys().collect::<Vec<_>>()
        ));
    }
    let events = match load_events(run.join("generator/events.jsonl")) {
        Ok(events) => events,
        Err(error) => {
            write_replay_failure(&run, &error);
            return Err(error);
        }
    };
    let evidence = match rovqet_testkit::d02::load_evidence(run.join("evidence.json")) {
        Ok(evidence) => evidence,
        Err(error) => {
            write_replay_failure(&run, &error);
            return Err(error);
        }
    };
    match rovqet_testkit::d02::reconcile(&events, &evidence) {
        Ok(report) => {
            std::fs::write(
                run.join("summary.json"),
                serde_json::to_vec_pretty(&report).map_err(|error| error.to_string())?,
            )
            .map_err(|error| error.to_string())?;
            println!(
                "{}",
                serde_json::to_string(&report).map_err(|error| error.to_string())?
            );
            if report.valid {
                Ok(())
            } else {
                Err(format!("D-02 oracle rejected the run: {:?}", report.errors))
            }
        }
        Err(error) => {
            let failure = json!({"schema": "rovqet-d02-oracle-v1", "valid": false, "error": error});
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
        "d02-load" => match parse_load(rest) {
            Ok(load) => match run_load(load).await {
                Ok(failed) => {
                    if failed {
                        std::process::exit(1);
                    }
                    Ok(())
                }
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        },
        "d02-check" => match parse_check(rest) {
            Ok((endpoint, output, lane, stream, consumer)) => {
                run_check(endpoint, output, lane, stream, consumer).await
            }
            Err(error) => Err(error),
        },
        "d02-replay" => replay_run(rest),
        "--help" | "-h" => {
            println!("{}", usage());
            return;
        }
        other => Err(format!("unknown command {other}; see --help")),
    };
    if let Err(error) = result {
        eprintln!("d02: {error}");
        std::process::exit(2);
    }
}
