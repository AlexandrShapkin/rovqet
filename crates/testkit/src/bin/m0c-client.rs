//! M0.1c matched real-broker pilot client for Rovqet and pinned NATS Core.
//!
//! The generator and receiver are separate OS processes. Both open real
//! independent broker sessions, exchange deterministic M0.1b payloads through
//! the broker, and own separate append-only journals. A loopback sideband
//! channel transports only clock-sync and shutdown control, never application
//! payloads. The independent Python oracle re-derives counts, identities,
//! digests, recipients and nearest-rank timings from the raw journals.
#![forbid(unsafe_code)]

use futures_util::StreamExt;
use rovqet_sdk::{Client, ClientConfig, ClientError, PublishOptions};
use rovqet_testkit::journal::JsonlLog;
use rovqet_testkit::m0b::{
    self, DEFAULT_FIRST_T0_NS, DEFAULT_MAX_DELIVERY_LATENCY_NS, DEFAULT_MAX_GENERATOR_LATENESS_NS,
    M0bEvent, PublishOutcome, WorkloadConfig,
};
use rovqet_testkit::{digest, payload, payload_identity};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;

const KIND_PING: u8 = 0x10;
const KIND_PONG: u8 = 0x11;
const KIND_STOP: u8 = 0x12;
const KIND_STOP_ACK: u8 = 0x13;
const MAX_FRAME: usize = 1_048_576;
const CLOCK_SYNC_SAMPLES: usize = 5;
const USER: &str = "rovqet";
const PASSWORD: &str = "development";

fn parse_flags(args: &[String]) -> Result<HashMap<String, String>, String> {
    let mut flags = HashMap::new();
    let mut iter = args.iter();
    while let Some(key) = iter.next() {
        if !key.starts_with("--") {
            return Err(format!("expected flag, got {key}"));
        }
        let value = iter
            .next()
            .ok_or_else(|| format!("missing value for {key}"))?
            .clone();
        if flags.insert(key.clone(), value).is_some() {
            return Err(format!("duplicate flag {key}"));
        }
    }
    Ok(flags)
}

fn flag_u64(flags: &HashMap<String, String>, name: &str, default: u64) -> Result<u64, String> {
    match flags.get(name) {
        Some(value) => value
            .parse()
            .map_err(|_| format!("invalid integer for {name}: {value}")),
        None => Ok(default),
    }
}

fn flag_usize(
    flags: &HashMap<String, String>,
    name: &str,
    default: usize,
) -> Result<usize, String> {
    match flags.get(name) {
        Some(value) => value
            .parse()
            .map_err(|_| format!("invalid integer for {name}: {value}")),
        None => Ok(default),
    }
}

fn flag_string(flags: &HashMap<String, String>, name: &str, default: &str) -> String {
    flags
        .get(name)
        .cloned()
        .unwrap_or_else(|| default.to_string())
}

fn flag_path(flags: &HashMap<String, String>, name: &str) -> Result<PathBuf, String> {
    flags
        .get(name)
        .map(PathBuf::from)
        .ok_or_else(|| format!("missing required flag {name}"))
}

fn check_known(flags: &HashMap<String, String>, allowed: &[&str]) -> Result<(), String> {
    for key in flags.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(format!("unknown flag {key}"));
        }
    }
    Ok(())
}

fn parse_config(flags: &HashMap<String, String>) -> Result<WorkloadConfig, String> {
    let rate = flag_u64(flags, "--rate", 100)?;
    let config = WorkloadConfig {
        seed: flag_u64(flags, "--seed", 42)?,
        messages: flag_usize(flags, "--messages", 100)?,
        recipients: flag_usize(flags, "--recipients", 10)?,
        payload_bytes: flag_usize(flags, "--payload-bytes", 256)?,
        rate,
        interval_ns: WorkloadConfig::interval_for_rate(rate)?,
        first_t0_ns: flag_u64(flags, "--first-t0-ns", DEFAULT_FIRST_T0_NS)?,
        publishers: flag_usize(flags, "--publishers", 1)?,
        max_generator_lateness_ns: flag_u64(
            flags,
            "--max-generator-lateness-ns",
            DEFAULT_MAX_GENERATOR_LATENESS_NS,
        )?,
        max_delivery_latency_ns: flag_u64(
            flags,
            "--max-delivery-latency-ns",
            DEFAULT_MAX_DELIVERY_LATENCY_NS,
        )?,
    };
    config.validate()?;
    Ok(config)
}

const CONFIG_FLAGS: &[&str] = &[
    "--seed",
    "--messages",
    "--recipients",
    "--payload-bytes",
    "--rate",
    "--first-t0-ns",
    "--publishers",
    "--max-generator-lateness-ns",
    "--max-delivery-latency-ns",
];

fn elapsed_ns(origin: Instant) -> u64 {
    origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

fn unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

fn emit_m0b(
    writer: &rovqet_testkit::journal::JsonlWriter<M0bEvent>,
    failure: &Arc<Mutex<Option<String>>>,
    event: &M0bEvent,
) -> Result<(), String> {
    if let Err(error) = writer.record(event) {
        if let Ok(mut slot) = failure.lock() {
            if slot.is_none() {
                *slot = Some(error.clone());
            }
        }
        return Err(error);
    }
    Ok(())
}

fn emit_session(
    writer: &rovqet_testkit::journal::JsonlWriter<Value>,
    failure: &Arc<Mutex<Option<String>>>,
    event: Value,
) -> Result<(), String> {
    if let Err(error) = writer.record(&event) {
        if let Ok(mut slot) = failure.lock() {
            if slot.is_none() {
                *slot = Some(error.clone());
            }
        }
        return Err(error);
    }
    Ok(())
}

fn session_header(
    role: &str,
    backend: &str,
    endpoint: &str,
    topic: &str,
    origin_unix_ns: u64,
    config: &WorkloadConfig,
    plan_digest: &str,
    idle_connections: usize,
) -> Value {
    json!({
        "event": "session_start",
        "run": "m0c",
        "role": role,
        "backend": backend,
        "endpoint": endpoint,
        "topic": topic,
        "data_class": "real",
        "fault": "none",
        "plan_digest": plan_digest,
        "config": config,
        "idle_connections": idle_connections,
        "origin_unix_ns": origin_unix_ns,
        "at_local_ns": 0,
    })
}

async fn write_frame(stream: &mut TcpStream, kind: u8, payload: &[u8]) -> io::Result<()> {
    if payload.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "frame too large",
        ));
    }
    let mut header = [0u8; 5];
    header[0] = kind;
    header[1..5].copy_from_slice(&(payload.len() as u32).to_be_bytes());
    stream.write_all(&header).await?;
    stream.write_all(payload).await?;
    stream.flush().await
}

async fn read_frame(stream: &mut TcpStream) -> io::Result<(u8, Vec<u8>)> {
    let mut header = [0u8; 5];
    stream.read_exact(&mut header).await?;
    let kind = header[0];
    let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame exceeds bound",
        ));
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await?;
    Ok((kind, payload))
}

async fn write_ready(
    path: &Path,
    control_port: u16,
    backend: &str,
    established: usize,
) -> Result<(), String> {
    let value = json!({
        "control_port": control_port,
        "pid": std::process::id(),
        "backend": backend,
        "established": established,
        "origin_unix_ns": unix_ns(),
    });
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)
        .map_err(|e| format!("ready file: {e}"))?;
    file.write_all(value.to_string().as_bytes())
        .map_err(|e| e.to_string())?;
    file.flush().map_err(|e| e.to_string())?;
    file.sync_all().map_err(|e| e.to_string())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Backend {
    Rovqet,
    Nats,
}

impl Backend {
    fn parse(value: &str) -> Result<Self, String> {
        match value {
            "rovqet" => Ok(Self::Rovqet),
            "nats" => Ok(Self::Nats),
            other => Err(format!("unsupported Rust backend {other}")),
        }
    }
    fn as_str(self) -> &'static str {
        match self {
            Self::Rovqet => "rovqet",
            Self::Nats => "nats",
        }
    }
}

enum Subscription {
    Rovqet(Client),
    Nats {
        client: async_nats::Client,
        subscriber: async_nats::Subscriber,
    },
}

impl Subscription {
    async fn receive(&mut self) -> Result<Vec<u8>, String> {
        match self {
            Self::Rovqet(client) => client
                .receive()
                .await
                .map(|delivery| delivery.payload)
                .map_err(|e| e.to_string()),
            Self::Nats { client, subscriber } => {
                let _ = client;
                subscriber
                    .next()
                    .await
                    .map(|message| message.payload.to_vec())
                    .ok_or_else(|| "NATS subscription ended".into())
            }
        }
    }
}

fn rovqet_config(endpoint: SocketAddr) -> ClientConfig {
    ClientConfig {
        endpoint,
        request_timeout: Duration::from_secs(5),
        ..ClientConfig::default()
    }
}

async fn nats_barrier(client: &async_nats::Client, deadline: Duration) -> Result<(), String> {
    tokio::time::timeout(deadline, async {
        let subject = client.new_inbox();
        let mut replies = client
            .subscribe(subject.clone())
            .await
            .map_err(|e| e.to_string())?;
        client
            .publish(subject, Vec::from(b"ready").into())
            .await
            .map_err(|e| e.to_string())?;
        let reply = replies.next().await.ok_or("NATS readiness echo ended")?;
        if reply.payload.as_ref() != b"ready" {
            return Err("NATS readiness echo mismatch".into());
        }
        replies.unsubscribe().await.map_err(|e| e.to_string())?;
        Ok(())
    })
    .await
    .map_err(|_| "NATS round-trip barrier timeout".to_string())?
}

async fn connect_nats(endpoint: SocketAddr) -> Result<async_nats::Client, String> {
    let timeout = Duration::from_secs(5);
    let options = async_nats::ConnectOptions::new()
        .user_and_password(USER.into(), PASSWORD.into())
        .connection_timeout(timeout)
        .client_capacity(128)
        .subscription_capacity(64)
        .max_reconnects(1);
    match tokio::time::timeout(timeout, options.connect(endpoint.to_string())).await {
        Ok(Ok(client)) => Ok(client),
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err("NATS connect deadline exceeded".into()),
    }
}

struct PubSender {
    client: PubClient,
}

enum PubClient {
    Rovqet(Client),
    Nats(async_nats::Client),
}

impl PubSender {
    fn identity(&self) -> String {
        match &self.client {
            PubClient::Rovqet(client) => format!("principal:{}", client.principal()),
            PubClient::Nats(client) => format!("client_id:{}", client.server_info().client_id),
        }
    }
    fn auth_required(&self) -> Option<bool> {
        match &self.client {
            PubClient::Rovqet(_) => None,
            PubClient::Nats(client) => Some(client.server_info().auth_required),
        }
    }
    async fn ping(&mut self) -> Result<(), String> {
        match &mut self.client {
            PubClient::Rovqet(client) => client.ping().await.map_err(|e| e.to_string()),
            PubClient::Nats(_) => Ok(()),
        }
    }
    async fn settle(&self) -> Result<(), String> {
        match &self.client {
            PubClient::Rovqet(_) => Ok(()),
            PubClient::Nats(client) => tokio::time::timeout(Duration::from_secs(5), client.flush())
                .await
                .map_err(|_| "NATS local socket flush timeout".to_string())?
                .map_err(|e| e.to_string()),
        }
    }
    async fn publish(
        &mut self,
        topic: &str,
        id: u64,
        body: Vec<u8>,
        origin: Instant,
    ) -> (Option<u64>, PublishOutcome, Option<u64>, bool) {
        match &mut self.client {
            PubClient::Rovqet(client) => {
                let sent = Arc::new(AtomicU64::new(0));
                let marker = sent.clone();
                let result = client
                    .publish_with_observer(
                        topic,
                        &body,
                        PublishOptions {
                            key: id.to_be_bytes().to_vec(),
                            ttl: Duration::from_secs(2),
                            ..PublishOptions::default()
                        },
                        move || {
                            marker.store(elapsed_ns(origin), Ordering::Relaxed);
                        },
                    )
                    .await;
                let observed = sent.load(Ordering::Relaxed);
                let t2 = if observed == 0 {
                    elapsed_ns(origin)
                } else {
                    observed
                };
                match result {
                    Ok(_) => (
                        Some(t2),
                        PublishOutcome::Admitted,
                        Some(elapsed_ns(origin)),
                        observed != 0,
                    ),
                    Err(ClientError::Remote { .. }) => (
                        Some(t2),
                        PublishOutcome::Rejected,
                        Some(elapsed_ns(origin)),
                        observed != 0,
                    ),
                    Err(_) => (Some(t2), PublishOutcome::Unknown, None, observed != 0),
                }
            }
            PubClient::Nats(client) => {
                let timeout = Duration::from_secs(5);
                let result =
                    tokio::time::timeout(timeout, client.publish(topic.to_string(), body.into()))
                        .await;
                let t2 = elapsed_ns(origin);
                match result {
                    Ok(Ok(())) => (
                        Some(t2),
                        PublishOutcome::PublishedUnconfirmed,
                        Some(elapsed_ns(origin)),
                        true,
                    ),
                    _ => (Some(t2), PublishOutcome::Unknown, None, true),
                }
            }
        }
    }
}

async fn receiver(
    flags: HashMap<String, String>,
    backend: Backend,
    endpoint: SocketAddr,
    topic: String,
    idle_connections: usize,
) -> Result<(), String> {
    let config = parse_config(&flags)?;
    let plan = m0b::plan(&config)?;
    let journal = flag_path(&flags, "--journal")?;
    let sessions_journal = flag_path(&flags, "--sessions-journal")?;
    let ready_path = flag_path(&flags, "--ready-file")?;
    let log = JsonlLog::<M0bEvent>::create(&journal, 131_072)?;
    let session_log = JsonlLog::<Value>::create(&sessions_journal, 32_768)?;
    let writer = log.writer();
    let session_writer = session_log.writer();
    let failure = Arc::new(Mutex::new(None::<String>));
    let origin = Instant::now();
    let origin_unix = unix_ns();
    emit_m0b(
        &writer,
        &failure,
        &M0bEvent::RunStart {
            run: "m0c-client".into(),
            role: "receiver".into(),
            data_class: "real".into(),
            fault: "none".into(),
            plan_digest: plan.plan_digest.clone(),
            config: config.clone(),
            at_local_ns: 0,
        },
    )?;
    emit_session(
        &session_writer,
        &failure,
        session_header(
            "receiver",
            backend.as_str(),
            &endpoint.to_string(),
            &topic,
            origin_unix,
            &config,
            &plan.plan_digest,
            idle_connections,
        ),
    )?;

    let mut subscriptions: Vec<Subscription> = Vec::with_capacity(config.recipients);
    let mut idle_clients: Vec<Client> = Vec::with_capacity(idle_connections);
    let mut idle_nats: Vec<async_nats::Client> = Vec::with_capacity(idle_connections);
    let mut established = 0usize;
    let connect_begin = Instant::now();
    for id in 0..config.recipients {
        let begin = Instant::now();
        let client_name = format!("sub-{id}");
        match backend {
            Backend::Rovqet => {
                let mut client = Client::connect(rovqet_config(endpoint))
                    .await
                    .map_err(|e| format!("connect {client_name}: {e}"))?;
                let identity = format!("principal:{}", client.principal());
                client
                    .subscribe(&topic)
                    .await
                    .map_err(|e| format!("subscribe {client_name}: {e}"))?;
                emit_session(
                    &session_writer,
                    &failure,
                    json!({
                        "event": "connection",
                        "client": client_name,
                        "role": "subscriber",
                        "id": id,
                        "backend": backend.as_str(),
                        "connected": true,
                        "authenticated": true,
                        "identity": identity,
                        "auth_required": null,
                        "elapsed_ns": begin.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                        "at_local_ns": elapsed_ns(origin),
                        "error": null,
                    }),
                )?;
                subscriptions.push(Subscription::Rovqet(client));
            }
            Backend::Nats => {
                let client = connect_nats(endpoint).await?;
                nats_barrier(&client, Duration::from_secs(5)).await?;
                let subscriber = client
                    .subscribe(topic.clone())
                    .await
                    .map_err(|e| format!("subscribe {client_name}: {e}"))?;
                nats_barrier(&client, Duration::from_secs(5)).await?;
                let identity = format!("client_id:{}", client.server_info().client_id);
                let auth_required = Some(client.server_info().auth_required);
                emit_session(
                    &session_writer,
                    &failure,
                    json!({
                        "event": "connection",
                        "client": client_name,
                        "role": "subscriber",
                        "id": id,
                        "backend": backend.as_str(),
                        "connected": true,
                        "authenticated": true,
                        "identity": identity,
                        "auth_required": auth_required,
                        "elapsed_ns": begin.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                        "at_local_ns": elapsed_ns(origin),
                        "error": null,
                    }),
                )?;
                subscriptions.push(Subscription::Nats { client, subscriber });
            }
        }
        established += 1;
    }
    for id in 0..idle_connections {
        let begin = Instant::now();
        let client_name = format!("idle-{id}");
        match backend {
            Backend::Rovqet => {
                let client = Client::connect(rovqet_config(endpoint))
                    .await
                    .map_err(|e| format!("connect {client_name}: {e}"))?;
                let identity = format!("principal:{}", client.principal());
                emit_session(
                    &session_writer,
                    &failure,
                    json!({
                        "event": "connection",
                        "client": client_name,
                        "role": "idle",
                        "id": id,
                        "backend": backend.as_str(),
                        "connected": true,
                        "authenticated": true,
                        "identity": identity,
                        "auth_required": null,
                        "elapsed_ns": begin.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                        "at_local_ns": elapsed_ns(origin),
                        "error": null,
                    }),
                )?;
                idle_clients.push(client);
            }
            Backend::Nats => {
                let client = connect_nats(endpoint).await?;
                let identity = format!("client_id:{}", client.server_info().client_id);
                let auth_required = Some(client.server_info().auth_required);
                emit_session(
                    &session_writer,
                    &failure,
                    json!({
                        "event": "connection",
                        "client": client_name,
                        "role": "idle",
                        "id": id,
                        "backend": backend.as_str(),
                        "connected": true,
                        "authenticated": true,
                        "identity": identity,
                        "auth_required": auth_required,
                        "elapsed_ns": begin.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                        "at_local_ns": elapsed_ns(origin),
                        "error": null,
                    }),
                )?;
                idle_nats.push(client);
            }
        }
        established += 1;
    }
    let setup_secs = connect_begin.elapsed().as_secs_f64();
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| e.to_string())?;
    let control_port = listener.local_addr().map_err(|e| e.to_string())?.port();
    write_ready(&ready_path, control_port, backend.as_str(), established).await?;

    let (stop_tx, stop_rx) = watch::channel(false);
    let frames_received = Arc::new(AtomicU64::new(0));
    let subscriber_live = Arc::new(AtomicU64::new(config.recipients as u64));
    let error_count = Arc::new(AtomicU64::new(0));
    let mut receiver_tasks = JoinSet::new();
    for (recipient, mut subscription) in subscriptions.into_iter().enumerate() {
        let writer = writer.clone();
        let failure = failure.clone();
        let mut stopped = stop_rx.clone();
        let frames_received = frames_received.clone();
        let subscriber_live = subscriber_live.clone();
        let error_count = error_count.clone();
        receiver_tasks.spawn(async move {
            let mut dropped = false;
            loop {
                let delivery = tokio::select! {
                    biased;
                    _ = stopped.changed() => break,
                    value = subscription.receive() => value,
                };
                match delivery {
                    Ok(bytes) => {
                        let tr = elapsed_ns(origin);
                        let (id, publisher, identity_ok) = match payload_identity(&bytes) {
                            Ok((id, publisher)) => (Some(id), Some(publisher), true),
                            Err(_) => (None, None, false),
                        };
                        let digest_value = digest(&bytes);
                        frames_received.fetch_add(1, Ordering::Relaxed);
                        if let Err(error) = writer.record(&M0bEvent::Received {
                            id,
                            publisher,
                            recipient,
                            tr_local_ns: tr,
                            digest: digest_value,
                            payload_bytes: bytes.len(),
                            identity_ok,
                        }) {
                            if let Ok(mut slot) = failure.lock() {
                                if slot.is_none() {
                                    *slot = Some(error);
                                }
                            }
                            dropped = true;
                            break;
                        }
                    }
                    Err(error) => {
                        if *stopped.borrow() {
                            break;
                        }
                        error_count.fetch_add(1, Ordering::Relaxed);
                        dropped = true;
                        let _ = writer.record(&M0bEvent::Error {
                            message: format!("receive sub-{recipient}: {error}"),
                            at_local_ns: elapsed_ns(origin),
                        });
                        break;
                    }
                }
            }
            if dropped {
                subscriber_live.fetch_sub(1, Ordering::Relaxed);
            }
        });
    }
    let idle_task = {
        let session_writer = session_writer.clone();
        let failure = failure.clone();
        let mut stopped = stop_rx.clone();
        let subscriber_live = subscriber_live.clone();
        let error_count = error_count.clone();
        let requested = established;
        tokio::spawn(async move {
            let mut idle_rovqet = idle_clients;
            let mut idle_nats = idle_nats;
            let count_retained = |idle_rovqet: &[Client], idle_nats: &[async_nats::Client]| {
                let live_rovqet =
                    idle_rovqet.iter().filter(|client| client.is_open()).count() as u64;
                let live_nats = idle_nats
                    .iter()
                    .filter(|client| {
                        client.connection_state() == async_nats::connection::State::Connected
                    })
                    .count() as u64;
                live_rovqet + live_nats + subscriber_live.load(Ordering::Relaxed)
            };
            let mut min_retained = count_retained(&idle_rovqet, &idle_nats);
            if let Err(error) = session_writer.record(&json!({
                "event": "hold_sample",
                "phase": "start",
                "requested": requested,
                "established": established,
                "retained": min_retained,
                "at_local_ns": elapsed_ns(origin),
            })) {
                if let Ok(mut slot) = failure.lock() {
                    if slot.is_none() {
                        *slot = Some(error);
                    }
                }
            }
            let mut ticker = tokio::time::interval(Duration::from_millis(500));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut heartbeat = tokio::time::interval(Duration::from_secs(10));
            heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            heartbeat.tick().await;
            loop {
                tokio::select! {
                    biased;
                    _ = stopped.changed() => break,
                    _ = ticker.tick() => {
                        let retained = count_retained(&idle_rovqet, &idle_nats);
                        min_retained = min_retained.min(retained);
                        if let Err(error) = session_writer.record(&json!({
                            "event": "hold_sample",
                            "phase": "sample",
                            "requested": requested,
                            "established": established,
                            "retained": retained,
                            "at_local_ns": elapsed_ns(origin),
                        })) {
                            if let Ok(mut slot) = failure.lock() {
                                if slot.is_none() {
                                    *slot = Some(error);
                                }
                            }
                        }
                    }
                    _ = heartbeat.tick() => {
                        if backend == Backend::Rovqet {
                            for client in idle_rovqet.iter_mut() {
                                if tokio::time::timeout(Duration::from_millis(500), client.ping())
                                    .await
                                    .is_err()
                                {
                                    error_count.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        }
                    }
                }
            }
            let retained_end = count_retained(&idle_rovqet, &idle_nats);
            min_retained = min_retained.min(retained_end);
            let _ = session_writer.record(&json!({
                "event": "hold_sample",
                "phase": "end",
                "requested": requested,
                "established": established,
                "retained": retained_end,
                "at_local_ns": elapsed_ns(origin),
            }));
            idle_rovqet.clear();
            idle_nats.clear();
            (min_retained, retained_end)
        })
    };

    let (mut control, _) = tokio::time::timeout(Duration::from_secs(120), listener.accept())
        .await
        .map_err(|_| "control accept timeout".to_string())?
        .map_err(|e| e.to_string())?;
    control.set_nodelay(true).ok();
    loop {
        let (kind, payload) =
            match tokio::time::timeout(Duration::from_secs(300), read_frame(&mut control)).await {
                Ok(Ok(frame)) => frame,
                Ok(Err(error)) => return Err(format!("control read: {error}")),
                Err(_) => return Err("control read timeout".into()),
            };
        match kind {
            KIND_PING => {
                if payload.len() != 8 {
                    return Err("invalid ping payload".into());
                }
                let t_r_recv = elapsed_ns(origin);
                let t_r_send = elapsed_ns(origin);
                let mut response = Vec::with_capacity(24);
                response.extend_from_slice(&payload);
                response.extend_from_slice(&t_r_recv.to_be_bytes());
                response.extend_from_slice(&t_r_send.to_be_bytes());
                write_frame(&mut control, KIND_PONG, &response)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            KIND_STOP => {
                let _ = stop_tx.send(true);
                while let Some(result) = receiver_tasks.join_next().await {
                    if let Err(error) = result {
                        if let Ok(mut slot) = failure.lock() {
                            if slot.is_none() {
                                *slot = Some(format!("receiver task: {error}"));
                            }
                        }
                    }
                }
                let (min_retained, retained_end) = idle_task
                    .await
                    .map_err(|e| format!("idle task join: {e}"))?;
                let frames = frames_received.load(Ordering::Relaxed);
                let errors = error_count.load(Ordering::Relaxed);
                let _ = emit_session(
                    &session_writer,
                    &failure,
                    json!({
                        "event": "session_end",
                        "at_local_ns": elapsed_ns(origin),
                        "established": established,
                        "retained_min": min_retained,
                        "retained_end": retained_end,
                        "setup_secs": setup_secs,
                        "errors": errors,
                    }),
                );
                let _ = emit_m0b(
                    &writer,
                    &failure,
                    &M0bEvent::RunEnd {
                        at_local_ns: elapsed_ns(origin),
                        frames_expected: Some(
                            plan.messages
                                .iter()
                                .map(|m| m.recipients.len() as u64)
                                .sum(),
                        ),
                        frames_received: Some(frames),
                        note: Some(format!(
                            "backend={}; idle_connections={idle_connections}",
                            backend.as_str()
                        )),
                    },
                );
                let log_result = log.finish();
                let session_result = session_log.finish();
                let failure_take = failure.lock().unwrap().take();
                let stop_result = write_frame(&mut control, KIND_STOP_ACK, &[])
                    .await
                    .map_err(|e| e.to_string());
                if let Some(error) = failure_take {
                    return Err(error);
                }
                log_result?;
                session_result?;
                stop_result?;
                return Ok(());
            }
            other => return Err(format!("unknown control frame {other}")),
        }
    }
}

async fn sync_clock(
    control: &mut TcpStream,
    origin: Instant,
    phase: &str,
    writer: &rovqet_testkit::journal::JsonlWriter<M0bEvent>,
    failure: &Arc<Mutex<Option<String>>>,
) -> Result<(), String> {
    for _ in 0..CLOCK_SYNC_SAMPLES {
        let t_g_send = elapsed_ns(origin);
        write_frame(control, KIND_PING, &t_g_send.to_be_bytes())
            .await
            .map_err(|e| e.to_string())?;
        let (kind, payload) = tokio::time::timeout(Duration::from_secs(5), read_frame(control))
            .await
            .map_err(|_| "clock sync timeout".to_string())?
            .map_err(|e| e.to_string())?;
        let t_g_recv = elapsed_ns(origin);
        if kind != KIND_PONG || payload.len() != 24 {
            return Err("invalid clock sync response".into());
        }
        let echoed = u64::from_be_bytes(payload[0..8].try_into().unwrap());
        if echoed != t_g_send {
            return Err("clock sync echo mismatch".into());
        }
        let t_r_recv = u64::from_be_bytes(payload[8..16].try_into().unwrap());
        let t_r_send = u64::from_be_bytes(payload[16..24].try_into().unwrap());
        let rtt = t_g_recv
            .checked_sub(t_g_send)
            .ok_or("negative clock sync RTT")?;
        let left = t_r_recv as i128 - t_g_send as i128;
        let right = t_r_send as i128 - t_g_recv as i128;
        let sum = left + right;
        let offset = if sum >= 0 { sum / 2 } else { -((-sum + 1) / 2) };
        let offset_ns = i64::try_from(offset).map_err(|_| "clock offset overflow")?;
        let max_error_ns = rtt / 2 + rtt % 2;
        emit_m0b(
            writer,
            failure,
            &M0bEvent::ClockSync {
                phase: phase.into(),
                t_g_send_ns: t_g_send,
                t_g_recv_ns: t_g_recv,
                t_r_recv_ns: t_r_recv,
                t_r_send_ns: t_r_send,
                rtt_ns: rtt,
                max_error_ns,
                offset_ns,
            },
        )?;
    }
    Ok(())
}

struct Job {
    id: u64,
    body: Vec<u8>,
}

async fn generator(
    flags: HashMap<String, String>,
    backend: Backend,
    endpoint: SocketAddr,
    topic: String,
) -> Result<(), String> {
    let config = parse_config(&flags)?;
    let plan = m0b::plan(&config)?;
    let journal = flag_path(&flags, "--journal")?;
    let sessions_journal = flag_path(&flags, "--sessions-journal")?;
    let control_port: u16 = flags
        .get("--control-port")
        .ok_or("missing --control-port")?
        .parse()
        .map_err(|_| "invalid --control-port")?;
    let drain_ms = flag_u64(&flags, "--drain-ms", 1500)?;
    if drain_ms > 60_000 {
        return Err("drain-ms exceeds bound".into());
    }
    let log = JsonlLog::<M0bEvent>::create(&journal, 131_072)?;
    let session_log = JsonlLog::<Value>::create(&sessions_journal, 32_768)?;
    let writer = log.writer();
    let session_writer = session_log.writer();
    let failure = Arc::new(Mutex::new(None::<String>));
    let session_origin = Instant::now();
    let session_unix = unix_ns();
    emit_session(
        &session_writer,
        &failure,
        session_header(
            "generator",
            backend.as_str(),
            &endpoint.to_string(),
            &topic,
            session_unix,
            &config,
            &plan.plan_digest,
            0,
        ),
    )?;
    let mut publishers: Vec<PubSender> = Vec::with_capacity(config.publishers);
    for id in 0..config.publishers {
        let begin = Instant::now();
        let client_name = format!("pub-{id}");
        let sender = match backend {
            Backend::Rovqet => PubSender {
                client: PubClient::Rovqet(
                    Client::connect(rovqet_config(endpoint))
                        .await
                        .map_err(|e| format!("connect {client_name}: {e}"))?,
                ),
            },
            Backend::Nats => PubSender {
                client: PubClient::Nats(connect_nats(endpoint).await?),
            },
        };
        emit_session(
            &session_writer,
            &failure,
            json!({
                "event": "connection",
                "client": client_name,
                "role": "publisher",
                "id": id,
                "backend": backend.as_str(),
                "connected": true,
                "authenticated": true,
                "identity": sender.identity(),
                "auth_required": sender.auth_required(),
                "elapsed_ns": begin.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                "at_local_ns": elapsed_ns(session_origin),
                "error": null,
            }),
        )?;
        publishers.push(sender);
    }
    let control = TcpStream::connect(("127.0.0.1", control_port))
        .await
        .map_err(|e| format!("control connect: {e}"))?;
    control.set_nodelay(true).ok();
    let mut control = control;
    let origin = Instant::now();
    let origin_tokio = tokio::time::Instant::now();
    let origin_unix = unix_ns();
    emit_m0b(
        &writer,
        &failure,
        &M0bEvent::RunStart {
            run: "m0c-client".into(),
            role: "generator".into(),
            data_class: "real".into(),
            fault: "none".into(),
            plan_digest: plan.plan_digest.clone(),
            config: config.clone(),
            at_local_ns: 0,
        },
    )?;
    emit_session(
        &session_writer,
        &failure,
        json!({
            "event": "measurement_start",
            "unix_ns": origin_unix,
            "at_local_ns": elapsed_ns(session_origin),
        }),
    )?;
    sync_clock(&mut control, origin, "before", &writer, &failure).await?;
    for message in &plan.messages {
        emit_m0b(
            &writer,
            &failure,
            &M0bEvent::Scheduled {
                id: message.id,
                publisher: message.publisher,
                recipients: message.recipients.clone(),
                digest: message.digest.clone(),
                payload_bytes: message.payload_bytes,
                t0_ns: message.t0_ns,
            },
        )?;
    }
    let bodies: Vec<Vec<u8>> = plan
        .messages
        .iter()
        .map(|m| payload(config.seed, m.id, m.publisher, m.payload_bytes))
        .collect();
    let mut senders: Vec<Option<mpsc::Sender<Job>>> = Vec::with_capacity(config.publishers);
    let mut workers: Vec<tokio::task::JoinHandle<Result<(), String>>> =
        Vec::with_capacity(config.publishers);
    for (publisher_id, client) in publishers.into_iter().enumerate() {
        let (tx, mut rx) = mpsc::channel::<Job>(64);
        senders.push(Some(tx));
        let writer = writer.clone();
        let session_writer = session_writer.clone();
        let failure = failure.clone();
        let topic = topic.clone();
        workers.push(tokio::spawn(async move {
            let mut client = client;
            let mut heartbeat = tokio::time::interval(Duration::from_secs(10));
            heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            heartbeat.tick().await;
            loop {
                let job = tokio::select! {
                    biased;
                    maybe = rx.recv() => match maybe { Some(job) => job, None => break },
                    _ = heartbeat.tick() => {
                        if backend == Backend::Rovqet {
                            let _ = client.ping().await;
                        }
                        continue;
                    }
                };
                let t1 = elapsed_ns(origin);
                emit_m0b(
                    &writer,
                    &failure,
                    &M0bEvent::Attempted {
                        id: job.id,
                        attempt: 0,
                        t1_ns: t1,
                    },
                )?;
                let (t2, outcome, ta, sent_observed) =
                    client.publish(&topic, job.id, job.body, origin).await;
                let _ = sent_observed;
                let t2 = t2.unwrap_or_else(|| elapsed_ns(origin));
                emit_m0b(
                    &writer,
                    &failure,
                    &M0bEvent::Sent {
                        id: job.id,
                        attempt: 0,
                        t2_ns: t2,
                    },
                )?;
                emit_m0b(
                    &writer,
                    &failure,
                    &M0bEvent::Outcome {
                        id: job.id,
                        attempt: 0,
                        outcome,
                        ta_ns: ta,
                    },
                )?;
                let _ = (&session_writer, publisher_id);
            }
            client.settle().await?;
            Ok::<(), String>(())
        }));
    }
    for (index, message) in plan.messages.iter().enumerate() {
        let target = origin_tokio + Duration::from_nanos(message.t0_ns);
        tokio::time::sleep_until(target).await;
        let publisher = message.publisher;
        let body = bodies[index].clone();
        if let Some(tx) = senders.get(publisher).and_then(|v| v.as_ref()) {
            tx.send(Job {
                id: message.id,
                body,
            })
            .await
            .map_err(|_| format!("publisher {publisher} worker closed"))?;
        } else {
            return Err(format!("publisher index {publisher} out of range"));
        }
    }
    senders.clear();
    for (index, handle) in workers.into_iter().enumerate() {
        match tokio::time::timeout(Duration::from_secs(30), handle).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => return Err(format!("publisher worker {index}: {error}")),
            Ok(Err(error)) => return Err(format!("publisher worker {index} join: {error}")),
            Err(_) => return Err(format!("publisher worker {index} timeout")),
        }
    }
    tokio::time::sleep(Duration::from_millis(drain_ms)).await;
    sync_clock(&mut control, origin, "after", &writer, &failure).await?;
    write_frame(&mut control, KIND_STOP, &[])
        .await
        .map_err(|e| e.to_string())?;
    let (kind, _) = tokio::time::timeout(Duration::from_secs(15), read_frame(&mut control))
        .await
        .map_err(|_| "stop ack timeout".to_string())?
        .map_err(|e| e.to_string())?;
    if kind != KIND_STOP_ACK {
        return Err("invalid stop acknowledgement".into());
    }
    emit_m0b(
        &writer,
        &failure,
        &M0bEvent::RunEnd {
            at_local_ns: elapsed_ns(origin),
            frames_expected: None,
            frames_received: None,
            note: Some(format!("backend={}", backend.as_str())),
        },
    )?;
    emit_session(
        &session_writer,
        &failure,
        json!({
            "event": "session_end",
            "at_local_ns": elapsed_ns(session_origin),
            "established": config.publishers,
            "retained_min": null,
            "retained_end": null,
            "setup_secs": null,
            "errors": 0,
        }),
    )?;
    log.finish()?;
    session_log.finish()?;
    if let Some(error) = failure.lock().unwrap().take() {
        return Err(error);
    }
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        eprintln!(
            "usage: m0c-client <receiver|generator> --backend rovqet|nats --endpoint 127.0.0.1:PORT ..."
        );
        std::process::exit(2);
    }
    let mode = args[0].clone();
    let flags = match parse_flags(&args[1..]) {
        Ok(flags) => flags,
        Err(error) => {
            eprintln!("invalid arguments: {error}");
            std::process::exit(2);
        }
    };
    let allowed = [
        CONFIG_FLAGS,
        &[
            "--backend",
            "--endpoint",
            "--topic",
            "--idle-connections",
            "--journal",
            "--sessions-journal",
            "--ready-file",
            "--control-port",
            "--drain-ms",
        ],
    ]
    .concat();
    if let Err(error) = check_known(&flags, &allowed) {
        eprintln!("{error}");
        std::process::exit(2);
    }
    let backend = match flags.get("--backend") {
        Some(value) => match Backend::parse(value) {
            Ok(backend) => backend,
            Err(error) => {
                eprintln!("{error}");
                std::process::exit(2);
            }
        },
        None => {
            eprintln!("missing --backend");
            std::process::exit(2);
        }
    };
    let endpoint: SocketAddr = match flags
        .get("--endpoint")
        .ok_or_else(|| "missing --endpoint".to_string())
        .and_then(|value| value.parse().map_err(|_| "invalid --endpoint".to_string()))
    {
        Ok(endpoint) => endpoint,
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(2);
        }
    };
    if !endpoint.ip().is_loopback() {
        eprintln!("endpoint must be loopback");
        std::process::exit(2);
    }
    let topic = flag_string(&flags, "--topic", "demo");
    let idle_connections = match flag_usize(&flags, "--idle-connections", 0) {
        Ok(value) => value,
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(2);
        }
    };
    let result = match mode.as_str() {
        "receiver" => receiver(flags, backend, endpoint, topic, idle_connections).await,
        "generator" => generator(flags, backend, endpoint, topic).await,
        other => Err(format!("unknown mode {other}")),
    };
    if let Err(error) = result {
        eprintln!("m0c-client: {error}");
        std::process::exit(2);
    }
}
