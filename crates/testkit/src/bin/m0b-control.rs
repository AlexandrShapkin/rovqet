//! M0.1b control receiver/generator over real loopback TCP sockets.
//!
//! Receiver and generator are separate OS processes with separate append-only
//! JSONL journals. The receiver reconstructs the deterministic plan from the
//! seed/configuration, verifies receipts from wire bytes only and emits raw
//! receipt/consumer-ACK observations. The generator never blocks its schedule
//! on acknowledgements and emits scheduled/attempted/sent/outcome events.
#![forbid(unsafe_code)]

use rovqet_testkit::journal::JsonlLog;
use rovqet_testkit::m0b::{
    self, DEFAULT_FIRST_T0_NS, DEFAULT_MAX_DELIVERY_LATENCY_NS, DEFAULT_MAX_GENERATOR_LATENESS_NS,
    M0bEvent, PublishOutcome, WorkloadConfig,
};
use rovqet_testkit::{digest, payload, payload_identity};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::fs::OpenOptions;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const KIND_DATA: u8 = 0x01;
const KIND_ACK: u8 = 0x02;
const KIND_PING: u8 = 0x10;
const KIND_PONG: u8 = 0x11;
const KIND_STOP: u8 = 0x12;
const KIND_STOP_ACK: u8 = 0x13;
const MAX_FRAME: usize = 1_048_576;
const CLOCK_SYNC_SAMPLES: usize = 5;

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

fn check_known(flags: &HashMap<String, String>, allowed: &[&str]) -> Result<(), String> {
    for key in flags.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(format!("unknown flag {key}"));
        }
    }
    Ok(())
}

fn write_frame(stream: &mut TcpStream, kind: u8, payload: &[u8]) -> io::Result<()> {
    if payload.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "frame too large",
        ));
    }
    let mut header = [0u8; 5];
    header[0] = kind;
    header[1..5].copy_from_slice(&(payload.len() as u32).to_be_bytes());
    stream.write_all(&header)?;
    stream.write_all(payload)?;
    stream.flush()
}

fn read_frame(stream: &mut TcpStream) -> io::Result<(u8, Vec<u8>)> {
    let mut header = [0u8; 5];
    stream.read_exact(&mut header)?;
    let kind = header[0];
    let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame exceeds bound",
        ));
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload)?;
    Ok((kind, payload))
}

fn emit(
    writer: &rovqet_testkit::journal::JsonlWriter<M0bEvent>,
    failure: &Arc<Mutex<Option<String>>>,
    event: &M0bEvent,
) -> Result<(), String> {
    if let Err(error) = writer.record(event) {
        if let Ok(mut slot) = failure.lock() {
            *slot = Some(error.clone());
        }
        return Err(error);
    }
    Ok(())
}

fn ready_file(path: &Path, port: u16) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)
        .map_err(|e| format!("ready file: {e}"))?;
    let value = json!({"port": port, "pid": std::process::id()});
    file.write_all(value.to_string().as_bytes())
        .map_err(|e| e.to_string())?;
    file.flush().map_err(|e| e.to_string())?;
    file.sync_all().map_err(|e| e.to_string())
}

fn receiver(flags: HashMap<String, String>) -> Result<(), String> {
    check_known(
        &flags,
        &[
            "--seed",
            "--messages",
            "--recipients",
            "--payload-bytes",
            "--rate",
            "--first-t0-ns",
            "--publishers",
            "--max-generator-lateness-ns",
            "--max-delivery-latency-ns",
            "--journal",
            "--ready-file",
            "--fault",
            "--suppress-ack-id",
            "--delay-frame-id",
            "--delay-recipient",
            "--delay-ms",
        ],
    )?;
    let config = parse_config(&flags)?;
    let fault = flag_string(&flags, "--fault", "none");
    if !matches!(
        fault.as_str(),
        "none" | "replace" | "corrupt" | "foreign" | "drop_response" | "late"
    ) {
        return Err(format!("unknown fault {fault}"));
    }
    if fault == "replace" && config.recipients < 2 {
        return Err("replace fault requires recipients >= 2".into());
    }
    let journal = flag_path(&flags, "--journal")?;
    let ready = flag_path(&flags, "--ready-file")?;
    let suppress_ack_id = flags
        .get("--suppress-ack-id")
        .map(|v| v.parse::<u64>().map_err(|_| "invalid --suppress-ack-id"))
        .transpose()?;
    let delay_frame_id = flags
        .get("--delay-frame-id")
        .map(|v| v.parse::<u64>().map_err(|_| "invalid --delay-frame-id"))
        .transpose()?;
    let delay_recipient = flag_usize(&flags, "--delay-recipient", 0)?;
    let delay_ms = flag_u64(&flags, "--delay-ms", 0)?;
    let plan = m0b::plan(&config)?;
    let expected_frames: u64 = plan
        .messages
        .iter()
        .map(|m| m.recipients.len() as u64)
        .sum();
    let last_id = config.messages.saturating_sub(1) as u64;
    let log = JsonlLog::<M0bEvent>::create(&journal, 65_536)?;
    let writer = log.writer();
    let failure = Arc::new(Mutex::new(None::<String>));
    let origin = Instant::now();
    let now_ns = || origin.elapsed().as_nanos().min(u64::MAX as u128) as u64;
    emit(
        &writer,
        &failure,
        &M0bEvent::RunStart {
            run: "m0b-control".into(),
            role: "receiver".into(),
            data_class: "real".into(),
            fault: fault.clone(),
            plan_digest: plan.plan_digest.clone(),
            config: config.clone(),
            at_local_ns: 0,
        },
    )?;
    let listener = TcpListener::bind(("127.0.0.1", 0)).map_err(|e| e.to_string())?;
    let port = listener.local_addr().map_err(|e| e.to_string())?.port();
    listener.set_nonblocking(true).map_err(|e| e.to_string())?;
    ready_file(&ready, port)?;
    let done = Arc::new(AtomicBool::new(false));
    let frames_received = Arc::new(AtomicU64::new(0));
    let mut handles: Vec<JoinHandle<()>> = Vec::new();
    while !done.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, _)) => {
                let writer = writer.clone();
                let failure = failure.clone();
                let done = done.clone();
                let frames_received = frames_received.clone();
                let config = config.clone();
                let fault = fault.clone();
                let origin = origin;
                handles.push(thread::spawn(move || {
                    if let Err(error) = handle_receiver_connection(
                        stream,
                        writer,
                        failure.clone(),
                        done,
                        frames_received,
                        config,
                        fault,
                        origin,
                        suppress_ack_id,
                        delay_frame_id,
                        delay_recipient,
                        delay_ms,
                        last_id,
                    ) {
                        if let Ok(mut slot) = failure.lock() {
                            if slot.is_none() {
                                *slot = Some(error);
                            }
                        }
                    }
                }));
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(1));
            }
            Err(error) => {
                if let Ok(mut slot) = failure.lock() {
                    *slot = Some(format!("accept: {error}"));
                }
                done.store(true, Ordering::Relaxed);
            }
        }
    }
    for handle in handles {
        let _ = handle.join();
    }
    let frames = frames_received.load(Ordering::Relaxed);
    emit(
        &writer,
        &failure,
        &M0bEvent::RunEnd {
            at_local_ns: now_ns(),
            frames_expected: Some(expected_frames),
            frames_received: Some(frames),
            note: Some(format!(
                "fault={fault}; suppress_ack_id={suppress_ack_id:?}; delay_frame_id={delay_frame_id:?}; delay_recipient={delay_recipient}; delay_ms={delay_ms}"
            )),
        },
    )?;
    log.finish()?;
    let error = failure.lock().unwrap().take();
    if let Some(error) = error {
        return Err(error);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn handle_receiver_connection(
    mut stream: TcpStream,
    writer: rovqet_testkit::journal::JsonlWriter<M0bEvent>,
    failure: Arc<Mutex<Option<String>>>,
    done: Arc<AtomicBool>,
    frames_received: Arc<AtomicU64>,
    config: WorkloadConfig,
    fault: String,
    origin: Instant,
    suppress_ack_id: Option<u64>,
    delay_frame_id: Option<u64>,
    delay_recipient: usize,
    delay_ms: u64,
    last_id: u64,
) -> Result<(), String> {
    stream.set_nodelay(true).ok();
    stream.set_read_timeout(Some(Duration::from_secs(30))).ok();
    let now_ns = || origin.elapsed().as_nanos().min(u64::MAX as u128) as u64;
    let mut hello = [0u8; 1];
    stream.read_exact(&mut hello).map_err(|e| e.to_string())?;
    match hello[0] {
        b'C' => loop {
            let (kind, payload) = match read_frame(&mut stream) {
                Ok(frame) => frame,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::UnexpectedEof
                            | io::ErrorKind::ConnectionReset
                            | io::ErrorKind::BrokenPipe
                            | io::ErrorKind::TimedOut
                            | io::ErrorKind::WouldBlock
                    ) =>
                {
                    return Ok(());
                }
                Err(error) => return Err(format!("control read: {error}")),
            };
            match kind {
                KIND_PING => {
                    if payload.len() != 8 {
                        return Err("ping payload length".into());
                    }
                    let t_r_recv = now_ns();
                    let t_r_send = now_ns();
                    let mut pong = Vec::with_capacity(24);
                    pong.extend_from_slice(&payload);
                    pong.extend_from_slice(&t_r_recv.to_be_bytes());
                    pong.extend_from_slice(&t_r_send.to_be_bytes());
                    write_frame(&mut stream, KIND_PONG, &pong).map_err(|e| e.to_string())?;
                }
                KIND_STOP => {
                    done.store(true, Ordering::Relaxed);
                    let _ = write_frame(&mut stream, KIND_STOP_ACK, &[]);
                    return Ok(());
                }
                other => return Err(format!("unexpected control frame {other}")),
            }
        },
        b'D' => loop {
            let (kind, bytes) = match read_frame(&mut stream) {
                Ok(frame) => frame,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::UnexpectedEof
                            | io::ErrorKind::ConnectionReset
                            | io::ErrorKind::BrokenPipe
                            | io::ErrorKind::TimedOut
                            | io::ErrorKind::WouldBlock
                    ) =>
                {
                    return Ok(());
                }
                Err(error) => return Err(format!("data read: {error}")),
            };
            if kind != KIND_DATA {
                return Err(format!("unexpected data frame kind {kind}"));
            }
            let parsed = payload_identity(&bytes);
            let (id, publisher, identity_ok) = match parsed {
                Ok((id, publisher)) => (Some(id), Some(publisher), true),
                Err(_) => (None, None, false),
            };
            let actual_digest = digest(&bytes);
            let payload_bytes = bytes.len();
            let recipients: Vec<usize> = if fault == "replace" && id == Some(last_id) {
                let mut list = vec![0usize, 0usize];
                for recipient in 1..config.recipients - 1 {
                    list.push(recipient);
                }
                list
            } else {
                (0..config.recipients).collect()
            };
            for recipient in recipients {
                if delay_frame_id == id && delay_recipient == recipient && delay_ms > 0 {
                    thread::sleep(Duration::from_millis(delay_ms));
                }
                let tr = now_ns();
                frames_received.fetch_add(1, Ordering::Relaxed);
                emit(
                    &writer,
                    &failure,
                    &M0bEvent::Received {
                        id,
                        publisher,
                        recipient,
                        tr_local_ns: tr,
                        digest: actual_digest.clone(),
                        payload_bytes,
                        identity_ok,
                    },
                )?;
                emit(
                    &writer,
                    &failure,
                    &M0bEvent::ConsumerAck {
                        id,
                        recipient,
                        tc_local_ns: now_ns(),
                        group: "control".into(),
                        generation: 1,
                    },
                )?;
            }
            let suppress = id.is_some() && suppress_ack_id == id;
            if !suppress {
                let ack_id = id.unwrap_or(u64::MAX);
                let mut ack = Vec::with_capacity(9);
                ack.extend_from_slice(&ack_id.to_be_bytes());
                ack.push(u8::from(identity_ok));
                write_frame(&mut stream, KIND_ACK, &ack).map_err(|e| e.to_string())?;
            }
        },
        other => Err(format!("unknown connection hello {other}")),
    }
}

struct MessageState {
    emitted: bool,
}

fn elapsed_ns(origin: Instant) -> u64 {
    origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

fn sync_clock(
    control: &mut TcpStream,
    origin: Instant,
    phase: &str,
    writer: &rovqet_testkit::journal::JsonlWriter<M0bEvent>,
    failure: &Arc<Mutex<Option<String>>>,
) -> Result<(), String> {
    control
        .set_read_timeout(Some(Duration::from_secs(5)))
        .map_err(|e| e.to_string())?;
    for _ in 0..CLOCK_SYNC_SAMPLES {
        let t_g_send = elapsed_ns(origin);
        write_frame(control, KIND_PING, &t_g_send.to_be_bytes()).map_err(|e| e.to_string())?;
        let (kind, payload) = read_frame(control).map_err(|e| e.to_string())?;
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
        emit(
            writer,
            failure,
            &M0bEvent::ClockSync {
                phase: phase.into(),
                t_g_send_ns: t_g_send,
                t_g_recv_ns: t_g_recv,
                t_r_recv_ns: t_r_recv,
                t_r_send_ns: t_r_send,
                rtt_ns: rtt,
                offset_ns,
                max_error_ns,
            },
        )?;
    }
    Ok(())
}

fn generator(flags: HashMap<String, String>) -> Result<(), String> {
    check_known(
        &flags,
        &[
            "--seed",
            "--messages",
            "--recipients",
            "--payload-bytes",
            "--rate",
            "--first-t0-ns",
            "--publishers",
            "--max-generator-lateness-ns",
            "--max-delivery-latency-ns",
            "--journal",
            "--port",
            "--fault",
            "--drain-ms",
        ],
    )?;
    let config = parse_config(&flags)?;
    let fault = flag_string(&flags, "--fault", "none");
    if !matches!(
        fault.as_str(),
        "none" | "replace" | "corrupt" | "foreign" | "drop_response" | "late"
    ) {
        return Err(format!("unknown fault {fault}"));
    }
    let journal = flag_path(&flags, "--journal")?;
    let port: u16 = flags
        .get("--port")
        .ok_or("missing --port")?
        .parse()
        .map_err(|_| "invalid --port")?;
    let drain_ms = flag_u64(&flags, "--drain-ms", 2000)?;
    if drain_ms > 60_000 {
        return Err("drain-ms exceeds bound".into());
    }
    let plan = m0b::plan(&config)?;
    let log = JsonlLog::<M0bEvent>::create(&journal, 65_536)?;
    let writer = log.writer();
    let failure = Arc::new(Mutex::new(None::<String>));
    let address = format!("127.0.0.1:{port}");
    let mut control = TcpStream::connect(&address).map_err(|e| format!("control connect: {e}"))?;
    control.set_nodelay(true).ok();
    control.set_read_timeout(Some(Duration::from_secs(5))).ok();
    control.write_all(b"C").map_err(|e| e.to_string())?;
    let mut data = TcpStream::connect(&address).map_err(|e| format!("data connect: {e}"))?;
    data.set_nodelay(true).ok();
    data.write_all(b"D").map_err(|e| e.to_string())?;
    let origin = Instant::now();
    emit(
        &writer,
        &failure,
        &M0bEvent::RunStart {
            run: "m0b-control".into(),
            role: "generator".into(),
            data_class: "real".into(),
            fault: fault.clone(),
            plan_digest: plan.plan_digest.clone(),
            config: config.clone(),
            at_local_ns: 0,
        },
    )?;
    sync_clock(&mut control, origin, "before", &writer, &failure)?;
    for message in &plan.messages {
        emit(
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
    let states: Arc<Mutex<BTreeMap<u64, MessageState>>> = Arc::new(Mutex::new(
        plan.messages
            .iter()
            .map(|m| (m.id, MessageState { emitted: false }))
            .collect(),
    ));
    let total_acks = Arc::new(AtomicU64::new(0));
    let stop_readers = Arc::new(AtomicBool::new(false));
    let reader_handle = {
        let mut reader_stream = data.try_clone().map_err(|e| e.to_string())?;
        let writer = writer.clone();
        let failure = failure.clone();
        let states = states.clone();
        let total_acks = total_acks.clone();
        let stop_readers = stop_readers.clone();
        thread::spawn(move || {
            let _ = reader_stream.set_read_timeout(Some(Duration::from_millis(200)));
            loop {
                if stop_readers.load(Ordering::Relaxed) {
                    break;
                }
                match read_frame(&mut reader_stream) {
                    Ok((kind, payload)) => {
                        if kind != KIND_ACK || payload.len() != 9 {
                            if let Ok(mut slot) = failure.lock() {
                                if slot.is_none() {
                                    *slot = Some("invalid ACK frame".into());
                                }
                            }
                            break;
                        }
                        let id = u64::from_be_bytes(payload[0..8].try_into().unwrap());
                        total_acks.fetch_add(1, Ordering::Relaxed);
                        let mut should_emit = false;
                        if let Ok(mut map) = states.lock() {
                            if let Some(state) = map.get_mut(&id) {
                                if !state.emitted {
                                    state.emitted = true;
                                    should_emit = true;
                                }
                            }
                        }
                        if should_emit {
                            let ta = elapsed_ns(origin);
                            if let Err(error) = writer.record(&M0bEvent::Outcome {
                                id,
                                attempt: 0,
                                outcome: PublishOutcome::Admitted,
                                ta_ns: Some(ta),
                            }) {
                                if let Ok(mut slot) = failure.lock() {
                                    *slot = Some(error);
                                }
                                break;
                            }
                        }
                    }
                    Err(error)
                        if matches!(
                            error.kind(),
                            io::ErrorKind::WouldBlock
                                | io::ErrorKind::TimedOut
                                | io::ErrorKind::Interrupted
                        ) =>
                    {
                        continue;
                    }
                    Err(_) => break,
                }
            }
        })
    };
    let payloads: Vec<Vec<u8>> = plan
        .messages
        .iter()
        .map(|m| payload(config.seed, m.id, m.publisher, m.payload_bytes))
        .collect();
    let last_index = config.messages - 1;
    let foreign_id = config.messages as u64 + 1000;
    for (index, message) in plan.messages.iter().enumerate() {
        loop {
            let now = elapsed_ns(origin);
            if now >= message.t0_ns {
                break;
            }
            let remaining = message.t0_ns - now;
            if remaining > 2_000_000 {
                thread::sleep(Duration::from_nanos(remaining - 1_000_000));
            } else {
                std::hint::spin_loop();
            }
        }
        let t1 = elapsed_ns(origin);
        emit(
            &writer,
            &failure,
            &M0bEvent::Attempted {
                id: message.id,
                attempt: 0,
                t1_ns: t1,
            },
        )?;
        let mut body = payloads[index].clone();
        if fault == "corrupt" && index == last_index {
            body[20] ^= 0xff;
        } else if fault == "foreign" && index == last_index {
            body = payload(config.seed, foreign_id, 0, config.payload_bytes);
        }
        write_frame(&mut data, KIND_DATA, &body).map_err(|e| format!("send: {e}"))?;
        let t2 = elapsed_ns(origin);
        emit(
            &writer,
            &failure,
            &M0bEvent::Sent {
                id: message.id,
                attempt: 0,
                t2_ns: t2,
            },
        )?;
    }
    let deadline = Instant::now() + Duration::from_millis(drain_ms);
    while total_acks.load(Ordering::Relaxed) < config.messages as u64 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    stop_readers.store(true, Ordering::Relaxed);
    let _ = data.shutdown(Shutdown::Both);
    let _ = reader_handle.join();
    let mut pending_unknown = Vec::new();
    if let Ok(mut map) = states.lock() {
        for (id, state) in map.iter_mut() {
            if !state.emitted {
                state.emitted = true;
                pending_unknown.push(*id);
            }
        }
    }
    for id in pending_unknown {
        emit(
            &writer,
            &failure,
            &M0bEvent::Outcome {
                id,
                attempt: 0,
                outcome: PublishOutcome::Unknown,
                ta_ns: None,
            },
        )?;
    }
    sync_clock(&mut control, origin, "after", &writer, &failure)?;
    write_frame(&mut control, KIND_STOP, &[]).map_err(|e| e.to_string())?;
    if let Ok((kind, _)) = read_frame(&mut control) {
        if kind != KIND_STOP_ACK {
            if let Ok(mut slot) = failure.lock() {
                *slot = Some("invalid stop acknowledgement".into());
            }
        }
    }
    drop(control);
    emit(
        &writer,
        &failure,
        &M0bEvent::RunEnd {
            at_local_ns: elapsed_ns(origin),
            frames_expected: None,
            frames_received: None,
            note: Some(format!(
                "fault={fault}; acks={}",
                total_acks.load(Ordering::Relaxed)
            )),
        },
    )?;
    log.finish()?;
    let error = failure.lock().unwrap().take();
    if let Some(error) = error {
        return Err(error);
    }
    Ok(())
}

fn verify(flags: HashMap<String, String>) -> Result<(), String> {
    check_known(&flags, &["--generator", "--receiver"])?;
    let generator = flag_path(&flags, "--generator")?;
    let receiver = flag_path(&flags, "--receiver")?;
    let result = match (m0b::load_events(&generator), m0b::load_events(&receiver)) {
        (Ok(main), Ok(observed)) => m0b::reconcile(&main, &observed),
        (Err(error), _) => m0b::invalid_verdict("unknown", format!("generator journal: {error}")),
        (_, Err(error)) => m0b::invalid_verdict("unknown", format!("receiver journal: {error}")),
    };
    println!(
        "{}",
        serde_json::to_string_pretty(&result).map_err(|e| e.to_string())?
    );
    Ok(())
}

fn main() {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        eprintln!("usage: m0b-control <receiver|generator|verify> [flags]");
        std::process::exit(2);
    }
    let mode = args.remove(0);
    let flags = match parse_flags(&args) {
        Ok(flags) => flags,
        Err(error) => {
            eprintln!("invalid arguments: {error}");
            std::process::exit(2);
        }
    };
    let result = match mode.as_str() {
        "receiver" => receiver(flags),
        "generator" => generator(flags),
        "verify" => verify(flags),
        other => Err(format!("unknown mode {other}")),
    };
    if let Err(error) = result {
        eprintln!("m0b-control failed: {error}");
        std::process::exit(1);
    }
}
