//! M0.1d isolated TCP/TLS 1.3 and QUIC transport-experiment schema and framing.
//!
//! This module is used only by the `m0d-transport` testkit spike. It does not touch
//! production listeners. The event schema keeps schedule, attempt, send invocation,
//! observable logical send completion, publication outcome, and complete payload
//! receipt distinct; unreliable QUIC datagrams use separate receipt events.
#![forbid(unsafe_code)]

use crate::m0b::PublishOutcome;
use crate::{digest, payload, payload_identity};
use serde::{Deserialize, Serialize};

pub const M0D_SCHEMA_VERSION: u64 = 1;
pub const DEFAULT_MAX_FRAME_BYTES: usize = 70_000;
pub const HARD_MAX_FRAME_BYTES: usize = 1_048_576;
pub const MAX_RECIPIENTS: usize = 4096;
pub const MAX_MESSAGES: usize = 1_000_000;
pub const MAX_PAYLOAD_BYTES: usize = 65_536;
pub const MAX_QUEUE_DEPTH: usize = 65_536;
pub const MAX_SESSIONS: usize = 16_384;
pub const MAX_INFLIGHT: usize = 4096;
pub const MAX_QUIC_WINDOW_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_DATAGRAM_BUFFER_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_SOCKET_BUFFER_BYTES: usize = 16 * 1024 * 1024;

pub const KIND_SUBSCRIBE: u8 = 1;
pub const KIND_SUBSCRIBE_ACK: u8 = 2;
pub const KIND_PUBLISH: u8 = 3;
pub const KIND_PUB_ACK: u8 = 4;
pub const KIND_DELIVER: u8 = 5;
pub const KIND_DATAGRAM_PUBLISH: u8 = 6;
pub const KIND_DATAGRAM_DELIVER: u8 = 7;
pub const KIND_PING: u8 = 8;
pub const KIND_PONG: u8 = 9;

pub const ACK_ADMITTED: u8 = 0;
pub const ACK_REJECTED: u8 = 1;
pub const ACK_UNKNOWN: u8 = 2;

/// Frozen experimental configuration. All dimensions are bounded before sockets open.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct M0dConfig {
    pub run: String,
    pub profile: String,
    pub mode: String,
    pub transport: String,
    pub address_family: String,
    pub seed: u64,
    pub messages: usize,
    pub recipients: usize,
    pub publishers: usize,
    pub payload_bytes: usize,
    pub rate: u64,
    pub interval_ns: u64,
    pub first_t0_ns: u64,
    pub idle_connections: usize,
    pub clients: usize,
    pub reconnect_attempts: usize,
    pub reconnect_backoff_ms: u64,
    pub max_generator_lateness_ns: u64,
    pub max_delivery_latency_ns: u64,
    pub max_frame_bytes: usize,
    pub queue_depth: usize,
    pub max_sessions: usize,
    pub max_inflight: usize,
    pub setup_concurrency: usize,
    pub quic_max_concurrent_bidi_streams: u32,
    pub quic_max_concurrent_uni_streams: u32,
    pub quic_receive_window: u64,
    pub quic_send_window: u64,
    pub quic_datagram_receive_buffer_bytes: usize,
    pub quic_datagram_send_buffer_bytes: usize,
    pub tcp_recv_buffer_bytes: usize,
    pub tcp_send_buffer_bytes: usize,
    pub handshake_timeout_ms: u64,
    pub io_timeout_ms: u64,
    pub drain_ms: u64,
    pub rebind_after_id: Option<u64>,
}

impl M0dConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.run.is_empty() || self.run.len() > 200 {
            return Err("run must be 1..=200 bytes".into());
        }
        if self.profile.is_empty() || self.profile.len() > 100 {
            return Err("profile must be 1..=100 bytes".into());
        }
        if !matches!(
            self.mode.as_str(),
            "idle" | "workload" | "reconnect" | "mobility" | "boundary"
        ) {
            return Err("unknown mode".into());
        }
        if !matches!(
            self.transport.as_str(),
            "tcp_tls13" | "quic_stream" | "quic_datagram"
        ) {
            return Err("unknown transport".into());
        }
        if !matches!(self.address_family.as_str(), "ipv4" | "ipv6") {
            return Err("unknown address_family".into());
        }
        if self.messages > MAX_MESSAGES {
            return Err("messages exceed bound".into());
        }
        if self.recipients > MAX_RECIPIENTS {
            return Err("recipients exceed bound".into());
        }
        if self.publishers > 1000 {
            return Err("publishers exceed bound".into());
        }
        if self.mode == "workload" && self.messages == 0 {
            return Err("workload mode requires messages".into());
        }
        if self.mode == "workload" && (self.recipients == 0 || self.publishers == 0) {
            return Err("workload mode requires recipients and publishers".into());
        }
        if self.messages > 0 {
            if self.payload_bytes < 20 || self.payload_bytes > MAX_PAYLOAD_BYTES {
                return Err("payload_bytes must be 20..=65536".into());
            }
            if self.rate == 0 || self.rate > 10_000_000 {
                return Err("rate must be 1..=10,000,000".into());
            }
            if self.interval_ns == 0 {
                return Err("interval_ns must be positive".into());
            }
            if self
                .messages
                .checked_mul(self.recipients)
                .is_none_or(|v| v > 5_000_000)
            {
                return Err("message*recipient slots exceed 5,000,000".into());
            }
        }
        if self.idle_connections > MAX_SESSIONS {
            return Err("idle_connections exceed bound".into());
        }
        if self.clients > 4096 || self.reconnect_attempts > 100 || self.reconnect_attempts == 0 {
            return Err("reconnect bounds invalid".into());
        }
        if self.reconnect_backoff_ms > 5_000 {
            return Err("reconnect_backoff_ms outside bound".into());
        }
        if self.max_generator_lateness_ns == 0 || self.max_delivery_latency_ns == 0 {
            return Err("timing bounds must be positive".into());
        }
        if self.max_frame_bytes == 0 || self.max_frame_bytes > HARD_MAX_FRAME_BYTES {
            return Err("max_frame_bytes outside bound".into());
        }
        if self.queue_depth == 0 || self.queue_depth > MAX_QUEUE_DEPTH {
            return Err("queue_depth outside bound".into());
        }
        if self.max_sessions == 0 || self.max_sessions > MAX_SESSIONS {
            return Err("max_sessions outside bound".into());
        }
        if self.max_inflight == 0 || self.max_inflight > MAX_INFLIGHT {
            return Err("max_inflight outside bound".into());
        }
        if self.setup_concurrency == 0 || self.setup_concurrency > MAX_SESSIONS {
            return Err("setup_concurrency outside bound".into());
        }
        if self.quic_max_concurrent_uni_streams > 1024 {
            return Err("quic uni stream limit outside bound".into());
        }
        if self.quic_receive_window == 0
            || self.quic_receive_window > MAX_QUIC_WINDOW_BYTES
            || self.quic_send_window == 0
            || self.quic_send_window > MAX_QUIC_WINDOW_BYTES
        {
            return Err("quic flow-control window outside bound".into());
        }
        if self.quic_datagram_receive_buffer_bytes == 0
            || self.quic_datagram_receive_buffer_bytes > MAX_DATAGRAM_BUFFER_BYTES
            || self.quic_datagram_send_buffer_bytes == 0
            || self.quic_datagram_send_buffer_bytes > MAX_DATAGRAM_BUFFER_BYTES
        {
            return Err("quic datagram buffer outside bound".into());
        }
        if self.tcp_recv_buffer_bytes > MAX_SOCKET_BUFFER_BYTES
            || self.tcp_send_buffer_bytes > MAX_SOCKET_BUFFER_BYTES
        {
            return Err("tcp socket buffer outside bound".into());
        }
        if self.handshake_timeout_ms == 0
            || self.handshake_timeout_ms > 300_000
            || self.io_timeout_ms == 0
            || self.io_timeout_ms > 300_000
            || self.drain_ms > 120_000
        {
            return Err("timeout outside bound".into());
        }
        Ok(())
    }

    pub fn uses_datagrams(&self) -> bool {
        self.transport == "quic_datagram"
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
pub enum M0dEvent {
    RunStart {
        run: String,
        role: String,
        transport: String,
        address_family: String,
        mode: String,
        profile: String,
        data_class: String,
        schema: u64,
        at_local_ns: u64,
        config: M0dConfig,
    },
    WorkloadStart {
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
        attempt: u64,
        t1_ns: u64,
    },
    SendInvocation {
        id: u64,
        attempt: u64,
        t2_invoke_ns: u64,
    },
    SendCompletion {
        id: u64,
        attempt: u64,
        status: String,
        t2_complete_ns: Option<u64>,
        error: Option<String>,
    },
    Outcome {
        id: u64,
        attempt: u64,
        outcome: PublishOutcome,
        ta_ns: Option<u64>,
        note: Option<String>,
    },
    Session {
        session_id: u64,
        side: String,
        transport: String,
        address_family: String,
        remote_addr: String,
        local_port: u16,
        connect_start_ns: u64,
        handshake_start_ns: u64,
        handshake_complete_ns: Option<u64>,
        success: bool,
        tls_version: Option<String>,
        alpn: Option<String>,
        server_name: Option<String>,
        peer_cert_sha256: Option<String>,
        failure_kind: Option<String>,
        attempt_index: Option<u64>,
        client_id: Option<u32>,
        recipient: Option<u32>,
        idle: Option<bool>,
    },
    Subscribed {
        recipient: u32,
        transport: String,
        at_local_ns: u64,
    },
    Admission {
        id: u64,
        attempt: u64,
        outcome: PublishOutcome,
        at_local_ns: u64,
        recipients: u32,
        note: Option<String>,
    },
    Received {
        id: u64,
        publisher: Option<usize>,
        recipient: usize,
        tr_local_ns: u64,
        digest: String,
        payload_bytes: usize,
        identity_ok: bool,
        complete: bool,
    },
    DatagramReceived {
        id: u64,
        publisher: Option<usize>,
        recipient: usize,
        tr_local_ns: u64,
        digest: String,
        payload_bytes: usize,
        identity_ok: bool,
        complete: bool,
        declared_length_ok: bool,
    },
    IncompleteFrame {
        recipient: Option<usize>,
        at_local_ns: u64,
        reason: String,
        received_bytes: usize,
    },
    DatagramDrop {
        id: u64,
        attempt: u64,
        recipient: u32,
        at_local_ns: u64,
        reason: String,
    },
    PathMigration {
        session_id: u64,
        old_remote_addr: String,
        new_remote_addr: String,
        at_local_ns: u64,
    },
    MobilityRebind {
        id: u64,
        old_local_addr: String,
        new_local_addr: String,
        at_local_ns: u64,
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
    StreamLimitBoundary {
        observed: String,
        stream_index: u32,
        at_local_ns: u64,
        note: String,
    },
    Error {
        message: String,
        at_local_ns: u64,
    },
    RunEnd {
        at_local_ns: u64,
        frames_expected: Option<u64>,
        frames_received: Option<u64>,
        sessions_expected: Option<u64>,
        sessions_established: Option<u64>,
        note: Option<String>,
        cpu_user_ticks: Option<u64>,
        cpu_system_ticks: Option<u64>,
        max_rss_kb: Option<u64>,
        process_starttime_ticks: Option<u64>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishFrame {
    pub id: u64,
    pub attempt: u64,
    pub publisher: u32,
    pub recipients: Vec<u32>,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliverFrame {
    pub id: u64,
    pub publisher: u32,
    pub payload: Vec<u8>,
}

/// Encode a reliable-stream frame: 4-byte big-endian body length, then kind + body.
pub fn encode_frame(kind: u8, fields: &[u8], max_frame_bytes: usize) -> Result<Vec<u8>, String> {
    if max_frame_bytes == 0 || max_frame_bytes > HARD_MAX_FRAME_BYTES {
        return Err("max_frame_bytes outside bound".into());
    }
    let body_len = 1usize
        .checked_add(fields.len())
        .ok_or("frame length overflow")?;
    if body_len > max_frame_bytes {
        return Err(format!(
            "frame body {body_len} exceeds max_frame_bytes {max_frame_bytes}"
        ));
    }
    let total = 4usize.checked_add(body_len).ok_or("frame total overflow")?;
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&(body_len as u32).to_be_bytes());
    out.push(kind);
    out.extend_from_slice(fields);
    Ok(out)
}

pub fn split_body<'a>(body: &'a [u8], max_frame_bytes: usize) -> Result<(u8, &'a [u8]), String> {
    if body.is_empty() {
        return Err("empty frame body".into());
    }
    if body.len() > max_frame_bytes {
        return Err("frame body exceeds configured bound".into());
    }
    Ok((body[0], &body[1..]))
}

pub fn validate_frame_length(body_len: u32, max_frame_bytes: usize) -> Result<usize, String> {
    let n = usize::try_from(body_len).map_err(|_| "frame length overflow")?;
    if n == 0 || n > max_frame_bytes {
        return Err(format!(
            "frame body length {n} outside 1..={max_frame_bytes}"
        ));
    }
    Ok(n)
}

pub fn encode_ping(nonce: u64, max_frame_bytes: usize) -> Result<Vec<u8>, String> {
    encode_frame(KIND_PING, &nonce.to_be_bytes(), max_frame_bytes)
}

pub fn decode_ping(fields: &[u8]) -> Result<u64, String> {
    if fields.len() != 8 {
        return Err("ping body length".into());
    }
    Ok(u64::from_be_bytes(fields.try_into().unwrap()))
}

pub fn encode_pong(nonce: u64, max_frame_bytes: usize) -> Result<Vec<u8>, String> {
    encode_frame(KIND_PONG, &nonce.to_be_bytes(), max_frame_bytes)
}

pub fn encode_subscribe(recipient: u32, max_frame_bytes: usize) -> Result<Vec<u8>, String> {
    encode_frame(KIND_SUBSCRIBE, &recipient.to_be_bytes(), max_frame_bytes)
}

pub fn decode_subscribe(fields: &[u8]) -> Result<u32, String> {
    if fields.len() != 4 {
        return Err("subscribe body length".into());
    }
    Ok(u32::from_be_bytes(fields.try_into().unwrap()))
}

pub fn encode_subscribe_ack(recipient: u32, max_frame_bytes: usize) -> Result<Vec<u8>, String> {
    encode_frame(
        KIND_SUBSCRIBE_ACK,
        &recipient.to_be_bytes(),
        max_frame_bytes,
    )
}

pub fn decode_subscribe_ack(fields: &[u8]) -> Result<u32, String> {
    decode_subscribe(fields)
}

pub fn encode_publish(frame: &PublishFrame, max_frame_bytes: usize) -> Result<Vec<u8>, String> {
    if frame.recipients.len() > MAX_RECIPIENTS {
        return Err("recipient list exceeds bound".into());
    }
    if frame.payload.len() < 20 || frame.payload.len() > MAX_PAYLOAD_BYTES {
        return Err("publish payload outside bound".into());
    }
    let mut fields = Vec::with_capacity(
        4 + 8 + 8 + 4 + 4 + frame.recipients.len() * 4 + 4 + frame.payload.len(),
    );
    fields.extend_from_slice(&frame.id.to_be_bytes());
    fields.extend_from_slice(&frame.attempt.to_be_bytes());
    fields.extend_from_slice(&frame.publisher.to_be_bytes());
    fields.extend_from_slice(&(frame.recipients.len() as u32).to_be_bytes());
    for recipient in &frame.recipients {
        fields.extend_from_slice(&recipient.to_be_bytes());
    }
    fields.extend_from_slice(&(frame.payload.len() as u32).to_be_bytes());
    fields.extend_from_slice(&frame.payload);
    encode_frame(KIND_PUBLISH, &fields, max_frame_bytes)
}

pub fn decode_publish(fields: &[u8]) -> Result<PublishFrame, String> {
    if fields.len() < 28 {
        return Err("publish fields truncated".into());
    }
    let id = u64::from_be_bytes(fields[0..8].try_into().unwrap());
    let attempt = u64::from_be_bytes(fields[8..16].try_into().unwrap());
    let publisher = u32::from_be_bytes(fields[16..20].try_into().unwrap());
    let count = u32::from_be_bytes(fields[20..24].try_into().unwrap()) as usize;
    if count > MAX_RECIPIENTS {
        return Err("publish recipient count exceeds bound".into());
    }
    let list_end = 24usize
        .checked_add(count.checked_mul(4).ok_or("recipient list overflow")?)
        .ok_or("recipient list overflow")?;
    if fields.len() < list_end + 4 {
        return Err("publish recipient list truncated".into());
    }
    let mut recipients = Vec::with_capacity(count);
    for index in 0..count {
        let start = 24 + index * 4;
        recipients.push(u32::from_be_bytes(
            fields[start..start + 4].try_into().unwrap(),
        ));
    }
    let payload_len =
        u32::from_be_bytes(fields[list_end..list_end + 4].try_into().unwrap()) as usize;
    if payload_len < 20 || payload_len > MAX_PAYLOAD_BYTES {
        return Err("publish payload length outside bound".into());
    }
    let payload_start = list_end + 4;
    if fields.len() != payload_start + payload_len {
        return Err("publish payload length mismatch".into());
    }
    Ok(PublishFrame {
        id,
        attempt,
        publisher,
        recipients,
        payload: fields[payload_start..].to_vec(),
    })
}

pub fn encode_ack(
    id: u64,
    attempt: u64,
    code: u8,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, String> {
    if code > ACK_UNKNOWN {
        return Err("ack code invalid".into());
    }
    let mut fields = Vec::with_capacity(17);
    fields.extend_from_slice(&id.to_be_bytes());
    fields.extend_from_slice(&attempt.to_be_bytes());
    fields.push(code);
    encode_frame(KIND_PUB_ACK, &fields, max_frame_bytes)
}

pub fn decode_ack(fields: &[u8]) -> Result<(u64, u64, u8), String> {
    if fields.len() != 17 {
        return Err("ack length invalid".into());
    }
    let id = u64::from_be_bytes(fields[0..8].try_into().unwrap());
    let attempt = u64::from_be_bytes(fields[8..16].try_into().unwrap());
    let code = fields[16];
    if code > ACK_UNKNOWN {
        return Err("ack code invalid".into());
    }
    Ok((id, attempt, code))
}

pub fn encode_deliver(frame: &DeliverFrame, max_frame_bytes: usize) -> Result<Vec<u8>, String> {
    if frame.payload.len() < 20 || frame.payload.len() > MAX_PAYLOAD_BYTES {
        return Err("deliver payload outside bound".into());
    }
    let mut fields = Vec::with_capacity(16 + frame.payload.len());
    fields.extend_from_slice(&frame.id.to_be_bytes());
    fields.extend_from_slice(&frame.publisher.to_be_bytes());
    fields.extend_from_slice(&(frame.payload.len() as u32).to_be_bytes());
    fields.extend_from_slice(&frame.payload);
    encode_frame(KIND_DELIVER, &fields, max_frame_bytes)
}

pub fn decode_deliver(fields: &[u8]) -> Result<DeliverFrame, String> {
    if fields.len() < 16 {
        return Err("deliver fields truncated".into());
    }
    let id = u64::from_be_bytes(fields[0..8].try_into().unwrap());
    let publisher = u32::from_be_bytes(fields[8..12].try_into().unwrap());
    let payload_len = u32::from_be_bytes(fields[12..16].try_into().unwrap()) as usize;
    if payload_len < 20 || payload_len > MAX_PAYLOAD_BYTES {
        return Err("deliver payload length outside bound".into());
    }
    if fields.len() != 16 + payload_len {
        return Err("deliver payload length mismatch".into());
    }
    Ok(DeliverFrame {
        id,
        publisher,
        payload: fields[16..].to_vec(),
    })
}

/// Unreliable QUIC DATAGRAM has its own explicit length delimiter and separate kind.
pub fn encode_datagram(
    kind: u8,
    fields: &[u8],
    max_datagram_bytes: usize,
) -> Result<Vec<u8>, String> {
    if kind != KIND_DATAGRAM_PUBLISH && kind != KIND_DATAGRAM_DELIVER {
        return Err("datagram kind invalid".into());
    }
    let body_len = 1usize
        .checked_add(fields.len())
        .ok_or("datagram length overflow")?;
    if body_len == 0 || body_len > max_datagram_bytes {
        return Err("datagram exceeds configured bound".into());
    }
    let total = 4usize
        .checked_add(body_len)
        .ok_or("datagram total overflow")?;
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&(body_len as u32).to_be_bytes());
    out.push(kind);
    out.extend_from_slice(fields);
    Ok(out)
}

pub fn decode_datagram(
    bytes: &[u8],
    max_datagram_bytes: usize,
) -> Result<(u8, Vec<u8>, bool), String> {
    if bytes.len() < 5 {
        return Err("datagram truncated".into());
    }
    let declared = u32::from_be_bytes(bytes[0..4].try_into().unwrap()) as usize;
    let declared_ok = declared == bytes.len() - 4;
    if declared == 0 || declared > max_datagram_bytes {
        return Err("datagram declared length outside bound".into());
    }
    let (kind, fields) = split_body(&bytes[4..], max_datagram_bytes)?;
    Ok((kind, fields.to_vec(), declared_ok))
}

pub fn encode_datagram_publish(
    frame: &PublishFrame,
    max_datagram_bytes: usize,
) -> Result<Vec<u8>, String> {
    if frame.recipients.len() > MAX_RECIPIENTS {
        return Err("datagram recipient list exceeds bound".into());
    }
    if frame.payload.len() < 20 || frame.payload.len() > MAX_PAYLOAD_BYTES {
        return Err("datagram payload outside bound".into());
    }
    let mut fields = Vec::new();
    fields.extend_from_slice(&frame.id.to_be_bytes());
    fields.extend_from_slice(&frame.attempt.to_be_bytes());
    fields.extend_from_slice(&frame.publisher.to_be_bytes());
    fields.extend_from_slice(&(frame.recipients.len() as u32).to_be_bytes());
    for recipient in &frame.recipients {
        fields.extend_from_slice(&recipient.to_be_bytes());
    }
    fields.extend_from_slice(&(frame.payload.len() as u32).to_be_bytes());
    fields.extend_from_slice(&frame.payload);
    encode_datagram(KIND_DATAGRAM_PUBLISH, &fields, max_datagram_bytes)
}

pub fn encode_datagram_deliver(
    frame: &DeliverFrame,
    max_datagram_bytes: usize,
) -> Result<Vec<u8>, String> {
    if frame.payload.len() < 20 || frame.payload.len() > MAX_PAYLOAD_BYTES {
        return Err("datagram deliver payload outside bound".into());
    }
    let mut fields = Vec::with_capacity(16 + frame.payload.len());
    fields.extend_from_slice(&frame.id.to_be_bytes());
    fields.extend_from_slice(&frame.publisher.to_be_bytes());
    fields.extend_from_slice(&(frame.payload.len() as u32).to_be_bytes());
    fields.extend_from_slice(&frame.payload);
    encode_datagram(KIND_DATAGRAM_DELIVER, &fields, max_datagram_bytes)
}

/// Validate causal stage ordering for one scheduled message attempt. Observable
/// send completion may be absent/unknown after failure, but cannot precede
/// invocation. Receipt timing is intentionally not validated here: a negative
/// signed E2E observation is retained by the oracle rather than clamped.
pub fn validate_stage_order(
    t0_ns: u64,
    t1_ns: u64,
    t2_invoke_ns: u64,
    t2_complete_ns: Option<u64>,
) -> Result<(), String> {
    if t1_ns < t0_ns {
        return Err("attempt precedes schedule".into());
    }
    if t2_invoke_ns < t1_ns {
        return Err("send invocation precedes attempt".into());
    }
    if let Some(complete) = t2_complete_ns
        && complete < t2_invoke_ns
    {
        return Err("send completion precedes invocation".into());
    }
    Ok(())
}

/// Signed E2E latency from observable logical send completion to complete payload
/// receipt. Negative values are valid observations and preserved.
pub fn signed_e2e_ns(t2_complete_ns: u64, adjusted_tr_ns: i128) -> i128 {
    adjusted_tr_ns - t2_complete_ns as i128
}

pub fn workload_config_and_plan(config: &M0dConfig) -> Result<crate::m0b::Plan, String> {
    let workload = crate::m0b::WorkloadConfig {
        seed: config.seed,
        messages: config.messages,
        recipients: config.recipients,
        payload_bytes: config.payload_bytes,
        rate: config.rate,
        interval_ns: config.interval_ns,
        first_t0_ns: config.first_t0_ns,
        publishers: config.publishers,
        max_generator_lateness_ns: config.max_generator_lateness_ns,
        max_delivery_latency_ns: config.max_delivery_latency_ns,
    };
    crate::m0b::plan(&workload)
}

pub fn payload_for(config: &M0dConfig, id: u64, publisher: usize) -> Vec<u8> {
    payload(config.seed, id, publisher, config.payload_bytes)
}

pub fn identity_of(bytes: &[u8]) -> Result<(u64, usize), String> {
    payload_identity(bytes)
}

pub fn digest_of(bytes: &[u8]) -> String {
    digest(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> M0dConfig {
        M0dConfig {
            run: "unit".into(),
            profile: "active".into(),
            mode: "workload".into(),
            transport: "tcp_tls13".into(),
            address_family: "ipv4".into(),
            seed: 42,
            messages: 2,
            recipients: 2,
            publishers: 1,
            payload_bytes: 64,
            rate: 10,
            interval_ns: 100_000_000,
            first_t0_ns: 50_000_000,
            idle_connections: 0,
            clients: 1,
            reconnect_attempts: 1,
            reconnect_backoff_ms: 0,
            max_generator_lateness_ns: 5_000_000,
            max_delivery_latency_ns: 100_000_000,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            queue_depth: 64,
            max_sessions: 128,
            max_inflight: 8,
            setup_concurrency: 16,
            quic_max_concurrent_bidi_streams: 4,
            quic_max_concurrent_uni_streams: 0,
            quic_receive_window: 1_048_576,
            quic_send_window: 1_048_576,
            quic_datagram_receive_buffer_bytes: 65_536,
            quic_datagram_send_buffer_bytes: 65_536,
            tcp_recv_buffer_bytes: 262_144,
            tcp_send_buffer_bytes: 262_144,
            handshake_timeout_ms: 5_000,
            io_timeout_ms: 10_000,
            drain_ms: 100,
            rebind_after_id: None,
        }
    }

    #[test]
    fn config_bounds_reject_unbounded() {
        let mut c = config();
        assert!(c.validate().is_ok());
        c.max_frame_bytes = HARD_MAX_FRAME_BYTES + 1;
        assert!(c.validate().is_err());
        let mut c = config();
        c.quic_receive_window = 0;
        assert!(c.validate().is_err());
        let mut c = config();
        c.queue_depth = 0;
        assert!(c.validate().is_err());
        let mut c = config();
        c.quic_datagram_send_buffer_bytes = MAX_DATAGRAM_BUFFER_BYTES + 1;
        assert!(c.validate().is_err());
    }

    #[test]
    fn frame_codec_roundtrips_and_rejects_bounds() {
        let p = payload_for(&config(), 7, 0);
        let frame = PublishFrame {
            id: 7,
            attempt: 0,
            publisher: 0,
            recipients: vec![0, 1],
            payload: p.clone(),
        };
        let bytes = encode_publish(&frame, DEFAULT_MAX_FRAME_BYTES).unwrap();
        let declared = u32::from_be_bytes(bytes[0..4].try_into().unwrap());
        let n = validate_frame_length(declared, DEFAULT_MAX_FRAME_BYTES).unwrap();
        assert_eq!(n, bytes.len() - 4);
        let (kind, body) = split_body(&bytes[4..], DEFAULT_MAX_FRAME_BYTES).unwrap();
        assert_eq!(kind, KIND_PUBLISH);
        assert_eq!(decode_publish(body).unwrap(), frame);
        assert!(encode_publish(&frame, 16).is_err());
        assert!(validate_frame_length(0, DEFAULT_MAX_FRAME_BYTES).is_err());

        let deliver = DeliverFrame {
            id: 7,
            publisher: 0,
            payload: p.clone(),
        };
        let bytes = encode_deliver(&deliver, DEFAULT_MAX_FRAME_BYTES).unwrap();
        let (kind, body) = split_body(&bytes[4..], DEFAULT_MAX_FRAME_BYTES).unwrap();
        assert_eq!(kind, KIND_DELIVER);
        assert_eq!(decode_deliver(body).unwrap(), deliver);
        assert!(decode_deliver(&body[..body.len() - 1]).is_err());

        let ping = encode_ping(0x1234, DEFAULT_MAX_FRAME_BYTES).unwrap();
        let (kind, body) = split_body(&ping[4..], DEFAULT_MAX_FRAME_BYTES).unwrap();
        assert_eq!(kind, KIND_PING);
        assert_eq!(decode_ping(body).unwrap(), 0x1234);
        let ack = encode_ack(7, 0, ACK_ADMITTED, DEFAULT_MAX_FRAME_BYTES).unwrap();
        let (kind, body) = split_body(&ack[4..], DEFAULT_MAX_FRAME_BYTES).unwrap();
        assert_eq!(kind, KIND_PUB_ACK);
        assert_eq!(decode_ack(body).unwrap(), (7, 0, ACK_ADMITTED));
        assert!(encode_ack(7, 0, 9, DEFAULT_MAX_FRAME_BYTES).is_err());
    }

    #[test]
    fn datagram_codec_has_own_length_delimiter_and_payload_identity() {
        let c = config();
        let p = payload_for(&c, 1, 0);
        let frame = PublishFrame {
            id: 1,
            attempt: 0,
            publisher: 0,
            recipients: vec![0],
            payload: p.clone(),
        };
        let bytes = encode_datagram_publish(&frame, 1200).unwrap();
        let (kind, fields, declared_ok) = decode_datagram(&bytes, 1200).unwrap();
        assert!(declared_ok);
        assert_eq!(kind, KIND_DATAGRAM_PUBLISH);
        let decoded = decode_publish(&fields).unwrap();
        assert_eq!(decoded, frame);
        assert_eq!(identity_of(&decoded.payload).unwrap(), (1, 0));

        let mut truncated = bytes.clone();
        truncated.pop();
        let (_, _, declared_ok) = decode_datagram(&truncated, 1200).unwrap();
        assert!(!declared_ok);
        assert!(encode_datagram(KIND_PUBLISH, &[], 1200).is_err());
        assert!(encode_datagram_publish(&frame, 16).is_err());

        let deliver = DeliverFrame {
            id: 1,
            publisher: 0,
            payload: p,
        };
        let bytes = encode_datagram_deliver(&deliver, 1200).unwrap();
        let (kind, fields, declared_ok) = decode_datagram(&bytes, 1200).unwrap();
        assert!(declared_ok);
        assert_eq!(kind, KIND_DATAGRAM_DELIVER);
        assert_eq!(decode_deliver(&fields).unwrap(), deliver);
    }

    #[test]
    fn stage_order_and_signed_negative_boundary() {
        assert!(validate_stage_order(10, 20, 30, Some(40)).is_ok());
        assert!(validate_stage_order(10, 20, 30, None).is_ok());
        assert!(validate_stage_order(10, 9, 30, Some(40)).is_err());
        assert!(validate_stage_order(10, 20, 19, Some(40)).is_err());
        assert!(validate_stage_order(10, 20, 30, Some(29)).is_err());
        // Receipt can precede observable send completion on the recorded clock.
        assert_eq!(signed_e2e_ns(100, 85), -15);
        assert_eq!(signed_e2e_ns(100, 130), 30);
    }

    #[test]
    fn events_keep_unknown_and_stages_distinct_in_json() {
        let ws = M0dEvent::WorkloadStart { at_local_ns: 0 };
        assert!(serde_json::to_value(&ws).unwrap()["event"] == "workload_start");
        let invocation = M0dEvent::SendInvocation {
            id: 1,
            attempt: 0,
            t2_invoke_ns: 10,
        };
        let completion = M0dEvent::SendCompletion {
            id: 1,
            attempt: 0,
            status: "failed".into(),
            t2_complete_ns: None,
            error: Some("write error".into()),
        };
        let outcome = M0dEvent::Outcome {
            id: 1,
            attempt: 0,
            outcome: PublishOutcome::Unknown,
            ta_ns: None,
            note: Some("no ack".into()),
        };
        let inv = serde_json::to_value(&invocation).unwrap();
        let comp = serde_json::to_value(&completion).unwrap();
        let out = serde_json::to_value(&outcome).unwrap();
        assert_eq!(inv["event"], "send_invocation");
        assert_eq!(inv["t2_invoke_ns"], 10);
        assert_eq!(comp["event"], "send_completion");
        assert!(comp.get("t2_complete_ns").is_some());
        assert!(comp["t2_complete_ns"].is_null());
        assert_eq!(out["outcome"], "unknown");
        assert!(out["ta_ns"].is_null());
        let parsed: M0dEvent = serde_json::from_value(comp).unwrap();
        assert!(matches!(parsed, M0dEvent::SendCompletion { .. }));
    }

    #[test]
    fn plan_reuse_matches_m0b_identity() {
        let c = config();
        let plan = workload_config_and_plan(&c).unwrap();
        assert_eq!(plan.messages.len(), 2);
        let p = payload_for(&c, plan.messages[0].id, plan.messages[0].publisher);
        assert_eq!(digest_of(&p), plan.messages[0].digest);
    }
}
