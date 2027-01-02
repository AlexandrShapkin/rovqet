//! Isolated M0.1d transport spike: TCP/TLS 1.3 and QUIC reliable streams plus
//! separately delimited unreliable QUIC datagrams. This binary is a testkit-only
//! experimental relay; it never binds a production listener.
#![forbid(unsafe_code)]

use bytes::Bytes;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{Connection, Endpoint, TransportConfig, VarInt};
use rovqet_testkit::journal::{JsonlLog, JsonlWriter};
use rovqet_testkit::m0b::PublishOutcome;
use rovqet_testkit::m0d::{
    ACK_ADMITTED, ACK_REJECTED, DeliverFrame, KIND_DATAGRAM_DELIVER, KIND_DATAGRAM_PUBLISH,
    KIND_DELIVER, KIND_PING, KIND_PONG, KIND_PUB_ACK, KIND_PUBLISH, KIND_SUBSCRIBE,
    KIND_SUBSCRIBE_ACK, M0D_SCHEMA_VERSION, M0dConfig, M0dEvent, PublishFrame, decode_ack,
    decode_datagram, decode_deliver, decode_ping, decode_publish, decode_subscribe,
    decode_subscribe_ack, digest_of, encode_ack, encode_datagram_deliver, encode_datagram_publish,
    encode_deliver, encode_ping, encode_pong, encode_publish, encode_subscribe,
    encode_subscribe_ack, identity_of, split_body, validate_frame_length,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{
    ClientConfig as RustlsClientConfig, RootCertStore, ServerConfig as RustlsServerConfig,
};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs;
use std::io::{BufReader, ErrorKind};
use std::net::{SocketAddr, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{Mutex, Semaphore, mpsc, oneshot, watch};
use tokio_rustls::{TlsAcceptor, TlsConnector};

const ALPN: &[u8] = b"rovqet-m0d/1";
const CONTROL_MAX: usize = 1024;
const CLOCK_SYNC_SAMPLES: usize = 5;

type BoxRead = Box<dyn AsyncRead + Unpin + Send>;
type BoxWrite = Box<dyn AsyncWrite + Unpin + Send>;

fn usage() -> String {
    "usage: m0d-transport <server|receiver|generator|reconnect|boundary> [--flag value ...]".into()
}

fn parse_flags(args: &[String]) -> Result<HashMap<String, String>, String> {
    let mut map = HashMap::new();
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

fn required<'a>(flags: &'a HashMap<String, String>, key: &str) -> Result<&'a str, String> {
    flags
        .get(key)
        .map(|v| v.as_str())
        .ok_or_else(|| format!("missing {key}"))
}

fn load_config(path: &str) -> Result<M0dConfig, String> {
    let data = fs::read_to_string(path).map_err(|e| format!("config read: {e}"))?;
    let cfg: M0dConfig = serde_json::from_str(&data).map_err(|e| format!("config parse: {e}"))?;
    cfg.validate()?;
    Ok(cfg)
}

fn now_ns(origin: Instant) -> u64 {
    origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

fn emit(writer: &JsonlWriter<M0dEvent>, event: &M0dEvent) -> Result<(), String> {
    writer.record(event)
}

fn write_ready(path: &str, value: &serde_json::Value) -> Result<(), String> {
    let data = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    let tmp = format!("{path}.{}.tmp", std::process::id());
    fs::write(&tmp, &data).map_err(|e| format!("ready write: {e}"))?;
    let file = fs::OpenOptions::new()
        .write(true)
        .open(&tmp)
        .map_err(|e| e.to_string())?;
    let _ = file.sync_all();
    drop(file);
    fs::rename(&tmp, path).map_err(|e| format!("ready rename: {e}"))
}

fn read_json(path: &str) -> Result<serde_json::Value, String> {
    let data = fs::read_to_string(path).map_err(|e| format!("read {path}: {e}"))?;
    serde_json::from_str(&data).map_err(|e| format!("parse {path}: {e}"))
}

fn proc_metrics() -> (Option<u64>, Option<u64>, Option<u64>, Option<u64>) {
    let mut user = None;
    let mut system = None;
    let mut starttime = None;
    if let Ok(stat) = fs::read_to_string("/proc/self/stat")
        && let Some(end) = stat.rfind(')')
    {
        let rest: Vec<&str> = stat[end + 1..].split_whitespace().collect();
        if rest.len() >= 20 {
            user = rest[11].parse::<u64>().ok();
            system = rest[12].parse::<u64>().ok();
            starttime = rest[19].parse::<u64>().ok();
        }
    }
    let mut max_rss_kb = None;
    if let Ok(status) = fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmHWM:") {
                max_rss_kb = rest
                    .split_whitespace()
                    .next()
                    .and_then(|v| v.parse::<u64>().ok());
            }
        }
    }
    (user, system, max_rss_kb, starttime)
}

fn cert_sha256(cert: &CertificateDer<'_>) -> String {
    let digest = Sha256::digest(cert.as_ref());
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for byte in digest {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 15) as usize] as char);
    }
    out
}

fn load_certs(path: &str) -> Result<Vec<CertificateDer<'static>>, String> {
    let data = fs::read(path).map_err(|e| format!("cert read {path}: {e}"))?;
    let mut reader = BufReader::new(&data[..]);
    rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("cert parse {path}: {e}"))
}

fn load_key(path: &str) -> Result<PrivateKeyDer<'static>, String> {
    let data = fs::read(path).map_err(|e| format!("key read {path}: {e}"))?;
    let mut reader = BufReader::new(&data[..]);
    rustls_pemfile::private_key(&mut reader)
        .map_err(|e| format!("key parse {path}: {e}"))?
        .ok_or_else(|| "private key missing".into())
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn tls_server_config(cert: &str, key: &str) -> Result<Arc<RustlsServerConfig>, String> {
    let certs = load_certs(cert)?;
    if certs.is_empty() {
        return Err("empty certificate chain".into());
    }
    let key = load_key(key)?;
    let mut cfg = RustlsServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| e.to_string())?;
    cfg.alpn_protocols = vec![ALPN.to_vec()];
    cfg.max_early_data_size = 0;
    Ok(Arc::new(cfg))
}

fn tls_client_config(ca: &str) -> Result<Arc<RustlsClientConfig>, String> {
    let mut roots = RootCertStore::empty();
    for cert in load_certs(ca)? {
        roots.add(cert).map_err(|e| e.to_string())?;
    }
    let mut cfg = RustlsClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    cfg.alpn_protocols = vec![ALPN.to_vec()];
    cfg.enable_early_data = false;
    Ok(Arc::new(cfg))
}

fn quic_transport(cfg: &M0dConfig) -> Result<Arc<TransportConfig>, String> {
    let mut transport = TransportConfig::default();
    transport.max_concurrent_bidi_streams(cfg.quic_max_concurrent_bidi_streams.into());
    transport.max_concurrent_uni_streams(cfg.quic_max_concurrent_uni_streams.into());
    transport.receive_window(VarInt::from_u64(cfg.quic_receive_window).map_err(|e| e.to_string())?);
    transport.send_window(cfg.quic_send_window);
    transport.datagram_receive_buffer_size(Some(cfg.quic_datagram_receive_buffer_bytes));
    transport.datagram_send_buffer_size(cfg.quic_datagram_send_buffer_bytes);
    let idle = quinn::IdleTimeout::try_from(Duration::from_millis(cfg.io_timeout_ms))
        .map_err(|e| e.to_string())?;
    transport.max_idle_timeout(Some(idle));
    Ok(Arc::new(transport))
}

fn quic_server_config(
    cfg: &M0dConfig,
    cert: &str,
    key: &str,
) -> Result<quinn::ServerConfig, String> {
    let rustls_cfg = tls_server_config(cert, key)?;
    let crypto = QuicServerConfig::try_from(rustls_cfg.as_ref().clone())
        .map_err(|e| format!("quic server crypto: {e}"))?;
    let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    server_config.transport_config(quic_transport(cfg)?);
    Ok(server_config)
}

fn quic_client_config(cfg: &M0dConfig, ca: &str) -> Result<quinn::ClientConfig, String> {
    let rustls_cfg = tls_client_config(ca)?;
    let crypto = QuicClientConfig::try_from(rustls_cfg.as_ref().clone())
        .map_err(|e| format!("quic client crypto: {e}"))?;
    let mut client_config = quinn::ClientConfig::new(Arc::new(crypto));
    client_config.transport_config(quic_transport(cfg)?);
    Ok(client_config)
}

async fn write_control(stream: &mut TcpStream, kind: u8, payload: &[u8]) -> Result<(), String> {
    if payload.len() > CONTROL_MAX {
        return Err("control payload too large".into());
    }
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(kind);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    stream.write_all(&frame).await.map_err(|e| e.to_string())?;
    stream.flush().await.map_err(|e| e.to_string())
}

async fn read_control(stream: &mut TcpStream) -> Result<(u8, Vec<u8>), String> {
    let mut header = [0u8; 5];
    stream
        .read_exact(&mut header)
        .await
        .map_err(|e| e.to_string())?;
    let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if len > CONTROL_MAX {
        return Err("control frame exceeds bound".into());
    }
    let mut payload = vec![0u8; len];
    stream
        .read_exact(&mut payload)
        .await
        .map_err(|e| e.to_string())?;
    Ok((header[0], payload))
}

async fn read_frame<R: AsyncRead + Unpin + ?Sized>(
    reader: &mut R,
    max_frame_bytes: usize,
) -> Result<Option<(u8, Vec<u8>)>, String> {
    let mut header = [0u8; 4];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::UnexpectedEof
                    | ErrorKind::ConnectionReset
                    | ErrorKind::BrokenPipe
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::NotConnected
            ) =>
        {
            return Ok(None);
        }
        Err(error) => return Err(format!("frame length read: {error}")),
    }
    let len = validate_frame_length(u32::from_be_bytes(header), max_frame_bytes)?;
    let mut body = vec![0u8; len];
    reader
        .read_exact(&mut body)
        .await
        .map_err(|e| format!("truncated frame: {e}"))?;
    let (kind, fields) = split_body(&body, max_frame_bytes)?;
    Ok(Some((kind, fields.to_vec())))
}

async fn write_frame<W: AsyncWrite + Unpin + ?Sized>(
    writer: &mut W,
    bytes: &[u8],
    timeout_ms: u64,
) -> Result<(), String> {
    let fut = async {
        writer
            .write_all(bytes)
            .await
            .map_err(|e| format!("frame write: {e}"))?;
        writer
            .flush()
            .await
            .map_err(|e| format!("frame flush: {e}"))
    };
    tokio::time::timeout(Duration::from_millis(timeout_ms), fut)
        .await
        .map_err(|_| "frame write timeout".to_string())?
}

#[allow(clippy::too_many_arguments)]
fn emit_session(
    writer: &JsonlWriter<M0dEvent>,
    _origin: Instant,
    session_id: u64,
    side: &str,
    cfg: &M0dConfig,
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
) -> Result<(), String> {
    emit(
        writer,
        &M0dEvent::Session {
            session_id,
            side: side.into(),
            transport: cfg.transport.clone(),
            address_family: cfg.address_family.clone(),
            remote_addr,
            local_port,
            connect_start_ns,
            handshake_start_ns,
            handshake_complete_ns,
            success,
            tls_version,
            alpn,
            server_name,
            peer_cert_sha256,
            failure_kind,
            attempt_index,
            client_id,
            recipient,
            idle,
        },
    )
}

struct ConnectedIo {
    read: Option<BoxRead>,
    write: Option<BoxWrite>,
    endpoint: Option<Endpoint>,
    connection: Option<Connection>,
}

#[allow(clippy::too_many_arguments)]
async fn connect_client(
    cfg: &M0dConfig,
    server_addr: SocketAddr,
    ca: &str,
    origin: Instant,
    writer: &JsonlWriter<M0dEvent>,
    session_id_base: &AtomicU64,
    client_id: Option<u32>,
    recipient: Option<u32>,
    attempt_index: Option<u64>,
    idle: bool,
    open_stream: bool,
) -> Result<ConnectedIo, String> {
    let session_id = session_id_base.fetch_add(1, Ordering::Relaxed);
    let connect_start = now_ns(origin);
    match cfg.transport.as_str() {
        "tcp_tls13" => {
            let socket = if server_addr.is_ipv4() {
                TcpSocket::new_v4().map_err(|e| e.to_string())?
            } else {
                TcpSocket::new_v6().map_err(|e| e.to_string())?
            };
            if cfg.tcp_recv_buffer_bytes > 0 {
                socket
                    .set_recv_buffer_size(cfg.tcp_recv_buffer_bytes as u32)
                    .map_err(|e| e.to_string())?;
            }
            if cfg.tcp_send_buffer_bytes > 0 {
                socket
                    .set_send_buffer_size(cfg.tcp_send_buffer_bytes as u32)
                    .map_err(|e| e.to_string())?;
            }
            let tcp = match tokio::time::timeout(
                Duration::from_millis(cfg.handshake_timeout_ms),
                socket.connect(server_addr),
            )
            .await
            {
                Ok(Ok(stream)) => stream,
                Ok(Err(error)) => {
                    emit_session(
                        writer,
                        origin,
                        session_id,
                        "client",
                        cfg,
                        server_addr.to_string(),
                        server_addr.port(),
                        connect_start,
                        connect_start,
                        None,
                        false,
                        None,
                        None,
                        Some("localhost".into()),
                        None,
                        Some(format!("tcp_connect: {error}")),
                        attempt_index,
                        client_id,
                        recipient,
                        Some(idle),
                    )?;
                    return Err(format!("tcp connect: {error}"));
                }
                Err(_) => {
                    emit_session(
                        writer,
                        origin,
                        session_id,
                        "client",
                        cfg,
                        server_addr.to_string(),
                        server_addr.port(),
                        connect_start,
                        connect_start,
                        None,
                        false,
                        None,
                        None,
                        Some("localhost".into()),
                        None,
                        Some("tcp_connect_timeout".into()),
                        attempt_index,
                        client_id,
                        recipient,
                        Some(idle),
                    )?;
                    return Err("tcp connect timeout".into());
                }
            };
            let _ = tcp.set_nodelay(true);
            let handshake_start = now_ns(origin);
            let connector = TlsConnector::from(tls_client_config(ca)?);
            let server_name = ServerName::try_from("localhost").map_err(|e| e.to_string())?;
            let tls = match tokio::time::timeout(
                Duration::from_millis(cfg.handshake_timeout_ms),
                connector.connect(server_name, tcp),
            )
            .await
            {
                Ok(Ok(stream)) => stream,
                Ok(Err(error)) => {
                    emit_session(
                        writer,
                        origin,
                        session_id,
                        "client",
                        cfg,
                        server_addr.to_string(),
                        server_addr.port(),
                        connect_start,
                        handshake_start,
                        None,
                        false,
                        None,
                        None,
                        Some("localhost".into()),
                        None,
                        Some(format!("tls_handshake: {error}")),
                        attempt_index,
                        client_id,
                        recipient,
                        Some(idle),
                    )?;
                    return Err(format!("tls handshake: {error}"));
                }
                Err(_) => {
                    emit_session(
                        writer,
                        origin,
                        session_id,
                        "client",
                        cfg,
                        server_addr.to_string(),
                        server_addr.port(),
                        connect_start,
                        handshake_start,
                        None,
                        false,
                        None,
                        None,
                        Some("localhost".into()),
                        None,
                        Some("tls_handshake_timeout".into()),
                        attempt_index,
                        client_id,
                        recipient,
                        Some(idle),
                    )?;
                    return Err("tls handshake timeout".into());
                }
            };
            let complete = now_ns(origin);
            let (_, conn) = tls.get_ref();
            let tls_version = conn.protocol_version().map(|v| format!("{v:?}"));
            let alpn = conn
                .alpn_protocol()
                .map(|p| String::from_utf8_lossy(p).to_string());
            let peer_cert = conn
                .peer_certificates()
                .and_then(|certs| certs.first())
                .map(cert_sha256);
            emit_session(
                writer,
                origin,
                session_id,
                "client",
                cfg,
                server_addr.to_string(),
                server_addr.port(),
                connect_start,
                handshake_start,
                Some(complete),
                true,
                tls_version,
                alpn,
                Some("localhost".into()),
                peer_cert,
                None,
                attempt_index,
                client_id,
                recipient,
                Some(idle),
            )?;
            let (r, w) = tokio::io::split(tls);
            Ok(ConnectedIo {
                read: Some(Box::new(r)),
                write: Some(Box::new(w)),
                endpoint: None,
                connection: None,
            })
        }
        "quic_stream" | "quic_datagram" => {
            let handshake_start = connect_start;
            let bind = if server_addr.is_ipv4() {
                "127.0.0.1:0"
            } else {
                "[::1]:0"
            };
            let mut endpoint =
                match Endpoint::client(bind.parse().map_err(|e| format!("bind parse: {e}"))?) {
                    Ok(endpoint) => endpoint,
                    Err(error) => {
                        emit_session(
                            writer,
                            origin,
                            session_id,
                            "client",
                            cfg,
                            server_addr.to_string(),
                            server_addr.port(),
                            connect_start,
                            handshake_start,
                            None,
                            false,
                            None,
                            None,
                            Some("localhost".into()),
                            None,
                            Some(format!("quic_endpoint: {error}")),
                            attempt_index,
                            client_id,
                            recipient,
                            Some(idle),
                        )?;
                        return Err(format!("quic endpoint: {error}"));
                    }
                };
            let client_config = quic_client_config(cfg, ca)?;
            endpoint.set_default_client_config(client_config);
            let connecting = match endpoint.connect(server_addr, "localhost") {
                Ok(connecting) => connecting,
                Err(error) => {
                    emit_session(
                        writer,
                        origin,
                        session_id,
                        "client",
                        cfg,
                        server_addr.to_string(),
                        server_addr.port(),
                        connect_start,
                        handshake_start,
                        None,
                        false,
                        None,
                        None,
                        Some("localhost".into()),
                        None,
                        Some(format!("quic_connect: {error}")),
                        attempt_index,
                        client_id,
                        recipient,
                        Some(idle),
                    )?;
                    return Err(format!("quic connect: {error}"));
                }
            };
            let connection = match tokio::time::timeout(
                Duration::from_millis(cfg.handshake_timeout_ms),
                connecting,
            )
            .await
            {
                Ok(Ok(connection)) => connection,
                Ok(Err(error)) => {
                    emit_session(
                        writer,
                        origin,
                        session_id,
                        "client",
                        cfg,
                        server_addr.to_string(),
                        server_addr.port(),
                        connect_start,
                        handshake_start,
                        None,
                        false,
                        None,
                        None,
                        Some("localhost".into()),
                        None,
                        Some(format!("quic_handshake: {error}")),
                        attempt_index,
                        client_id,
                        recipient,
                        Some(idle),
                    )?;
                    return Err(format!("quic handshake: {error}"));
                }
                Err(_) => {
                    emit_session(
                        writer,
                        origin,
                        session_id,
                        "client",
                        cfg,
                        server_addr.to_string(),
                        server_addr.port(),
                        connect_start,
                        handshake_start,
                        None,
                        false,
                        None,
                        None,
                        Some("localhost".into()),
                        None,
                        Some("quic_handshake_timeout".into()),
                        attempt_index,
                        client_id,
                        recipient,
                        Some(idle),
                    )?;
                    return Err("quic handshake timeout".into());
                }
            };
            let complete = now_ns(origin);
            let (alpn, server_name) = connection
                .handshake_data()
                .and_then(|data| data.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
                .map(|data| {
                    (
                        data.protocol
                            .map(|p| String::from_utf8_lossy(&p).to_string()),
                        data.server_name.clone(),
                    )
                })
                .unwrap_or((Some("rovqet-m0d/1".into()), Some("localhost".into())));
            emit_session(
                writer,
                origin,
                session_id,
                "client",
                cfg,
                connection.remote_address().to_string(),
                endpoint.local_addr().map(|a| a.port()).unwrap_or(0),
                connect_start,
                handshake_start,
                Some(complete),
                true,
                Some("TLSv1_3".into()),
                alpn,
                server_name,
                None,
                None,
                attempt_index,
                client_id,
                recipient,
                Some(idle),
            )?;
            if open_stream {
                let (send, recv) = match tokio::time::timeout(
                    Duration::from_millis(cfg.handshake_timeout_ms),
                    connection.open_bi(),
                )
                .await
                {
                    Ok(Ok(pair)) => pair,
                    Ok(Err(error)) => return Err(format!("quic open_bi: {error}")),
                    Err(_) => return Err("quic open_bi timeout".into()),
                };
                Ok(ConnectedIo {
                    read: Some(Box::new(recv)),
                    write: Some(Box::new(send)),
                    endpoint: Some(endpoint),
                    connection: Some(connection),
                })
            } else {
                Ok(ConnectedIo {
                    read: None,
                    write: None,
                    endpoint: Some(endpoint),
                    connection: Some(connection),
                })
            }
        }
        other => Err(format!("unsupported transport {other}")),
    }
}

struct ServerShared {
    cfg: M0dConfig,
    writer: JsonlWriter<M0dEvent>,
    origin: Instant,
    reliable_subs: Mutex<HashMap<u32, mpsc::Sender<Vec<u8>>>>,
    datagram_subs: Mutex<HashMap<u32, (Connection, u64)>>,
    sessions_started: AtomicU64,
    sessions_success: AtomicU64,
    active_sessions: AtomicU64,
    session_counter: AtomicU64,
}

struct SessionGuard {
    shared: Arc<ServerShared>,
}
impl SessionGuard {
    fn new(shared: Arc<ServerShared>) -> Self {
        shared.active_sessions.fetch_add(1, Ordering::Relaxed);
        shared.sessions_started.fetch_add(1, Ordering::Relaxed);
        shared.session_counter.fetch_add(1, Ordering::Relaxed);
        Self { shared }
    }
}
impl Drop for SessionGuard {
    fn drop(&mut self) {
        self.shared.active_sessions.fetch_sub(1, Ordering::Relaxed);
    }
}

fn session_guard_for_accept(shared: &Arc<ServerShared>) -> Option<SessionGuard> {
    if shared.active_sessions.load(Ordering::Relaxed) >= shared.cfg.max_sessions as u64 {
        None
    } else {
        Some(SessionGuard::new(shared.clone()))
    }
}

async fn handle_reliable_stream(
    shared: Arc<ServerShared>,
    mut reader: BoxRead,
    mut writer: BoxWrite,
    session_id: u64,
    initial_remote: Option<SocketAddr>,
    quic_conn: Option<Connection>,
    mut stop_rx: watch::Receiver<bool>,
) -> Result<(), String> {
    let mut last_remote = initial_remote;
    let mut subscribed: Option<u32> = None;
    loop {
        let received = tokio::select! {
            result = read_frame(&mut reader, shared.cfg.max_frame_bytes) => result,
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow() { return Ok(()); }
                continue;
            }
        };
        let Some((kind, fields)) = received? else {
            return Ok(());
        };
        if let Some(conn) = &quic_conn {
            let current = conn.remote_address();
            if let Some(old) = last_remote
                && old != current
            {
                emit(
                    &shared.writer,
                    &M0dEvent::PathMigration {
                        session_id,
                        old_remote_addr: old.to_string(),
                        new_remote_addr: current.to_string(),
                        at_local_ns: now_ns(shared.origin),
                    },
                )?;
            }
            last_remote = Some(current);
        }
        match kind {
            KIND_SUBSCRIBE => {
                if subscribed.is_some() {
                    emit(
                        &shared.writer,
                        &M0dEvent::IncompleteFrame {
                            recipient: None,
                            at_local_ns: now_ns(shared.origin),
                            reason: "duplicate subscribe".into(),
                            received_bytes: fields.len(),
                        },
                    )?;
                    return Err("duplicate subscribe".into());
                }
                let recipient = decode_subscribe(&fields)?;
                if shared.cfg.uses_datagrams() {
                    let conn = quic_conn
                        .as_ref()
                        .ok_or("datagram subscribe requires QUIC connection")?
                        .clone();
                    {
                        let mut map = shared.datagram_subs.lock().await;
                        map.insert(recipient, (conn, session_id));
                    }
                    emit(
                        &shared.writer,
                        &M0dEvent::Subscribed {
                            recipient,
                            transport: shared.cfg.transport.clone(),
                            at_local_ns: now_ns(shared.origin),
                        },
                    )?;
                    let ack = encode_subscribe_ack(recipient, shared.cfg.max_frame_bytes)?;
                    write_frame(&mut writer, &ack, shared.cfg.io_timeout_ms).await?;
                    let mut scratch = [0u8; 1];
                    loop {
                        tokio::select! {
                            read = reader.read(&mut scratch) => {
                                match read {
                                    Ok(0) | Err(_) => break,
                                    Ok(_) => break,
                                }
                            }
                            changed = stop_rx.changed() => {
                                if changed.is_err() || *stop_rx.borrow() { break; }
                            }
                        }
                    }
                    return Ok(());
                }
                let (tx, mut rx) = mpsc::channel::<Vec<u8>>(shared.cfg.queue_depth);
                let previous = {
                    let mut map = shared.reliable_subs.lock().await;
                    map.insert(recipient, tx)
                };
                if previous.is_some() {
                    emit(
                        &shared.writer,
                        &M0dEvent::Error {
                            message: format!("duplicate subscriber recipient {recipient}"),
                            at_local_ns: now_ns(shared.origin),
                        },
                    )?;
                }
                subscribed = Some(recipient);
                emit(
                    &shared.writer,
                    &M0dEvent::Subscribed {
                        recipient,
                        transport: shared.cfg.transport.clone(),
                        at_local_ns: now_ns(shared.origin),
                    },
                )?;
                let ack = encode_subscribe_ack(recipient, shared.cfg.max_frame_bytes)?;
                write_frame(&mut writer, &ack, shared.cfg.io_timeout_ms).await?;
                let mut scratch = [0u8; 1];
                loop {
                    tokio::select! {
                        queued = rx.recv() => {
                            match queued {
                                Some(bytes) => write_frame(&mut writer, &bytes, shared.cfg.io_timeout_ms).await?,
                                None => break,
                            }
                        }
                        read = reader.read(&mut scratch) => {
                            match read {
                                Ok(0) | Err(_) => break,
                                Ok(_) => {
                                    emit(&shared.writer, &M0dEvent::IncompleteFrame {
                                        recipient: Some(recipient as usize),
                                        at_local_ns: now_ns(shared.origin),
                                        reason: "unexpected client bytes on subscriber stream".into(),
                                        received_bytes: 1,
                                    })?;
                                    break;
                                }
                            }
                        }
                        changed = stop_rx.changed() => {
                            if changed.is_err() || *stop_rx.borrow() { break; }
                        }
                    }
                }
                if let Some(recipient) = subscribed {
                    let mut map = shared.reliable_subs.lock().await;
                    map.remove(&recipient);
                }
                return Ok(());
            }
            KIND_PUBLISH => {
                if shared.cfg.uses_datagrams() {
                    return Err("reliable PUBLISH not allowed in datagram mode".into());
                }
                let frame = decode_publish(&fields)?;
                let mut found_senders: Vec<mpsc::Sender<Vec<u8>>> = Vec::new();
                let mut missing_recipient: Option<u32> = None;
                {
                    let map = shared.reliable_subs.lock().await;
                    for recipient in &frame.recipients {
                        if let Some(sender) = map.get(recipient) {
                            found_senders.push(sender.clone());
                        } else {
                            missing_recipient = Some(*recipient);
                            break;
                        }
                    }
                }
                let mut admitted = missing_recipient.is_none();
                let mut rejection_note =
                    missing_recipient.map(|r| format!("missing_recipient:{r}"));
                let deliver_bytes = if admitted {
                    let deliver = DeliverFrame {
                        id: frame.id,
                        publisher: frame.publisher,
                        payload: frame.payload.clone(),
                    };
                    Some(encode_deliver(&deliver, shared.cfg.max_frame_bytes)?)
                } else {
                    None
                };
                if admitted {
                    let mut permits = Vec::with_capacity(found_senders.len());
                    for sender in &found_senders {
                        match sender.try_reserve() {
                            Ok(permit) => permits.push(permit),
                            Err(_) => {
                                admitted = false;
                                rejection_note = Some("queue_full".into());
                                break;
                            }
                        }
                    }
                    if admitted {
                        let bytes = deliver_bytes.unwrap();
                        for permit in permits {
                            permit.send(bytes.clone());
                        }
                    }
                }
                let outcome = if admitted {
                    PublishOutcome::Admitted
                } else {
                    PublishOutcome::Rejected
                };
                let at = now_ns(shared.origin);
                emit(
                    &shared.writer,
                    &M0dEvent::Admission {
                        id: frame.id,
                        attempt: frame.attempt,
                        outcome,
                        at_local_ns: at,
                        recipients: frame.recipients.len() as u32,
                        note: rejection_note.clone(),
                    },
                )?;
                let code = if admitted { ACK_ADMITTED } else { ACK_REJECTED };
                let ack = encode_ack(frame.id, frame.attempt, code, shared.cfg.max_frame_bytes)?;
                write_frame(&mut writer, &ack, shared.cfg.io_timeout_ms).await?;
            }
            KIND_PING => {
                let nonce = decode_ping(&fields)?;
                let pong = encode_pong(nonce, shared.cfg.max_frame_bytes)?;
                write_frame(&mut writer, &pong, shared.cfg.io_timeout_ms).await?;
            }
            other => {
                return Err(format!("unexpected stream frame kind {other}"));
            }
        }
    }
}

async fn handle_quic_datagram_loop(
    shared: Arc<ServerShared>,
    connection: Connection,
    session_id: u64,
    mut stop_rx: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            result = connection.read_datagram() => {
                let Ok(bytes) = result else { break; };
                let max_dgram = shared.cfg.max_frame_bytes;
                let parsed = decode_datagram(&bytes, max_dgram);
                let Ok((kind, fields, declared_ok)) = parsed else {
                    let _ = emit(&shared.writer, &M0dEvent::IncompleteFrame {
                        recipient: None,
                        at_local_ns: now_ns(shared.origin),
                        reason: "malformed datagram".into(),
                        received_bytes: bytes.len(),
                    });
                    continue;
                };
                if !declared_ok {
                    let _ = emit(&shared.writer, &M0dEvent::IncompleteFrame {
                        recipient: None,
                        at_local_ns: now_ns(shared.origin),
                        reason: "datagram declared length mismatch".into(),
                        received_bytes: bytes.len(),
                    });
                    continue;
                }
                if kind != KIND_DATAGRAM_PUBLISH {
                    continue;
                }
                let Ok(frame) = decode_publish(&fields) else {
                    let _ = emit(&shared.writer, &M0dEvent::IncompleteFrame {
                        recipient: None,
                        at_local_ns: now_ns(shared.origin),
                        reason: "malformed datagram publish".into(),
                        received_bytes: bytes.len(),
                    });
                    continue;
                };
                let deliver = DeliverFrame {
                    id: frame.id,
                    publisher: frame.publisher,
                    payload: frame.payload.clone(),
                };
                let Ok(deliver_bytes) = encode_datagram_deliver(&deliver, max_dgram) else {
                    continue;
                };
                let targets_by_recipient = {
                    let map = shared.datagram_subs.lock().await;
                    frame
                        .recipients
                        .iter()
                        .filter_map(|rid| map.get(rid).map(|(c, _)| (*rid, c.clone())))
                        .collect::<Vec<_>>()
                };
                for (rid, sub_conn) in targets_by_recipient {
                    match sub_conn.send_datagram(Bytes::from(deliver_bytes.clone())) {
                        Ok(()) => {}
                        Err(error) => {
                            let _ = emit(&shared.writer, &M0dEvent::DatagramDrop {
                                id: frame.id,
                                attempt: frame.attempt,
                                recipient: rid,
                                at_local_ns: now_ns(shared.origin),
                                reason: format!("{error:?}"),
                            });
                        }
                    }
                }
            }
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow() { break; }
            }
        }
    }
    let mut map = shared.datagram_subs.lock().await;
    map.retain(|_, (_, sid)| *sid != session_id);
}

async fn handle_quic_connection(
    shared: Arc<ServerShared>,
    connection: Connection,
    session_id: u64,
    mut stop_rx: watch::Receiver<bool>,
) {
    let remote = connection.remote_address();
    let mut dgram_task = None;
    if shared.cfg.uses_datagrams() {
        dgram_task = Some(tokio::spawn(handle_quic_datagram_loop(
            shared.clone(),
            connection.clone(),
            session_id,
            stop_rx.clone(),
        )));
    }
    loop {
        tokio::select! {
            accepted = connection.accept_bi() => {
                let Ok((send, recv)) = accepted else { break; };
                let shared2 = shared.clone();
                let mut stop2 = stop_rx.clone();
                let conn2 = connection.clone();
                let base_remote = remote;
                let _ = tokio::spawn(async move {
                    let reader: BoxRead = Box::new(recv);
                    let writer: BoxWrite = Box::new(send);
                    let result = handle_reliable_stream(
                        shared2.clone(),
                        reader,
                        writer,
                        session_id,
                        Some(base_remote),
                        Some(conn2),
                        stop2.clone(),
                    ).await;
                    if let Err(error) = result {
                        let _ = emit(&shared2.writer, &M0dEvent::Error {
                            message: format!("quic stream handler: {error}"),
                            at_local_ns: now_ns(shared2.origin),
                        });
                    }
                    let _ = &mut stop2;
                });
            }
            closed = connection.closed() => {
                let _ = closed;
                break;
            }
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow() { break; }
            }
        }
    }
    if let Some(task) = dgram_task {
        task.abort();
    }
    let mut map = shared.datagram_subs.lock().await;
    map.retain(|_, (_, sid)| *sid != session_id);
}

async fn handle_tls_connection(
    shared: Arc<ServerShared>,
    tls: tokio_rustls::server::TlsStream<TcpStream>,
    session_id: u64,
    stop_rx: watch::Receiver<bool>,
) {
    let (r, w) = tokio::io::split(tls);
    let reader: BoxRead = Box::new(r);
    let writer: BoxWrite = Box::new(w);
    let result = handle_reliable_stream(
        shared.clone(),
        reader,
        writer,
        session_id,
        None,
        None,
        stop_rx,
    )
    .await;
    if let Err(error) = result {
        let _ = emit(
            &shared.writer,
            &M0dEvent::Error {
                message: format!("tls stream handler: {error}"),
                at_local_ns: now_ns(shared.origin),
            },
        );
    }
}

async fn server_main(flags: &HashMap<String, String>) -> Result<(), String> {
    let cfg = load_config(required(flags, "--config")?)?;
    let journal_path = required(flags, "--journal")?;
    let ready_path = required(flags, "--ready")?;
    let bind: SocketAddr = required(flags, "--bind")?
        .parse()
        .map_err(|e| format!("bind parse: {e}"))?;
    let cert = required(flags, "--cert")?;
    let key = required(flags, "--key")?;
    let log = JsonlLog::<M0dEvent>::create(journal_path, 65_536)?;
    let writer = log.writer();
    let origin = Instant::now();
    emit(
        &writer,
        &M0dEvent::RunStart {
            run: cfg.run.clone(),
            role: "server".into(),
            transport: cfg.transport.clone(),
            address_family: cfg.address_family.clone(),
            mode: cfg.mode.clone(),
            profile: cfg.profile.clone(),
            data_class: "real".into(),
            schema: M0D_SCHEMA_VERSION,
            at_local_ns: now_ns(origin),
            config: cfg.clone(),
        },
    )?;
    let shared = Arc::new(ServerShared {
        cfg: cfg.clone(),
        writer: writer.clone(),
        origin,
        reliable_subs: Mutex::new(HashMap::new()),
        datagram_subs: Mutex::new(HashMap::new()),
        sessions_started: AtomicU64::new(0),
        sessions_success: AtomicU64::new(0),
        active_sessions: AtomicU64::new(0),
        session_counter: AtomicU64::new(1),
    });
    let control_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| format!("control bind: {e}"))?;
    let control_port = control_listener
        .local_addr()
        .map_err(|e| e.to_string())?
        .port();
    let (stop_tx, stop_rx) = watch::channel(false);
    let shared_control = shared.clone();
    tokio::spawn(async move {
        if let Ok((mut stream, _)) = control_listener.accept().await {
            let _ = stream.set_nodelay(true);
            if let Ok((kind, _)) = read_control(&mut stream).await
                && kind == b'S'
            {
                let _ = write_control(&mut stream, b'K', &[]).await;
            }
        }
        let _ = shared_control;
        let _ = stop_tx.send(true);
    });
    let result: Result<(), String> = match cfg.transport.as_str() {
        "tcp_tls13" => {
            let acceptor = TlsAcceptor::from(tls_server_config(cert, key)?);
            let listener = TcpListener::bind(bind)
                .await
                .map_err(|e| format!("tcp bind: {e}"))?;
            let local = listener.local_addr().map_err(|e| e.to_string())?;
            write_ready(
                ready_path,
                &serde_json::json!({
                    "addr": local.to_string(),
                    "control_port": control_port,
                    "pid": std::process::id(),
                    "transport": cfg.transport,
                }),
            )?;
            let mut stop_rx = stop_rx.clone();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((tcp, peer)) = accepted else { continue; };
                        let guard = session_guard_for_accept(&shared);
                        let Some(_guard) = guard else {
                            emit(&shared.writer, &M0dEvent::Error {
                                message: "max_sessions reject".into(),
                                at_local_ns: now_ns(shared.origin),
                            })?;
                            continue;
                        };
                        let session_id = shared.session_counter.fetch_add(1, Ordering::Relaxed);
                        let shared2 = shared.clone();
                        let acceptor2 = acceptor.clone();
                        let mut stop2 = stop_rx.clone();
                        let start = now_ns(origin);
                        let local_port = local.port();
                        let _ = tokio::spawn(async move {
                            let handshake_start = now_ns(shared2.origin);
                            let handshake = tokio::time::timeout(
                                Duration::from_millis(shared2.cfg.handshake_timeout_ms),
                                acceptor2.accept(tcp),
                            ).await;
                            match handshake {
                                Ok(Ok(tls)) => {
                                    let complete = now_ns(shared2.origin);
                                    let (_, conn) = tls.get_ref();
                                    let tls_version = conn.protocol_version().map(|v| format!("{v:?}"));
                                    let alpn = conn.alpn_protocol().map(|p| String::from_utf8_lossy(p).to_string());
                                    if emit_session(
                                        &shared2.writer, shared2.origin, session_id, "server",
                                        &shared2.cfg, peer.to_string(), local_port, start,
                                        handshake_start, Some(complete), true, tls_version, alpn,
                                        None, None, None, None, None, None, None,
                                    ).is_ok() {
                                        // Mark success via atomic counter update on guard drop not tracked;
                                        // sessions_success is incremented below in handler wrapper.
                                    }
                                    shared2.sessions_success.fetch_add(1, Ordering::Relaxed);
                                    handle_tls_connection(shared2.clone(), tls, session_id, stop2.clone()).await;
                                    drop(_guard);
                                    let _ = &mut stop2;
                                }
                                Ok(Err(error)) => {
                                    let _ = emit_session(
                                        &shared2.writer, shared2.origin, session_id, "server",
                                        &shared2.cfg, peer.to_string(), local_port, start,
                                        handshake_start, None, false, None, None, None, None,
                                        Some(format!("tls_handshake: {error}")), None, None, None, None,
                                    );
                                }
                                Err(_) => {
                                    let _ = emit_session(
                                        &shared2.writer, shared2.origin, session_id, "server",
                                        &shared2.cfg, peer.to_string(), local_port, start,
                                        handshake_start, None, false, None, None, None, None,
                                        Some("tls_handshake_timeout".into()), None, None, None, None,
                                    );
                                }
                            }
                            drop(stop2);
                        });
                    }
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() { break; }
                    }
                }
            }
            Ok(())
        }
        "quic_stream" | "quic_datagram" => {
            let server_config = quic_server_config(&cfg, cert, key)?;
            let endpoint =
                Endpoint::server(server_config, bind).map_err(|e| format!("quic bind: {e}"))?;
            let local = endpoint.local_addr().map_err(|e| e.to_string())?;
            write_ready(
                ready_path,
                &serde_json::json!({
                    "addr": local.to_string(),
                    "control_port": control_port,
                    "pid": std::process::id(),
                    "transport": cfg.transport,
                }),
            )?;
            let mut stop_rx = stop_rx.clone();
            loop {
                tokio::select! {
                    incoming = endpoint.accept() => {
                        let Some(incoming) = incoming else { break; };
                        let guard = session_guard_for_accept(&shared);
                        let Some(_guard) = guard else {
                            emit(&shared.writer, &M0dEvent::Error {
                                message: "max_sessions reject".into(),
                                at_local_ns: now_ns(shared.origin),
                            })?;
                            continue;
                        };
                        let session_id = shared.session_counter.fetch_add(1, Ordering::Relaxed);
                        let shared2 = shared.clone();
                        let mut stop2 = stop_rx.clone();
                        let start = now_ns(origin);
                        let local_port = local.port();
                        let connecting = match incoming.accept() {
                            Ok(connecting) => connecting,
                            Err(error) => {
                                emit_session(
                                    &shared2.writer, shared2.origin, session_id, "server",
                                    &shared2.cfg, "unknown".into(), local_port, start, start,
                                    None, false, None, None, None, None,
                                    Some(format!("quic_accept: {error}")), None, None, None, None,
                                )?;
                                continue;
                            }
                        };
                        let _ = tokio::spawn(async move {
                            let handshake_start = now_ns(shared2.origin);
                            let result = tokio::time::timeout(
                                Duration::from_millis(shared2.cfg.handshake_timeout_ms),
                                connecting,
                            ).await;
                            match result {
                                Ok(Ok(connection)) => {
                                    let complete = now_ns(shared2.origin);
                                    let remote = connection.remote_address();
                                    let (alpn, server_name) = connection
                                        .handshake_data()
                                        .and_then(|data| data.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
                                        .map(|data| (
                                            data.protocol.map(|p| String::from_utf8_lossy(&p).to_string()),
                                            data.server_name.clone(),
                                        ))
                                        .unwrap_or((Some("rovqet-m0d/1".into()), None));
                                    let _ = emit_session(
                                        &shared2.writer, shared2.origin, session_id, "server",
                                        &shared2.cfg, remote.to_string(), local_port,
                                        start, handshake_start, Some(complete), true,
                                        Some("TLSv1_3".into()), alpn, server_name, None, None,
                                        None, None, None, None,
                                    );
                                    shared2.sessions_success.fetch_add(1, Ordering::Relaxed);
                                    handle_quic_connection(shared2.clone(), connection, session_id, stop2.clone()).await;
                                    drop(_guard);
                                    let _ = &mut stop2;
                                }
                                Ok(Err(error)) => {
                                    let _ = emit_session(
                                        &shared2.writer, shared2.origin, session_id, "server",
                                        &shared2.cfg, "unknown".into(), local_port, start,
                                        handshake_start, None, false, None, None, None, None,
                                        Some(format!("quic_handshake: {error}")), None, None, None, None,
                                    );
                                }
                                Err(_) => {
                                    let _ = emit_session(
                                        &shared2.writer, shared2.origin, session_id, "server",
                                        &shared2.cfg, "unknown".into(), local_port, start,
                                        handshake_start, None, false, None, None, None, None,
                                        Some("quic_handshake_timeout".into()), None, None, None, None,
                                    );
                                }
                            }
                            drop(stop2);
                        });
                    }
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() { break; }
                    }
                }
            }
            Ok(())
        }
        other => Err(format!("unsupported transport {other}")),
    };
    let drain_deadline = Instant::now() + Duration::from_secs(2);
    while shared.active_sessions.load(Ordering::Relaxed) > 0 && Instant::now() < drain_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (cpu_u, cpu_s, max_rss, start_ticks) = proc_metrics();
    let _ = emit(
        &shared.writer,
        &M0dEvent::RunEnd {
            at_local_ns: now_ns(origin),
            frames_expected: None,
            frames_received: None,
            sessions_expected: None,
            sessions_established: Some(shared.sessions_success.load(Ordering::Relaxed)),
            note: Some(format!(
                "started={} active={}",
                shared.sessions_started.load(Ordering::Relaxed),
                shared.active_sessions.load(Ordering::Relaxed)
            )),
            cpu_user_ticks: cpu_u,
            cpu_system_ticks: cpu_s,
            max_rss_kb: max_rss,
            process_starttime_ticks: start_ticks,
        },
    );
    let finish = log.finish();
    result.and(finish)
}

async fn sync_clock(
    stream: &mut TcpStream,
    origin: Instant,
    phase: &str,
    writer: &JsonlWriter<M0dEvent>,
) -> Result<(), String> {
    stream.set_nodelay(true).ok();
    for _ in 0..CLOCK_SYNC_SAMPLES {
        let t_g_send = now_ns(origin);
        write_control(stream, b'P', &t_g_send.to_be_bytes()).await?;
        let (kind, payload) = read_control(stream).await?;
        let t_g_recv = now_ns(origin);
        if kind != b'Q' || payload.len() != 24 {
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
            .ok_or("negative clock sync rtt")?;
        let left = t_r_recv as i128 - t_g_send as i128;
        let right = t_r_send as i128 - t_g_recv as i128;
        let sum = left + right;
        let offset = if sum >= 0 { sum / 2 } else { -((-sum + 1) / 2) };
        let offset_ns = i64::try_from(offset).map_err(|_| "clock offset overflow")?;
        let max_error_ns = rtt / 2 + rtt % 2;
        emit(
            writer,
            &M0dEvent::ClockSync {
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

async fn receiver_control_main(
    listener: TcpListener,
    origin: Instant,
    stop_control: watch::Sender<bool>,
) {
    let mut stop_control = stop_control;
    loop {
        let Ok((mut stream, _)) = listener.accept().await else {
            break;
        };
        let _ = stream.set_nodelay(true);
        let origin = origin;
        let stop_tx = stop_control.clone();
        tokio::spawn(async move {
            loop {
                let Ok((kind, payload)) = read_control(&mut stream).await else {
                    break;
                };
                match kind {
                    b'P' => {
                        if payload.len() != 8 {
                            break;
                        }
                        let t_r_recv = now_ns(origin);
                        let t_r_send = now_ns(origin);
                        let mut pong = Vec::with_capacity(24);
                        pong.extend_from_slice(&payload);
                        pong.extend_from_slice(&t_r_recv.to_be_bytes());
                        pong.extend_from_slice(&t_r_send.to_be_bytes());
                        if write_control(&mut stream, b'Q', &pong).await.is_err() {
                            break;
                        }
                    }
                    b'S' => {
                        let _ = write_control(&mut stream, b'K', &[]).await;
                        let _ = stop_tx.send(true);
                        return;
                    }
                    _ => break,
                }
            }
        });
        if *stop_control.borrow() {
            break;
        }
        let _ = &mut stop_control;
    }
}

async fn receiver_main(flags: &HashMap<String, String>) -> Result<(), String> {
    let cfg = load_config(required(flags, "--config")?)?;
    let journal_path = required(flags, "--journal")?;
    let ready_path = required(flags, "--ready")?;
    let server_addr: SocketAddr = required(flags, "--server-addr")?
        .parse()
        .map_err(|e| format!("server addr parse: {e}"))?;
    let ca = required(flags, "--ca")?;
    let log = JsonlLog::<M0dEvent>::create(journal_path, 65_536)?;
    let writer = log.writer();
    let origin = Instant::now();
    emit(
        &writer,
        &M0dEvent::RunStart {
            run: cfg.run.clone(),
            role: "receiver".into(),
            transport: cfg.transport.clone(),
            address_family: cfg.address_family.clone(),
            mode: cfg.mode.clone(),
            profile: cfg.profile.clone(),
            data_class: "real".into(),
            schema: M0D_SCHEMA_VERSION,
            at_local_ns: now_ns(origin),
            config: cfg.clone(),
        },
    )?;
    let control_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| format!("receiver control bind: {e}"))?;
    let control_port = control_listener
        .local_addr()
        .map_err(|e| e.to_string())?
        .port();
    let (stop_control_tx, mut stop_control_rx) = watch::channel(false);
    let (stop_tasks_tx, stop_tasks_rx) = watch::channel(false);
    tokio::spawn(receiver_control_main(
        control_listener,
        origin,
        stop_control_tx,
    ));
    let sessions_expected = match cfg.mode.as_str() {
        "idle" => cfg.idle_connections,
        _ => cfg.recipients + cfg.idle_connections,
    };
    let session_ids = Arc::new(AtomicU64::new(1));
    let setup_sem = Arc::new(Semaphore::new(cfg.setup_concurrency));
    let frames_received = Arc::new(AtomicU64::new(0));
    let (setup_tx, mut setup_rx) = mpsc::channel::<Result<(), String>>(sessions_expected.max(1));
    let mut handles = Vec::new();
    let mut setup_jobs: Vec<(Option<u32>, bool, bool)> = Vec::new();
    for recipient in 0..cfg.recipients {
        setup_jobs.push((Some(recipient as u32), false, true));
    }
    for idle_index in 0..cfg.idle_connections {
        setup_jobs.push((None, true, false));
        let _ = idle_index;
    }
    for (recipient, idle, open_stream) in setup_jobs {
        let permit = setup_sem
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| e.to_string())?;
        let cfg = cfg.clone();
        let ca = ca.to_string();
        let writer2 = writer.clone();
        let setup_tx = setup_tx.clone();
        let stop_tasks = stop_tasks_rx.clone();
        let frames_received = frames_received.clone();
        let session_ids = session_ids.clone();
        let join = tokio::spawn(async move {
            let _permit = permit;
            let connected = connect_client(
                &cfg,
                server_addr,
                &ca,
                origin,
                &writer2,
                session_ids.as_ref(),
                None,
                recipient,
                None,
                idle,
                open_stream,
            )
            .await;
            let mut io = match connected {
                Ok(io) => io,
                Err(error) => {
                    let _ = setup_tx.send(Err(error.clone())).await;
                    return;
                }
            };
            if let Some(rid) = recipient {
                let Ok(mut write) = io.write.take().ok_or("missing write stream") else {
                    return;
                };
                let mut read = match io.read.take() {
                    Some(read) => read,
                    None => {
                        let _ = setup_tx.send(Err("missing read stream".into())).await;
                        return;
                    }
                };
                let subscribe = match encode_subscribe(rid, cfg.max_frame_bytes) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        let _ = setup_tx.send(Err(error)).await;
                        return;
                    }
                };
                if let Err(error) = write_frame(&mut write, &subscribe, cfg.io_timeout_ms).await {
                    let _ = setup_tx.send(Err(error)).await;
                    return;
                }
                let ack = match tokio::time::timeout(
                    Duration::from_millis(cfg.io_timeout_ms),
                    read_frame(&mut read, cfg.max_frame_bytes),
                )
                .await
                {
                    Ok(Ok(Some((KIND_SUBSCRIBE_ACK, fields)))) => {
                        let acked = decode_subscribe_ack(&fields);
                        match acked {
                            Ok(value) if value == rid => Ok(()),
                            Ok(other) => Err(format!("subscribe ack recipient {other} != {rid}")),
                            Err(error) => Err(error),
                        }
                    }
                    Ok(Ok(Some((kind, _)))) => Err(format!("unexpected subscribe reply {kind}")),
                    Ok(Ok(None)) => Err("subscribe EOF".into()),
                    Ok(Err(error)) => Err(error),
                    Err(_) => Err("subscribe ack timeout".into()),
                };
                if let Err(error) = ack {
                    let _ = setup_tx.send(Err(error)).await;
                    return;
                }
                let _ = emit(
                    &writer2,
                    &M0dEvent::Subscribed {
                        recipient: rid,
                        transport: cfg.transport.clone(),
                        at_local_ns: now_ns(origin),
                    },
                );
                drop(_permit);
                if setup_tx.send(Ok(())).await.is_err() {
                    return;
                }
                if cfg.uses_datagrams() {
                    let Some(connection) = io.connection.take() else {
                        let _ = emit(
                            &writer2,
                            &M0dEvent::Error {
                                message: "datagram reader missing connection".into(),
                                at_local_ns: now_ns(origin),
                            },
                        );
                        return;
                    };
                    let _keep_stream = (read, write, io.endpoint.take());
                    let mut stop = stop_tasks.clone();
                    loop {
                        tokio::select! {
                            result = connection.read_datagram() => {
                                let Ok(bytes) = result else {
                                    let _ = emit(&writer2, &M0dEvent::Error {
                                        message: "datagram receive closed".into(),
                                        at_local_ns: now_ns(origin),
                                    });
                                    break;
                                };
                                let parsed = decode_datagram(&bytes, cfg.max_frame_bytes);
                                let Ok((kind, fields, declared_ok)) = parsed else {
                                    let _ = emit(&writer2, &M0dEvent::IncompleteFrame {
                                        recipient: Some(rid as usize),
                                        at_local_ns: now_ns(origin),
                                        reason: "malformed deliver datagram".into(),
                                        received_bytes: bytes.len(),
                                    });
                                    continue;
                                };
                                if kind != KIND_DATAGRAM_DELIVER || !declared_ok {
                                    let _ = emit(&writer2, &M0dEvent::IncompleteFrame {
                                        recipient: Some(rid as usize),
                                        at_local_ns: now_ns(origin),
                                        reason: if kind != KIND_DATAGRAM_DELIVER {
                                            "unexpected datagram kind".into()
                                        } else {
                                            "datagram declared length mismatch".into()
                                        },
                                        received_bytes: bytes.len(),
                                    });
                                    continue;
                                }
                                let Ok(frame) = decode_deliver(&fields) else {
                                    let _ = emit(&writer2, &M0dEvent::IncompleteFrame {
                                        recipient: Some(rid as usize),
                                        at_local_ns: now_ns(origin),
                                        reason: "malformed deliver fields".into(),
                                        received_bytes: bytes.len(),
                                    });
                                    continue;
                                };
                                let tr = now_ns(origin);
                                let actual_digest = digest_of(&frame.payload);
                                let expected = rovqet_testkit::m0d::payload_for(
                                    &cfg, frame.id, frame.publisher as usize,
                                );
                                let expected_digest = digest_of(&expected);
                                let identity = identity_of(&frame.payload).ok();
                                let identity_ok = identity == Some((frame.id, frame.publisher as usize))
                                    && frame.payload.len() == cfg.payload_bytes
                                    && actual_digest == expected_digest;
                                frames_received.fetch_add(1, Ordering::Relaxed);
                                let _ = emit(&writer2, &M0dEvent::DatagramReceived {
                                    id: frame.id,
                                    publisher: Some(frame.publisher as usize),
                                    recipient: rid as usize,
                                    tr_local_ns: tr,
                                    digest: actual_digest,
                                    payload_bytes: frame.payload.len(),
                                    identity_ok,
                                    complete: true,
                                    declared_length_ok: true,
                                });
                            }
                            changed = stop.changed() => {
                                if changed.is_err() || *stop.borrow() { break; }
                            }
                        }
                    }
                } else {
                    let mut stop = stop_tasks.clone();
                    loop {
                        let received = tokio::select! {
                            result = read_frame(&mut read, cfg.max_frame_bytes) => result,
                            changed = stop.changed() => {
                                if changed.is_err() || *stop.borrow() { break; }
                                continue;
                            }
                        };
                        match received {
                            Ok(Some((KIND_DELIVER, fields))) => {
                                let Ok(frame) = decode_deliver(&fields) else {
                                    let _ = emit(
                                        &writer2,
                                        &M0dEvent::IncompleteFrame {
                                            recipient: Some(rid as usize),
                                            at_local_ns: now_ns(origin),
                                            reason: "malformed deliver fields".into(),
                                            received_bytes: fields.len(),
                                        },
                                    );
                                    continue;
                                };
                                let tr = now_ns(origin);
                                let actual_digest = digest_of(&frame.payload);
                                let expected = rovqet_testkit::m0d::payload_for(
                                    &cfg,
                                    frame.id,
                                    frame.publisher as usize,
                                );
                                let expected_digest = digest_of(&expected);
                                let identity = identity_of(&frame.payload).ok();
                                let identity_ok = identity
                                    == Some((frame.id, frame.publisher as usize))
                                    && frame.payload.len() == cfg.payload_bytes
                                    && actual_digest == expected_digest;
                                frames_received.fetch_add(1, Ordering::Relaxed);
                                let _ = emit(
                                    &writer2,
                                    &M0dEvent::Received {
                                        id: frame.id,
                                        publisher: Some(frame.publisher as usize),
                                        recipient: rid as usize,
                                        tr_local_ns: tr,
                                        digest: actual_digest,
                                        payload_bytes: frame.payload.len(),
                                        identity_ok,
                                        complete: true,
                                    },
                                );
                            }
                            Ok(Some((kind, _))) => {
                                let _ = emit(
                                    &writer2,
                                    &M0dEvent::IncompleteFrame {
                                        recipient: Some(rid as usize),
                                        at_local_ns: now_ns(origin),
                                        reason: format!("unexpected frame kind {kind}"),
                                        received_bytes: 0,
                                    },
                                );
                            }
                            Ok(None) => {
                                let _ = emit(
                                    &writer2,
                                    &M0dEvent::Error {
                                        message: "subscriber stream closed before stop".into(),
                                        at_local_ns: now_ns(origin),
                                    },
                                );
                                break;
                            }
                            Err(error) => {
                                let _ = emit(
                                    &writer2,
                                    &M0dEvent::IncompleteFrame {
                                        recipient: Some(rid as usize),
                                        at_local_ns: now_ns(origin),
                                        reason: error,
                                        received_bytes: 0,
                                    },
                                );
                                break;
                            }
                        }
                    }
                }
            } else {
                drop(_permit);
                let _ = setup_tx.send(Ok(())).await;
                let _keep = (
                    io.read.take(),
                    io.write.take(),
                    io.endpoint.take(),
                    io.connection.take(),
                );
                let mut stop = stop_tasks.clone();
                loop {
                    if stop.changed().await.is_err() || *stop.borrow() {
                        break;
                    }
                }
            }
        });
        handles.push(join);
    }
    drop(setup_tx);
    let mut sessions_established = 0usize;
    let mut setup_error: Option<String> = None;
    for _ in 0..sessions_expected {
        match setup_rx.recv().await {
            Some(Ok(())) => sessions_established += 1,
            Some(Err(error)) => {
                setup_error = Some(error);
                break;
            }
            None => {
                setup_error = Some("setup channel closed early".into());
                break;
            }
        }
    }
    if let Some(error) = setup_error {
        emit(
            &writer,
            &M0dEvent::Error {
                message: format!("setup failed: {error}"),
                at_local_ns: now_ns(origin),
            },
        )?;
        write_ready(
            ready_path,
            &serde_json::json!({"error": error, "control_port": control_port}),
        )?;
        for handle in handles {
            handle.abort();
        }
        let _ = log.finish();
        return Err(format!("setup failed: {error}"));
    }
    write_ready(
        ready_path,
        &serde_json::json!({
            "control_port": control_port,
            "session_port": control_port,
            "sessions_established": sessions_established,
            "subscribed": cfg.recipients,
            "idle_connections": cfg.idle_connections,
            "transport": cfg.transport,
            "pid": std::process::id(),
        }),
    )?;
    let _ = stop_control_rx.changed().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let _ = stop_tasks_tx.send(true);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (cpu_u, cpu_s, max_rss, start_ticks) = proc_metrics();
    emit(
        &writer,
        &M0dEvent::RunEnd {
            at_local_ns: now_ns(origin),
            frames_expected: if cfg.uses_datagrams() || cfg.mode != "workload" {
                None
            } else {
                Some((cfg.messages * cfg.recipients) as u64)
            },
            frames_received: Some(frames_received.load(Ordering::Relaxed)),
            sessions_expected: Some(sessions_expected as u64),
            sessions_established: Some(sessions_established as u64),
            note: Some(format!("subscribed={}", cfg.recipients)),
            cpu_user_ticks: cpu_u,
            cpu_system_ticks: cpu_s,
            max_rss_kb: max_rss,
            process_starttime_ticks: start_ticks,
        },
    )?;
    drop(handles);
    log.finish()
}

async fn publisher_ack_reader(
    mut reader: BoxRead,
    writer: JsonlWriter<M0dEvent>,
    origin: Instant,
    pending: Arc<Mutex<HashMap<(u64, u64), oneshot::Sender<(PublishOutcome, u64)>>>>,
    max_frame_bytes: usize,
) {
    loop {
        match read_frame(&mut reader, max_frame_bytes).await {
            Ok(Some((KIND_PUB_ACK, fields))) => {
                let Ok((id, attempt, code)) = decode_ack(&fields) else {
                    let _ = emit(
                        &writer,
                        &M0dEvent::Error {
                            message: "invalid publication ack".into(),
                            at_local_ns: now_ns(origin),
                        },
                    );
                    break;
                };
                let outcome = match code {
                    ACK_ADMITTED => PublishOutcome::Admitted,
                    ACK_REJECTED => PublishOutcome::Rejected,
                    _ => PublishOutcome::Unknown,
                };
                let ta = now_ns(origin);
                let sender = {
                    let mut map = pending.lock().await;
                    map.remove(&(id, attempt))
                };
                if let Some(sender) = sender {
                    let _ = sender.send((outcome, ta));
                }
            }
            Ok(Some((kind, _))) => {
                let _ = emit(
                    &writer,
                    &M0dEvent::Error {
                        message: format!("unexpected publisher reply kind {kind}"),
                        at_local_ns: now_ns(origin),
                    },
                );
            }
            Ok(None) => {
                let mut map = pending.lock().await;
                map.clear();
                break;
            }
            Err(error) => {
                let _ = emit(
                    &writer,
                    &M0dEvent::Error {
                        message: format!("publisher ack reader: {error}"),
                        at_local_ns: now_ns(origin),
                    },
                );
                let mut map = pending.lock().await;
                map.clear();
                break;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn publisher_reliable_task(
    cfg: M0dConfig,
    publisher: usize,
    messages: Vec<rovqet_testkit::m0b::PlannedMessage>,
    mut io: ConnectedIo,
    origin: Instant,
    work_start_ns: u64,
    writer: JsonlWriter<M0dEvent>,
) -> Result<(), String> {
    let mut writer_io = io.write.take().ok_or("missing publisher write stream")?;
    let reader_io = io.read.take().ok_or("missing publisher read stream")?;
    let pending: Arc<Mutex<HashMap<(u64, u64), oneshot::Sender<(PublishOutcome, u64)>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let pending_reader = pending.clone();
    let writer_reader = writer.clone();
    let max_frame = cfg.max_frame_bytes;
    let ack_handle = tokio::spawn(publisher_ack_reader(
        reader_io,
        writer_reader,
        origin,
        pending_reader,
        max_frame,
    ));
    let semaphore = Arc::new(Semaphore::new(cfg.max_inflight));
    let mut waiters = Vec::new();
    let mut rebind_done = cfg.rebind_after_id.is_none();
    for message in messages {
        let target = origin + Duration::from_nanos(work_start_ns + message.t0_ns);
        let now = Instant::now();
        if target > now {
            tokio::time::sleep(target - now).await;
        }
        let t1 = now_ns(origin);
        emit(
            &writer,
            &M0dEvent::Attempted {
                id: message.id,
                attempt: 0,
                t1_ns: t1,
            },
        )?;
        let permit = semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| e.to_string())?;
        let t2_invoke = now_ns(origin);
        emit(
            &writer,
            &M0dEvent::SendInvocation {
                id: message.id,
                attempt: 0,
                t2_invoke_ns: t2_invoke,
            },
        )?;
        let frame = PublishFrame {
            id: message.id,
            attempt: 0,
            publisher: publisher as u32,
            recipients: message.recipients.iter().map(|r| *r as u32).collect(),
            payload: rovqet_testkit::m0d::payload_for(&cfg, message.id, publisher),
        };
        let encoded = match encode_publish(&frame, cfg.max_frame_bytes) {
            Ok(bytes) => bytes,
            Err(error) => {
                emit(
                    &writer,
                    &M0dEvent::SendCompletion {
                        id: message.id,
                        attempt: 0,
                        status: "failed".into(),
                        t2_complete_ns: None,
                        error: Some(error.clone()),
                    },
                )?;
                emit(
                    &writer,
                    &M0dEvent::Outcome {
                        id: message.id,
                        attempt: 0,
                        outcome: PublishOutcome::Unknown,
                        ta_ns: None,
                        note: Some(format!("send_completion_failed: {error}")),
                    },
                )?;
                drop(permit);
                continue;
            }
        };
        let (tx, rx) = oneshot::channel();
        {
            let mut map = pending.lock().await;
            map.insert((message.id, 0), tx);
        }
        match write_frame(&mut writer_io, &encoded, cfg.io_timeout_ms).await {
            Ok(()) => {
                let complete = now_ns(origin);
                emit(
                    &writer,
                    &M0dEvent::SendCompletion {
                        id: message.id,
                        attempt: 0,
                        status: "completed".into(),
                        t2_complete_ns: Some(complete),
                        error: None,
                    },
                )?;
            }
            Err(error) => {
                let sender = {
                    let mut map = pending.lock().await;
                    map.remove(&(message.id, 0))
                };
                drop(sender);
                emit(
                    &writer,
                    &M0dEvent::SendCompletion {
                        id: message.id,
                        attempt: 0,
                        status: "failed".into(),
                        t2_complete_ns: None,
                        error: Some(error.clone()),
                    },
                )?;
                emit(
                    &writer,
                    &M0dEvent::Outcome {
                        id: message.id,
                        attempt: 0,
                        outcome: PublishOutcome::Unknown,
                        ta_ns: None,
                        note: Some(format!("send_failed: {error}")),
                    },
                )?;
                drop(permit);
                continue;
            }
        }
        if !rebind_done && cfg.transport == "quic_stream" && cfg.rebind_after_id == Some(message.id)
        {
            if let Some(endpoint) = io.endpoint.as_ref() {
                let old = endpoint
                    .local_addr()
                    .map_err(|e| format!("endpoint local addr: {e}"))?
                    .to_string();
                let bind = if cfg.address_family == "ipv4" {
                    "127.0.0.1:0"
                } else {
                    "[::1]:0"
                };
                let socket = UdpSocket::bind(bind).map_err(|e| format!("rebind bind: {e}"))?;
                socket
                    .set_nonblocking(true)
                    .map_err(|e| format!("rebind nonblocking: {e}"))?;
                endpoint
                    .rebind(socket)
                    .map_err(|e| format!("quic rebind: {e}"))?;
                let new = endpoint
                    .local_addr()
                    .map_err(|e| format!("endpoint new local addr: {e}"))?
                    .to_string();
                emit(
                    &writer,
                    &M0dEvent::MobilityRebind {
                        id: message.id,
                        old_local_addr: old,
                        new_local_addr: new,
                        at_local_ns: now_ns(origin),
                    },
                )?;
                rebind_done = true;
            }
        }
        let writer_wait = writer.clone();
        let cfg_wait = cfg.clone();
        let id = message.id;
        let waiter = tokio::spawn(async move {
            let _outcome =
                match tokio::time::timeout(Duration::from_millis(cfg_wait.io_timeout_ms), rx).await
                {
                    Ok(Ok((outcome, ta))) => {
                        let _ = emit(
                            &writer_wait,
                            &M0dEvent::Outcome {
                                id,
                                attempt: 0,
                                outcome,
                                ta_ns: Some(ta),
                                note: None,
                            },
                        );
                    }
                    _ => {
                        let _ = emit(
                            &writer_wait,
                            &M0dEvent::Outcome {
                                id,
                                attempt: 0,
                                outcome: PublishOutcome::Unknown,
                                ta_ns: None,
                                note: Some("ack_timeout_or_channel_closed".into()),
                            },
                        );
                    }
                };
            drop(permit);
        });
        waiters.push(waiter);
    }
    for waiter in waiters {
        let _ = waiter.await;
    }
    ack_handle.abort();
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn publisher_datagram_task(
    cfg: M0dConfig,
    publisher: usize,
    messages: Vec<rovqet_testkit::m0b::PlannedMessage>,
    io: ConnectedIo,
    origin: Instant,
    work_start_ns: u64,
    writer: JsonlWriter<M0dEvent>,
) -> Result<(), String> {
    let connection = io.connection.ok_or("missing datagram connection")?;
    let _endpoint = io.endpoint;
    for message in messages {
        let target = origin + Duration::from_nanos(work_start_ns + message.t0_ns);
        let now = Instant::now();
        if target > now {
            tokio::time::sleep(target - now).await;
        }
        emit(
            &writer,
            &M0dEvent::Attempted {
                id: message.id,
                attempt: 0,
                t1_ns: now_ns(origin),
            },
        )?;
        let t2_invoke = now_ns(origin);
        emit(
            &writer,
            &M0dEvent::SendInvocation {
                id: message.id,
                attempt: 0,
                t2_invoke_ns: t2_invoke,
            },
        )?;
        let frame = PublishFrame {
            id: message.id,
            attempt: 0,
            publisher: publisher as u32,
            recipients: message.recipients.iter().map(|r| *r as u32).collect(),
            payload: rovqet_testkit::m0d::payload_for(&cfg, message.id, publisher),
        };
        let encoded = match encode_datagram_publish(&frame, cfg.max_frame_bytes) {
            Ok(bytes) => bytes,
            Err(error) => {
                emit(
                    &writer,
                    &M0dEvent::SendCompletion {
                        id: message.id,
                        attempt: 0,
                        status: "failed".into(),
                        t2_complete_ns: None,
                        error: Some(error),
                    },
                )?;
                emit(
                    &writer,
                    &M0dEvent::Outcome {
                        id: message.id,
                        attempt: 0,
                        outcome: PublishOutcome::Unknown,
                        ta_ns: None,
                        note: Some("unreliable_datagram_no_ack".into()),
                    },
                )?;
                continue;
            }
        };
        match connection.send_datagram(Bytes::from(encoded)) {
            Ok(()) => {
                emit(
                    &writer,
                    &M0dEvent::SendCompletion {
                        id: message.id,
                        attempt: 0,
                        status: "completed".into(),
                        t2_complete_ns: Some(now_ns(origin)),
                        error: None,
                    },
                )?;
                emit(
                    &writer,
                    &M0dEvent::Outcome {
                        id: message.id,
                        attempt: 0,
                        outcome: PublishOutcome::Unknown,
                        ta_ns: None,
                        note: Some("unreliable_datagram_no_ack".into()),
                    },
                )?;
            }
            Err(error) => {
                emit(
                    &writer,
                    &M0dEvent::SendCompletion {
                        id: message.id,
                        attempt: 0,
                        status: "failed".into(),
                        t2_complete_ns: None,
                        error: Some(format!("{error:?}")),
                    },
                )?;
                emit(
                    &writer,
                    &M0dEvent::Outcome {
                        id: message.id,
                        attempt: 0,
                        outcome: PublishOutcome::Unknown,
                        ta_ns: None,
                        note: Some(format!("datagram_send_failed: {error:?}")),
                    },
                )?;
            }
        }
    }
    tokio::time::sleep(Duration::from_millis(cfg.drain_ms)).await;
    Ok(())
}

async fn sync_with_receiver(
    receiver_ready_path: &str,
    origin: Instant,
    writer: &JsonlWriter<M0dEvent>,
    phase: &str,
) -> Result<(), String> {
    let ready = read_json(receiver_ready_path)?;
    let port = ready["control_port"]
        .as_u64()
        .ok_or("receiver ready missing control_port")? as u16;
    let mut control = TcpStream::connect(("127.0.0.1", port))
        .await
        .map_err(|e| format!("receiver control connect: {e}"))?;
    control.set_nodelay(true).ok();
    sync_clock(&mut control, origin, phase, writer).await
}

async fn connect_publishers(
    cfg: &M0dConfig,
    server_addr: SocketAddr,
    ca: &str,
    origin: Instant,
    writer: &JsonlWriter<M0dEvent>,
    open_stream: bool,
) -> Result<Vec<ConnectedIo>, String> {
    let session_ids = Arc::new(AtomicU64::new(1));
    let sem = Arc::new(Semaphore::new(cfg.setup_concurrency));
    let mut handles = Vec::new();
    for publisher in 0..cfg.publishers {
        let permit = sem
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| e.to_string())?;
        let cfg = cfg.clone();
        let ca = ca.to_string();
        let writer = writer.clone();
        let session_ids = session_ids.clone();
        let handle = tokio::spawn(async move {
            let _permit = permit;
            connect_client(
                &cfg,
                server_addr,
                &ca,
                origin,
                &writer,
                session_ids.as_ref(),
                Some(publisher as u32),
                None,
                None,
                false,
                open_stream,
            )
            .await
        });
        handles.push(handle);
    }
    let mut connections = Vec::new();
    for handle in handles {
        match handle.await {
            Ok(Ok(io)) => connections.push(io),
            Ok(Err(error)) => return Err(error),
            Err(_) => return Err("publisher setup task panicked".into()),
        }
    }
    Ok(connections)
}

async fn generator_main(flags: &HashMap<String, String>) -> Result<(), String> {
    let cfg = load_config(required(flags, "--config")?)?;
    let journal_path = required(flags, "--journal")?;
    let server_addr: SocketAddr = required(flags, "--server-addr")?
        .parse()
        .map_err(|e| format!("server addr parse: {e}"))?;
    let receiver_ready = required(flags, "--receiver-ready")?;
    let ca = required(flags, "--ca")?;
    let log = JsonlLog::<M0dEvent>::create(journal_path, 65_536)?;
    let writer = log.writer();
    let origin = Instant::now();
    emit(
        &writer,
        &M0dEvent::RunStart {
            run: cfg.run.clone(),
            role: "generator".into(),
            transport: cfg.transport.clone(),
            address_family: cfg.address_family.clone(),
            mode: cfg.mode.clone(),
            profile: cfg.profile.clone(),
            data_class: "real".into(),
            schema: M0D_SCHEMA_VERSION,
            at_local_ns: now_ns(origin),
            config: cfg.clone(),
        },
    )?;
    let ready = read_json(receiver_ready)?;
    if ready.get("error").is_some() {
        return Err("receiver setup error".into());
    }
    let plan = rovqet_testkit::m0d::workload_config_and_plan(&cfg)?;
    let all_messages = plan.messages.clone();
    let mut by_publisher: Vec<Vec<rovqet_testkit::m0b::PlannedMessage>> =
        vec![Vec::new(); cfg.publishers];
    for message in plan.messages {
        if message.publisher >= cfg.publishers {
            return Err("plan publisher out of range".into());
        }
        by_publisher[message.publisher].push(message);
    }
    if cfg.uses_datagrams() {
        let connections = connect_publishers(&cfg, server_addr, ca, origin, &writer, false).await?;
        sync_with_receiver(receiver_ready, origin, &writer, "before").await?;
        let work_start_ns = now_ns(origin);
        emit(
            &writer,
            &M0dEvent::WorkloadStart {
                at_local_ns: work_start_ns,
            },
        )?;
        for message in &all_messages {
            emit(
                &writer,
                &M0dEvent::Scheduled {
                    id: message.id,
                    publisher: message.publisher,
                    recipients: message.recipients.clone(),
                    digest: message.digest.clone(),
                    payload_bytes: message.payload_bytes,
                    t0_ns: message.t0_ns,
                },
            )?;
        }
        let mut handles = Vec::new();
        for (publisher, io) in connections.into_iter().enumerate() {
            let cfg = cfg.clone();
            let writer = writer.clone();
            let messages = by_publisher[publisher].clone();
            handles.push(tokio::spawn(async move {
                publisher_datagram_task(cfg, publisher, messages, io, origin, work_start_ns, writer)
                    .await
            }));
        }
        let mut first_error = None;
        for handle in handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    first_error.get_or_insert(error);
                }
                Err(_) => {
                    first_error.get_or_insert("publisher task panicked".into());
                }
            };
        }
        sync_with_receiver(receiver_ready, origin, &writer, "after").await?;
        let (cpu_u, cpu_s, max_rss, start_ticks) = proc_metrics();
        emit(
            &writer,
            &M0dEvent::RunEnd {
                at_local_ns: now_ns(origin),
                frames_expected: None,
                frames_received: None,
                sessions_expected: Some(cfg.publishers as u64),
                sessions_established: Some(cfg.publishers as u64),
                note: Some("unreliable_datagram_publication_outcome_unknown".into()),
                cpu_user_ticks: cpu_u,
                cpu_system_ticks: cpu_s,
                max_rss_kb: max_rss,
                process_starttime_ticks: start_ticks,
            },
        )?;
        let finish = log.finish();
        if let Some(error) = first_error {
            let _ = finish;
            return Err(error);
        }
        return finish;
    }
    let mut connections = connect_publishers(&cfg, server_addr, ca, origin, &writer, true).await?;
    sync_with_receiver(receiver_ready, origin, &writer, "before").await?;
    let work_start_ns = now_ns(origin);
    emit(
        &writer,
        &M0dEvent::WorkloadStart {
            at_local_ns: work_start_ns,
        },
    )?;
    for message in &all_messages {
        emit(
            &writer,
            &M0dEvent::Scheduled {
                id: message.id,
                publisher: message.publisher,
                recipients: message.recipients.clone(),
                digest: message.digest.clone(),
                payload_bytes: message.payload_bytes,
                t0_ns: message.t0_ns,
            },
        )?;
    }
    let mut handles = Vec::new();
    for (publisher, io) in connections.drain(..).enumerate() {
        let cfg = cfg.clone();
        let writer = writer.clone();
        let messages = by_publisher[publisher].clone();
        handles.push(tokio::spawn(async move {
            publisher_reliable_task(cfg, publisher, messages, io, origin, work_start_ns, writer)
                .await
        }));
    }
    let mut first_error = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                first_error.get_or_insert(error);
            }
            Err(_) => {
                first_error.get_or_insert("publisher task panicked".into());
            }
        };
    }
    sync_with_receiver(receiver_ready, origin, &writer, "after").await?;
    tokio::time::sleep(Duration::from_millis(cfg.drain_ms)).await;
    let (cpu_u, cpu_s, max_rss, start_ticks) = proc_metrics();
    emit(
        &writer,
        &M0dEvent::RunEnd {
            at_local_ns: now_ns(origin),
            frames_expected: Some(cfg.messages as u64),
            frames_received: None,
            sessions_expected: Some(cfg.publishers as u64),
            sessions_established: Some(cfg.publishers as u64),
            note: None,
            cpu_user_ticks: cpu_u,
            cpu_system_ticks: cpu_s,
            max_rss_kb: max_rss,
            process_starttime_ticks: start_ticks,
        },
    )?;
    let finish = log.finish();
    if let Some(error) = first_error {
        let _ = finish;
        return Err(error);
    }
    finish
}

async fn reconnect_main(flags: &HashMap<String, String>) -> Result<(), String> {
    let cfg = load_config(required(flags, "--config")?)?;
    let journal_path = required(flags, "--journal")?;
    let server_addr: SocketAddr = required(flags, "--server-addr")?
        .parse()
        .map_err(|e| format!("server addr parse: {e}"))?;
    let ca = required(flags, "--ca")?;
    let log = JsonlLog::<M0dEvent>::create(journal_path, 65_536)?;
    let writer = log.writer();
    let origin = Instant::now();
    emit(
        &writer,
        &M0dEvent::RunStart {
            run: cfg.run.clone(),
            role: "reconnect".into(),
            transport: cfg.transport.clone(),
            address_family: cfg.address_family.clone(),
            mode: cfg.mode.clone(),
            profile: cfg.profile.clone(),
            data_class: "real".into(),
            schema: M0D_SCHEMA_VERSION,
            at_local_ns: now_ns(origin),
            config: cfg.clone(),
        },
    )?;
    let session_ids = Arc::new(AtomicU64::new(1));
    let sem = Arc::new(Semaphore::new(cfg.setup_concurrency));
    let mut handles = Vec::new();
    for client in 0..cfg.clients {
        let cfg = cfg.clone();
        let ca = ca.to_string();
        let writer = writer.clone();
        let session_ids = session_ids.clone();
        let sem = sem.clone();
        handles.push(tokio::spawn(async move {
            for attempt in 0..cfg.reconnect_attempts {
                let permit = sem
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|e| e.to_string())?;
                let io = connect_client(
                    &cfg,
                    server_addr,
                    &ca,
                    origin,
                    &writer,
                    &session_ids,
                    Some(client as u32),
                    None,
                    Some(attempt as u64),
                    false,
                    true,
                )
                .await;
                drop(permit);
                match io {
                    Ok(mut io) => {
                        let mut write = io.write.take().ok_or("missing reconnect write stream")?;
                        let mut read = io.read.take().ok_or("missing reconnect read stream")?;
                        let nonce = ((client as u64) << 32) | attempt as u64;
                        let ping = encode_ping(nonce, cfg.max_frame_bytes)?;
                        let confirm = async {
                            write_frame(&mut write, &ping, cfg.io_timeout_ms).await?;
                            let response = tokio::time::timeout(
                                Duration::from_millis(cfg.io_timeout_ms),
                                read_frame(&mut read, cfg.max_frame_bytes),
                            )
                            .await
                            .map_err(|_| "reconnect pong timeout".to_string())??;
                            match response {
                                Some((KIND_PONG, fields)) if decode_ping(&fields)? == nonce => Ok(()),
                                Some((kind, _)) => Err(format!("unexpected reconnect reply {kind}")),
                                None => Err("reconnect EOF before pong".into()),
                            }
                        }
                        .await;
                        if let Err(error) = confirm {
                            emit(
                                &writer,
                                &M0dEvent::Error {
                                    message: format!(
                                        "reconnect confirm client {client} attempt {attempt}: {error}"
                                    ),
                                    at_local_ns: now_ns(origin),
                                },
                            )?;
                        }
                        tokio::time::sleep(Duration::from_millis(cfg.reconnect_backoff_ms)).await;
                        if let Some(conn) = io.connection.take() {
                            conn.close(0u32.into(), b"reconnect");
                        }
                        drop(io);
                    }
                    Err(error) => {
                        emit(
                            &writer,
                            &M0dEvent::Error {
                                message: format!(
                                    "reconnect client {client} attempt {attempt}: {error}"
                                ),
                                at_local_ns: now_ns(origin),
                            },
                        )?;
                    }
                }
                if cfg.reconnect_backoff_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(cfg.reconnect_backoff_ms)).await;
                }
            }
            Ok::<(), String>(())
        }));
    }
    let mut first_error = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                first_error.get_or_insert(error);
            }
            Err(_) => {
                first_error.get_or_insert("reconnect task panicked".into());
            }
        };
    }
    let (cpu_u, cpu_s, max_rss, start_ticks) = proc_metrics();
    let expected = (cfg.clients * cfg.reconnect_attempts) as u64;
    emit(
        &writer,
        &M0dEvent::RunEnd {
            at_local_ns: now_ns(origin),
            frames_expected: None,
            frames_received: None,
            sessions_expected: Some(expected),
            sessions_established: None,
            note: Some(format!(
                "clients={} attempts={}",
                cfg.clients, cfg.reconnect_attempts
            )),
            cpu_user_ticks: cpu_u,
            cpu_system_ticks: cpu_s,
            max_rss_kb: max_rss,
            process_starttime_ticks: start_ticks,
        },
    )?;
    let finish = log.finish();
    if let Some(error) = first_error {
        let _ = finish;
        return Err(error);
    }
    finish
}

async fn boundary_main(flags: &HashMap<String, String>) -> Result<(), String> {
    let cfg = load_config(required(flags, "--config")?)?;
    if cfg.transport != "quic_stream" {
        return Err("boundary stream-limit run requires quic_stream".into());
    }
    let journal_path = required(flags, "--journal")?;
    let server_addr: SocketAddr = required(flags, "--server-addr")?
        .parse()
        .map_err(|e| format!("server addr parse: {e}"))?;
    let ca = required(flags, "--ca")?;
    let log = JsonlLog::<M0dEvent>::create(journal_path, 65_536)?;
    let writer = log.writer();
    let origin = Instant::now();
    emit(
        &writer,
        &M0dEvent::RunStart {
            run: cfg.run.clone(),
            role: "boundary".into(),
            transport: cfg.transport.clone(),
            address_family: cfg.address_family.clone(),
            mode: cfg.mode.clone(),
            profile: cfg.profile.clone(),
            data_class: "real".into(),
            schema: M0D_SCHEMA_VERSION,
            at_local_ns: now_ns(origin),
            config: cfg.clone(),
        },
    )?;
    let session_ids = AtomicU64::new(1);
    let io = connect_client(
        &cfg,
        server_addr,
        ca,
        origin,
        &writer,
        &session_ids,
        Some(0),
        None,
        None,
        false,
        true,
    )
    .await?;
    let connection = io.connection.ok_or("boundary missing connection")?;
    let _keep = (io.read, io.write, io.endpoint);
    // One stream is already open (io.read/io.write); ask for a second stream.
    let second = tokio::time::timeout(Duration::from_millis(500), connection.open_bi()).await;
    let (observed, note) = match second {
        Ok(Ok(_pair)) => (
            "unexpectedly_opened",
            Some("second bidi stream opened despite stream limit".to_string()),
        ),
        Ok(Err(error)) => ("open_failed", Some(format!("{error}"))),
        Err(_) => (
            "blocked_until_timeout",
            Some("second bidi stream waited at bounded stream limit".to_string()),
        ),
    };
    emit(
        &writer,
        &M0dEvent::StreamLimitBoundary {
            observed: observed.into(),
            stream_index: 1,
            at_local_ns: now_ns(origin),
            note: note.unwrap_or_default(),
        },
    )?;
    connection.close(0u32.into(), b"boundary");
    let (cpu_u, cpu_s, max_rss, start_ticks) = proc_metrics();
    emit(
        &writer,
        &M0dEvent::RunEnd {
            at_local_ns: now_ns(origin),
            frames_expected: None,
            frames_received: None,
            sessions_expected: Some(1),
            sessions_established: Some(1),
            note: Some(format!(
                "quic_max_concurrent_bidi_streams={}",
                cfg.quic_max_concurrent_bidi_streams
            )),
            cpu_user_ticks: cpu_u,
            cpu_system_ticks: cpu_s,
            max_rss_kb: max_rss,
            process_starttime_ticks: start_ticks,
        },
    )?;
    log.finish()
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        eprintln!("{}", usage());
        std::process::exit(2);
    }
    let subcommand = args[1].as_str();
    let flags = match parse_flags(&args[2..]) {
        Ok(flags) => flags,
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(2);
        }
    };
    let result = match subcommand {
        "server" => server_main(&flags).await,
        "receiver" => receiver_main(&flags).await,
        "generator" => generator_main(&flags).await,
        "reconnect" => reconnect_main(&flags).await,
        "boundary" => boundary_main(&flags).await,
        other => Err(format!("unknown subcommand {other}")),
    };
    if let Err(error) = result {
        eprintln!("m0d-transport error: {error}");
        std::process::exit(1);
    }
}
