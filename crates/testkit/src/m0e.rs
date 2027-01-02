//! Isolated M0.1e storage/dedup experiment schema and candidate adapters.
//!
//! This module is used only by the `m0e-storage` testkit spike. It does not change
//! production storage or listeners. Candidate adapters exercise the existing
//! append-only WAL-derived state and a testkit-only redb KV candidate under the same
//! deterministic workload trace; redb is never opened by the broker.
#![forbid(unsafe_code)]

use redb::{
    CompactionMode, Database, Durability, ReadableDatabase, ReadableTable, ReadableTableMetadata,
    TableDefinition,
};
use rovqet_core::{DurableOffset, PartitionRef};
use rovqet_wal::{Config as WalConfig, Record, RecordKind, Wal};
use serde::{Deserialize, Serialize};
use sha2::{Digest as ShaDigest, Sha256};
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

pub const M0E_SCHEMA_VERSION: u64 = 1;
pub const CANDIDATE_WAL: &str = "wal_derived";
pub const CANDIDATE_REDB: &str = "redb";
pub const CANDIDATES: [&str; 2] = [CANDIDATE_WAL, CANDIDATE_REDB];
pub const MAX_RECORDS: usize = 200_000;
pub const MAX_PRODUCERS: usize = 100_000;
pub const MAX_PAYLOAD_BYTES: usize = 65_536;
pub const MAX_BATCH_SIZE: usize = 4_096;
pub const MAX_PROBES: usize = 100_000;
pub const MAX_SEGMENT_BYTES_LIMIT: u64 = 256 * 1024 * 1024;
pub const WAL_INCARNATION: u128 = 42;
pub const OWNER_EPOCH: u64 = 7;
pub const PRODUCER_EPOCH: u64 = 1;
pub const PRINCIPAL: u128 = 10;
pub const RECORD_HEADER_BYTES: usize = 88;

const RECORDS: TableDefinition<u64, &[u8]> = TableDefinition::new("m0e_records");
const DEDUP: TableDefinition<&[u8], &[u8]> = TableDefinition::new("m0e_dedup");
const PRODUCERS: TableDefinition<u128, &[u8]> = TableDefinition::new("m0e_producers");

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct M0eConfig {
    pub run: String,
    pub profile: String,
    pub candidate: String,
    pub mode: String,
    pub seed: u64,
    pub producers: usize,
    pub records: usize,
    pub payload_bytes: usize,
    pub batch_size: usize,
    pub lookup_probes: usize,
    pub max_outcomes: usize,
    pub max_producers: usize,
    pub max_segment_bytes: u64,
    pub maintenance: bool,
    pub snapshot_restore: bool,
    pub crash_window: Option<String>,
    pub crash_barrier_batch: Option<usize>,
}

impl M0eConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.run.is_empty() || self.run.len() > 200 {
            return Err("run must be 1..=200 bytes".into());
        }
        if self.profile.is_empty() || self.profile.len() > 100 {
            return Err("profile must be 1..=100 bytes".into());
        }
        if !CANDIDATES.contains(&self.candidate.as_str()) {
            return Err("unknown candidate".into());
        }
        if !matches!(self.mode.as_str(), "workload" | "crash") {
            return Err("unknown mode".into());
        }
        if self.producers == 0
            || self.producers > MAX_PRODUCERS
            || self.producers > self.max_producers
        {
            return Err("producers outside configured bound".into());
        }
        if self.records == 0
            || self.records > MAX_RECORDS
            || self.records < self.producers
            || self.records > self.max_outcomes
        {
            return Err("records outside configured bound".into());
        }
        if self.payload_bytes < 20 || self.payload_bytes > MAX_PAYLOAD_BYTES {
            return Err("payload_bytes outside bound".into());
        }
        if self.batch_size == 0
            || self.batch_size > MAX_BATCH_SIZE
            || self.batch_size > self.producers
        {
            return Err("batch_size must be 1..=producers and within bound".into());
        }
        if self.lookup_probes == 0 || self.lookup_probes > MAX_PROBES {
            return Err("lookup_probes outside bound".into());
        }
        if self.max_outcomes > MAX_RECORDS || self.max_producers > MAX_PRODUCERS {
            return Err("state quota exceeds hard bound".into());
        }
        if self.max_segment_bytes < 4096 || self.max_segment_bytes > MAX_SEGMENT_BYTES_LIMIT {
            return Err("max_segment_bytes outside bound".into());
        }
        if self.mode == "crash" {
            let window = self
                .crash_window
                .as_deref()
                .ok_or("crash mode requires crash_window")?;
            if !matches!(
                window,
                "before_commit" | "after_commit_before_ack" | "after_ack"
            ) {
                return Err("unknown crash_window".into());
            }
            let barrier = self
                .crash_barrier_batch
                .ok_or("crash mode requires crash_barrier_batch")?;
            if barrier == 0 || barrier >= self.batch_count() {
                return Err("crash_barrier_batch outside committed batch range".into());
            }
            if self.maintenance || self.snapshot_restore {
                return Err("crash profiles cannot request maintenance/snapshot".into());
            }
        } else if self.crash_window.is_some() || self.crash_barrier_batch.is_some() {
            return Err("workload mode cannot set crash fields".into());
        }
        Ok(())
    }

    pub fn batch_count(&self) -> usize {
        self.records.div_ceil(self.batch_size)
    }

    pub fn batch_range(&self, batch: usize) -> std::ops::Range<usize> {
        let start = batch * self.batch_size;
        let end = (start + self.batch_size).min(self.records);
        start..end
    }

    pub fn message(&self, index: usize) -> PlannedMessage {
        let producer_index = index % self.producers;
        let sequence = (index / self.producers) as u64;
        let message_id = index as u128;
        let body = crate::payload(self.seed, index as u64, producer_index, self.payload_bytes);
        let digest = sha256_array(&body);
        PlannedMessage {
            index,
            producer_index,
            producer_id: 1000u128 + producer_index as u128,
            producer_epoch: PRODUCER_EPOCH,
            sequence,
            message_id,
            payload: body,
            digest,
        }
    }

    pub fn producer_sequence_count(&self, producer_index: usize, available: usize) -> usize {
        if producer_index >= available {
            0
        } else {
            (available - 1 - producer_index) / self.producers + 1
        }
    }

    pub fn probe(&self, probe_index: usize, available: usize) -> Result<Probe, String> {
        if available == 0 || probe_index >= self.lookup_probes {
            return Err("probe outside available evidence".into());
        }
        let kind = match probe_index % 4 {
            0 => ProbeKind::Duplicate,
            1 => ProbeKind::Conflict,
            2 => ProbeKind::Gap,
            _ => ProbeKind::Fenced,
        };
        let source_index = ((((probe_index / 4) as u64) * 7919).wrapping_add(self.seed % 4096)
            % available as u64) as usize;
        let base = self.message(source_index);
        let (producer_epoch, sequence, digest, expected, expected_offset) = match kind {
            ProbeKind::Duplicate => (
                base.producer_epoch,
                base.sequence,
                base.digest,
                LookupKind::Duplicate,
                Some(2 * source_index as u64),
            ),
            ProbeKind::Conflict => {
                let mut digest = base.digest;
                digest[0] ^= 0x01;
                (
                    base.producer_epoch,
                    base.sequence,
                    digest,
                    LookupKind::Conflict,
                    None,
                )
            }
            ProbeKind::Gap => {
                let count = self.producer_sequence_count(base.producer_index, available);
                (
                    base.producer_epoch,
                    count as u64 + 7,
                    base.digest,
                    LookupKind::Gap,
                    None,
                )
            }
            ProbeKind::Fenced => (0, base.sequence, base.digest, LookupKind::Fenced, None),
        };
        Ok(Probe {
            index: probe_index,
            kind,
            source_index,
            producer_id: base.producer_id,
            producer_epoch,
            sequence,
            digest,
            expected,
            expected_offset,
        })
    }
}

#[derive(Debug, Clone)]
pub struct PlannedMessage {
    pub index: usize,
    pub producer_index: usize,
    pub producer_id: u128,
    pub producer_epoch: u64,
    pub sequence: u64,
    pub message_id: u128,
    pub payload: Vec<u8>,
    pub digest: [u8; 32],
}

impl PlannedMessage {
    pub fn token_key(&self) -> [u8; 32] {
        token_key(self.producer_id, self.producer_epoch, self.sequence)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LookupKind {
    NewExpected,
    Duplicate,
    Conflict,
    Gap,
    Fenced,
    Unavailable,
}

impl LookupKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NewExpected => "new_expected",
            Self::Duplicate => "duplicate",
            Self::Conflict => "conflict",
            Self::Gap => "gap",
            Self::Fenced => "fenced",
            Self::Unavailable => "unavailable",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LookupResult {
    pub kind: LookupKind,
    pub offset: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeKind {
    Duplicate,
    Conflict,
    Gap,
    Fenced,
}

impl ProbeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Duplicate => "duplicate",
            Self::Conflict => "conflict",
            Self::Gap => "gap",
            Self::Fenced => "fenced",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Probe {
    pub index: usize,
    pub kind: ProbeKind,
    pub source_index: usize,
    pub producer_id: u128,
    pub producer_epoch: u64,
    pub sequence: u64,
    pub digest: [u8; 32],
    pub expected: LookupKind,
    pub expected_offset: Option<u64>,
}

impl Probe {
    pub fn token_key(&self) -> [u8; 32] {
        token_key(self.producer_id, self.producer_epoch, self.sequence)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProducerMeta {
    pub epoch: u64,
    pub next_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredOutcome {
    pub digest: [u8; 32],
    pub message_id: u128,
    pub offset: u64,
}

pub fn token_key(producer_id: u128, producer_epoch: u64, sequence: u64) -> [u8; 32] {
    let mut key = [0u8; 32];
    key[..16].copy_from_slice(&producer_id.to_be_bytes());
    key[16..24].copy_from_slice(&producer_epoch.to_be_bytes());
    key[24..32].copy_from_slice(&sequence.to_be_bytes());
    key
}

pub fn sha256_array(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

pub fn hex_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 15) as usize] as char);
    }
    out
}

pub fn outcome_payload(message_offset: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(30);
    payload.extend_from_slice(b"RQPO\0\x01");
    payload.extend_from_slice(&PRINCIPAL.to_be_bytes());
    payload.extend_from_slice(&message_offset.to_be_bytes());
    payload
}

pub fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0x82f63b78u32 & (0u32.wrapping_sub(crc & 1)));
        }
    }
    !crc
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedRecord {
    pub kind: u8,
    pub logical_offset: u64,
    pub owner_epoch: u64,
    pub producer_id: u128,
    pub producer_epoch: u64,
    pub sequence: u64,
    pub message_id: u128,
    pub server_timestamp: u64,
    pub payload: Vec<u8>,
}

pub fn encode_record(kind: u8, message: &PlannedMessage, offset: u64) -> Vec<u8> {
    let payload = if kind == 1 {
        message.payload.clone()
    } else {
        outcome_payload(message.index as u64 * 2)
    };
    let total = RECORD_HEADER_BYTES + payload.len();
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&(total as u32).to_be_bytes());
    out.push(1);
    out.push(kind);
    out.extend_from_slice(&0u16.to_be_bytes());
    out.extend_from_slice(&offset.to_be_bytes());
    out.extend_from_slice(&OWNER_EPOCH.to_be_bytes());
    out.extend_from_slice(&message.producer_id.to_be_bytes());
    out.extend_from_slice(&message.producer_epoch.to_be_bytes());
    out.extend_from_slice(&message.sequence.to_be_bytes());
    out.extend_from_slice(&message.message_id.to_be_bytes());
    out.extend_from_slice(&1u64.to_be_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(&payload);
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_be_bytes());
    out
}

pub fn decode_record(bytes: &[u8]) -> Result<DecodedRecord, String> {
    if bytes.len() < RECORD_HEADER_BYTES {
        return Err("record shorter than header".into());
    }
    let body = &bytes[..bytes.len() - 4];
    let expected_crc = u32::from_be_bytes(bytes[bytes.len() - 4..].try_into().unwrap());
    if crc32c(body) != expected_crc {
        return Err("record checksum mismatch".into());
    }
    let mut pos = 0usize;
    let take = |pos: &mut usize, n: usize| -> Result<&[u8], String> {
        let end = pos.checked_add(n).ok_or("record length overflow")?;
        let out = bytes
            .get(*pos..end)
            .ok_or_else(|| "truncated record".to_string())?;
        *pos = end;
        Ok(out)
    };
    let total = u32::from_be_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
    if total != bytes.len() {
        return Err("record length mismatch".into());
    }
    let version = take(&mut pos, 1)?[0];
    if version != 1 {
        return Err("unsupported record version".into());
    }
    let kind = take(&mut pos, 1)?[0];
    let flags = u16::from_be_bytes(take(&mut pos, 2)?.try_into().unwrap());
    if flags != 0 {
        return Err("record flags nonzero".into());
    }
    let logical_offset = u64::from_be_bytes(take(&mut pos, 8)?.try_into().unwrap());
    let owner_epoch = u64::from_be_bytes(take(&mut pos, 8)?.try_into().unwrap());
    let producer_id = u128::from_be_bytes(take(&mut pos, 16)?.try_into().unwrap());
    let producer_epoch = u64::from_be_bytes(take(&mut pos, 8)?.try_into().unwrap());
    let sequence = u64::from_be_bytes(take(&mut pos, 8)?.try_into().unwrap());
    let message_id = u128::from_be_bytes(take(&mut pos, 16)?.try_into().unwrap());
    let server_timestamp = u64::from_be_bytes(take(&mut pos, 8)?.try_into().unwrap());
    let payload_len = u32::from_be_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
    let payload = take(&mut pos, payload_len)?.to_vec();
    if pos + 4 != bytes.len() {
        return Err("record trailing bytes".into());
    }
    Ok(DecodedRecord {
        kind,
        logical_offset,
        owner_epoch,
        producer_id,
        producer_epoch,
        sequence,
        message_id,
        server_timestamp,
        payload,
    })
}

pub fn classify_lookup(
    meta: Option<ProducerMeta>,
    outcome: Option<StoredOutcome>,
    producer_epoch: u64,
    sequence: u64,
    digest: &[u8; 32],
    message_id: u128,
) -> LookupResult {
    match meta {
        None => {
            if sequence == 0 {
                LookupResult {
                    kind: LookupKind::NewExpected,
                    offset: None,
                }
            } else {
                LookupResult {
                    kind: LookupKind::Gap,
                    offset: None,
                }
            }
        }
        Some(meta) => {
            if producer_epoch < meta.epoch {
                LookupResult {
                    kind: LookupKind::Fenced,
                    offset: None,
                }
            } else if producer_epoch > meta.epoch {
                if sequence == 0 {
                    LookupResult {
                        kind: LookupKind::NewExpected,
                        offset: None,
                    }
                } else {
                    LookupResult {
                        kind: LookupKind::Gap,
                        offset: None,
                    }
                }
            } else if sequence == meta.next_seq {
                LookupResult {
                    kind: LookupKind::NewExpected,
                    offset: None,
                }
            } else if sequence > meta.next_seq {
                LookupResult {
                    kind: LookupKind::Gap,
                    offset: None,
                }
            } else {
                match outcome {
                    Some(outcome)
                        if outcome.digest == *digest && outcome.message_id == message_id =>
                    {
                        LookupResult {
                            kind: LookupKind::Duplicate,
                            offset: Some(outcome.offset),
                        }
                    }
                    Some(_) => LookupResult {
                        kind: LookupKind::Conflict,
                        offset: None,
                    },
                    None => LookupResult {
                        kind: LookupKind::Unavailable,
                        offset: None,
                    },
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct BatchResult {
    pub lookup_ns: Vec<u64>,
    pub lookup_kinds: Vec<LookupKind>,
    pub prepare_ns: u64,
    pub durable_ns: u64,
    pub total_ns: u64,
    pub offsets: Vec<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MaintenanceResult {
    pub compaction_supported: bool,
    pub compaction_note: String,
    pub compaction_ns: Option<u64>,
    pub compacted: Option<bool>,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub segments_before: Option<u64>,
    pub segments_after: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StorageStats {
    pub storage_bytes: u64,
    pub file_count: u64,
    pub segments: Option<u64>,
    pub redb_file_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RecoveredMessage {
    pub offset: u64,
    pub message_id: u128,
    pub producer_id: u128,
    pub producer_epoch: u64,
    pub sequence: u64,
    pub payload_bytes: usize,
    pub digest: String,
}

#[derive(Debug, Clone)]
pub struct RecoveryStats {
    pub open_ns: u64,
    pub integrity_ns: u64,
    pub scan_ns: u64,
    pub records_verified: usize,
    pub ledger_checks: usize,
    pub integrity_repaired: bool,
    pub recovered: Vec<RecoveredMessage>,
    pub storage: StorageStats,
}

pub enum Storage {
    Wal(WalStorage),
    Redb(RedbStorage),
}

pub struct WalStorage {
    wal: Wal,
    producers: HashMap<u128, ProducerMeta>,
    outcomes: HashMap<[u8; 32], StoredOutcome>,
    max_producers: usize,
    max_outcomes: usize,
    dir: PathBuf,
}

pub struct RedbStorage {
    db: Database,
    path: PathBuf,
}

fn wal_config(cfg: &M0eConfig) -> WalConfig {
    WalConfig {
        cluster_id: 1,
        node_id: 1,
        partition: PartitionRef {
            tenant_id: 1,
            topic_id: 3,
            partition_id: 0,
        },
        incarnation: WAL_INCARNATION,
        max_segment_bytes: cfg.max_segment_bytes,
        max_record_bytes: (cfg.payload_bytes + 512).max(1024),
        max_pending_bytes: 4 * 1024 * 1024,
        max_pending_records: 2048,
        max_segments: 100_000,
        max_records: (cfg.records * 2 + 128).max(1024),
    }
}

fn redb_path(dir: &Path) -> PathBuf {
    dir.join("data.redb")
}

fn parse_producer_meta(bytes: &[u8]) -> Result<ProducerMeta, String> {
    if bytes.len() != 16 {
        return Err("producer metadata length mismatch".into());
    }
    Ok(ProducerMeta {
        epoch: u64::from_be_bytes(bytes[..8].try_into().unwrap()),
        next_seq: u64::from_be_bytes(bytes[8..16].try_into().unwrap()),
    })
}

fn encode_producer_meta(meta: ProducerMeta) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[..8].copy_from_slice(&meta.epoch.to_be_bytes());
    out[8..16].copy_from_slice(&meta.next_seq.to_be_bytes());
    out
}

fn parse_outcome(bytes: &[u8]) -> Result<StoredOutcome, String> {
    if bytes.len() != 56 {
        return Err("dedup outcome length mismatch".into());
    }
    let mut digest = [0u8; 32];
    digest.copy_from_slice(&bytes[..32]);
    Ok(StoredOutcome {
        digest,
        message_id: u128::from_be_bytes(bytes[32..48].try_into().unwrap()),
        offset: u64::from_be_bytes(bytes[48..56].try_into().unwrap()),
    })
}

fn encode_outcome(outcome: &StoredOutcome) -> [u8; 56] {
    let mut out = [0u8; 56];
    out[..32].copy_from_slice(&outcome.digest);
    out[32..48].copy_from_slice(&outcome.message_id.to_be_bytes());
    out[48..56].copy_from_slice(&outcome.offset.to_be_bytes());
    out
}

fn encode_rqpo_payload(message_offset: u64) -> Vec<u8> {
    outcome_payload(message_offset)
}

fn validate_pair(
    message: &DecodedRecord,
    outcome: &DecodedRecord,
    expected_message_offset: u64,
    expected_index: usize,
    cfg: &M0eConfig,
) -> Result<RecoveredMessage, String> {
    if message.kind != 1 || outcome.kind != 2 {
        return Err("expected MESSAGE followed by PRODUCER_OUTCOME".into());
    }
    if message.logical_offset != expected_message_offset
        || outcome.logical_offset != expected_message_offset + 1
    {
        return Err("recovered logical offset order/binding mismatch".into());
    }
    if message.owner_epoch != outcome.owner_epoch
        || message.producer_id != outcome.producer_id
        || message.producer_epoch != outcome.producer_epoch
        || message.sequence != outcome.sequence
        || message.message_id != outcome.message_id
        || message.server_timestamp != outcome.server_timestamp
    {
        return Err("message/outcome metadata mismatch".into());
    }
    if message.owner_epoch != OWNER_EPOCH {
        return Err("unexpected owner epoch".into());
    }
    if outcome.payload.len() != 30
        || outcome.payload[..6] != *b"RQPO\0\x01"
        || u128::from_be_bytes(outcome.payload[6..22].try_into().unwrap()) != PRINCIPAL
        || u64::from_be_bytes(outcome.payload[22..30].try_into().unwrap())
            != expected_message_offset
    {
        return Err("invalid PRODUCER_OUTCOME payload binding".into());
    }
    let planned = cfg.message(expected_index);
    if message.producer_id != planned.producer_id
        || message.producer_epoch != planned.producer_epoch
        || message.sequence != planned.sequence
        || message.message_id != planned.message_id
        || message.payload != planned.payload
    {
        return Err("recovered message differs from deterministic trace".into());
    }
    let digest = sha256_array(&message.payload);
    if digest != planned.digest {
        return Err("recovered digest mismatch".into());
    }
    Ok(RecoveredMessage {
        offset: expected_message_offset,
        message_id: message.message_id,
        producer_id: message.producer_id,
        producer_epoch: message.producer_epoch,
        sequence: message.sequence,
        payload_bytes: message.payload.len(),
        digest: hex_bytes(&digest),
    })
}

pub fn directory_stats(dir: &Path) -> Result<StorageStats, String> {
    dir_stats(dir)
}

fn dir_stats(dir: &Path) -> Result<StorageStats, String> {
    let mut bytes = 0u64;
    let mut files = 0u64;
    let mut segments = 0u64;
    let mut redb_bytes = None;
    for entry in fs::read_dir(dir).map_err(|e| format!("read_dir: {e}"))? {
        let entry = entry.map_err(|e| format!("dir entry: {e}"))?;
        let metadata = entry.metadata().map_err(|e| format!("metadata: {e}"))?;
        if metadata.is_file() {
            files += 1;
            bytes += metadata.len();
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with("segment-") && name.ends_with(".wal") {
                segments += 1;
            }
            if name == "data.redb" {
                redb_bytes = Some(metadata.len());
            }
        }
    }
    Ok(StorageStats {
        storage_bytes: bytes,
        file_count: files,
        segments: if segments > 0 { Some(segments) } else { None },
        redb_file_bytes: redb_bytes,
    })
}

impl Storage {
    pub fn open_fresh(dir: &Path, cfg: &M0eConfig) -> Result<(Self, u64, StorageStats), String> {
        if !dir.is_dir() {
            return Err("fresh storage directory must already exist".into());
        }
        match cfg.candidate.as_str() {
            CANDIDATE_WAL => {
                if fs::read_dir(dir)
                    .map_err(|e| format!("read_dir: {e}"))?
                    .next()
                    .is_some()
                {
                    return Err("fresh WAL directory is not empty".into());
                }
                let started = Instant::now();
                let wal =
                    Wal::open(dir, wal_config(cfg)).map_err(|e| format!("WAL open: {e:?}"))?;
                let open_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                let stats = dir_stats(dir)?;
                Ok((
                    Self::Wal(WalStorage {
                        wal,
                        producers: HashMap::new(),
                        outcomes: HashMap::new(),
                        max_producers: cfg.max_producers,
                        max_outcomes: cfg.max_outcomes,
                        dir: dir.to_path_buf(),
                    }),
                    open_ns,
                    stats,
                ))
            }
            CANDIDATE_REDB => {
                if fs::read_dir(dir)
                    .map_err(|e| format!("read_dir: {e}"))?
                    .next()
                    .is_some()
                {
                    return Err("fresh redb directory is not empty".into());
                }
                let path = redb_path(dir);
                let started = Instant::now();
                let db = Database::create(&path).map_err(|e| format!("redb create: {e}"))?;
                let open_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                let stats = dir_stats(dir)?;
                Ok((Self::Redb(RedbStorage { db, path }), open_ns, stats))
            }
            _ => Err("unsupported candidate".into()),
        }
    }

    pub fn open_existing_and_recover(
        dir: &Path,
        cfg: &M0eConfig,
    ) -> Result<(Self, RecoveryStats), String> {
        match cfg.candidate.as_str() {
            CANDIDATE_WAL => {
                if !dir.join("MANIFEST").is_file() {
                    return Err("WAL history unavailable: missing MANIFEST".into());
                }
                let started = Instant::now();
                let wal = Wal::open(dir, wal_config(cfg))
                    .map_err(|e| format!("WAL recovery open: {e:?}"))?;
                let open_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                let mut storage = WalStorage {
                    wal,
                    producers: HashMap::new(),
                    outcomes: HashMap::new(),
                    max_producers: cfg.max_producers,
                    max_outcomes: cfg.max_outcomes,
                    dir: dir.to_path_buf(),
                };
                let scan_started = Instant::now();
                let (recovered, records_verified) = storage.scan_recover(cfg)?;
                let scan_ns = scan_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                let stats = dir_stats(dir)?;
                let ledger_checks = records_verified;
                let recovery = RecoveryStats {
                    open_ns,
                    integrity_ns: 0,
                    scan_ns,
                    records_verified,
                    ledger_checks,
                    integrity_repaired: false,
                    recovered,
                    storage: stats,
                };
                Ok((Self::Wal(storage), recovery))
            }
            CANDIDATE_REDB => {
                let path = redb_path(dir);
                if !path.is_file() {
                    return Err("redb history unavailable: missing data.redb".into());
                }
                let started = Instant::now();
                let mut db = Database::open(&path).map_err(|e| format!("redb open: {e}"))?;
                let open_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                let integrity_started = Instant::now();
                let clean = db
                    .check_integrity()
                    .map_err(|e| format!("redb integrity: {e}"))?;
                let integrity_ns =
                    integrity_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                let scan_started = Instant::now();
                let (recovered, records_verified, ledger_checks) = recover_redb(&db, cfg)?;
                let scan_ns = scan_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                let stats = dir_stats(dir)?;
                let recovery = RecoveryStats {
                    open_ns,
                    integrity_ns,
                    scan_ns,
                    records_verified,
                    ledger_checks,
                    integrity_repaired: !clean,
                    recovered,
                    storage: stats,
                };
                Ok((Self::Redb(RedbStorage { db, path }), recovery))
            }
            _ => Err("unsupported candidate".into()),
        }
    }

    pub fn commit_batch(&mut self, messages: &[PlannedMessage]) -> Result<BatchResult, String> {
        match self {
            Self::Wal(storage) => storage.commit_batch(messages),
            Self::Redb(storage) => storage.commit_batch(messages),
        }
    }

    pub fn lookup_probe(&self, probe: &Probe) -> Result<LookupResult, String> {
        match self {
            Self::Wal(storage) => storage.lookup_probe(probe),
            Self::Redb(storage) => storage.lookup_probe(probe),
        }
    }

    pub fn maintenance(&mut self) -> Result<MaintenanceResult, String> {
        match self {
            Self::Wal(storage) => storage.maintenance(),
            Self::Redb(storage) => storage.maintenance(),
        }
    }

    pub fn stats(&self) -> Result<StorageStats, String> {
        match self {
            Self::Wal(storage) => dir_stats(&storage.dir),
            Self::Redb(storage) => dir_stats(
                storage
                    .path
                    .parent()
                    .ok_or_else(|| "redb path has no parent".to_string())?,
            ),
        }
    }
}

impl WalStorage {
    fn lookup_state(
        &self,
        producer_id: u128,
        producer_epoch: u64,
        sequence: u64,
        digest: &[u8; 32],
        message_id: u128,
    ) -> LookupResult {
        let key = token_key(producer_id, producer_epoch, sequence);
        classify_lookup(
            self.producers.get(&producer_id).copied(),
            self.outcomes.get(&key).cloned(),
            producer_epoch,
            sequence,
            digest,
            message_id,
        )
    }

    fn commit_batch(&mut self, messages: &[PlannedMessage]) -> Result<BatchResult, String> {
        let started = Instant::now();
        let mut lookup_ns = Vec::with_capacity(messages.len());
        let mut lookup_kinds = Vec::with_capacity(messages.len());
        for message in messages {
            let lookup_started = Instant::now();
            let result = self.lookup_state(
                message.producer_id,
                message.producer_epoch,
                message.sequence,
                &message.digest,
                message.message_id,
            );
            lookup_ns.push(lookup_started.elapsed().as_nanos().min(u64::MAX as u128) as u64);
            lookup_kinds.push(result.kind);
            if result.kind != LookupKind::NewExpected {
                return Err(format!(
                    "ingest lookup expected new_expected, got {:?}",
                    result.kind
                ));
            }
            let is_new_producer = !self.producers.contains_key(&message.producer_id);
            if is_new_producer && self.producers.len() >= self.max_producers {
                return Err("producer quota exceeded".into());
            }
            if self.outcomes.len() >= self.max_outcomes {
                return Err("outcome quota exceeded".into());
            }
        }
        let offsets: Vec<u64> = messages.iter().map(|m| 2 * m.index as u64).collect();
        for message in messages {
            let offset = 2 * message.index as u64;
            let message_record = Record {
                kind: RecordKind::Message,
                logical_offset: offset,
                owner_epoch: OWNER_EPOCH,
                producer_id: message.producer_id,
                producer_epoch: message.producer_epoch,
                sequence: message.sequence,
                message_id: message.message_id,
                server_timestamp: 1,
                payload: message.payload.clone(),
            };
            let outcome_record = Record {
                kind: RecordKind::ProducerOutcome,
                logical_offset: offset + 1,
                owner_epoch: OWNER_EPOCH,
                producer_id: message.producer_id,
                producer_epoch: message.producer_epoch,
                sequence: message.sequence,
                message_id: message.message_id,
                server_timestamp: 1,
                payload: encode_rqpo_payload(offset),
            };
            self.wal
                .append(message_record)
                .map_err(|e| format!("WAL append message: {e:?}"))?;
            self.wal
                .append(outcome_record)
                .map_err(|e| format!("WAL append outcome: {e:?}"))?;
        }
        let prepare_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let sync_started = Instant::now();
        self.wal.sync().map_err(|e| format!("WAL sync: {e:?}"))?;
        let durable_ns = sync_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        for message in messages {
            let outcome = StoredOutcome {
                digest: message.digest,
                message_id: message.message_id,
                offset: 2 * message.index as u64,
            };
            self.outcomes.insert(message.token_key(), outcome);
            let meta = self
                .producers
                .entry(message.producer_id)
                .or_insert(ProducerMeta {
                    epoch: message.producer_epoch,
                    next_seq: 0,
                });
            meta.epoch = message.producer_epoch;
            meta.next_seq = message.sequence + 1;
        }
        let total_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        Ok(BatchResult {
            lookup_ns,
            lookup_kinds,
            prepare_ns,
            durable_ns,
            total_ns,
            offsets,
        })
    }

    fn lookup_probe(&self, probe: &Probe) -> Result<LookupResult, String> {
        let message_id = probe.source_index as u128;
        let digest = probe.digest;
        let result = self.lookup_state(
            probe.producer_id,
            probe.producer_epoch,
            probe.sequence,
            &digest,
            message_id,
        );
        Ok(result)
    }

    fn maintenance(&mut self) -> Result<MaintenanceResult, String> {
        let stats = dir_stats(&self.dir)?;
        Ok(MaintenanceResult {
            compaction_supported: false,
            compaction_note: "append-only WAL reference exposes no in-place compaction/deletion API; segment rotation and recovery are measured".into(),
            compaction_ns: None,
            compacted: None,
            bytes_before: stats.storage_bytes,
            bytes_after: stats.storage_bytes,
            segments_before: stats.segments,
            segments_after: stats.segments,
        })
    }

    fn scan_recover(&mut self, cfg: &M0eConfig) -> Result<(Vec<RecoveredMessage>, usize), String> {
        let Some(last) = self.wal.committed_position() else {
            return Ok((Vec::new(), 0));
        };
        let mut recovered = Vec::new();
        let mut records_verified = 0usize;
        let mut next_position = 0u64;
        while next_position <= last.sequence {
            let records = self
                .wal
                .read(
                    DurableOffset {
                        log_incarnation: WAL_INCARNATION,
                        sequence: next_position,
                    },
                    256,
                    4 * 1024 * 1024,
                )
                .map_err(|e| format!("WAL scan read: {e:?}"))?;
            if records.is_empty() {
                return Err("WAL scan ended before committed boundary".into());
            }
            for pair in records.chunks(2) {
                if pair.len() != 2 {
                    return Err("WAL scan ended on an incomplete pair".into());
                }
                let message = decode_wal_record(&pair[0])?;
                let outcome = decode_wal_record(&pair[1])?;
                let index = recovered.len();
                let expected_offset = 2 * index as u64;
                let recovered_message =
                    validate_pair(&message, &outcome, expected_offset, index, cfg)?;
                if !self.producers.contains_key(&message.producer_id)
                    && self.producers.len() >= self.max_producers
                {
                    return Err("recovered producer quota exceeded".into());
                }
                if self.outcomes.len() >= self.max_outcomes {
                    return Err("recovered outcome quota exceeded".into());
                }
                let outcome_entry = StoredOutcome {
                    digest: sha256_array(&message.payload),
                    message_id: message.message_id,
                    offset: expected_offset,
                };
                let key = token_key(
                    message.producer_id,
                    message.producer_epoch,
                    message.sequence,
                );
                if self.outcomes.insert(key, outcome_entry).is_some() {
                    return Err("duplicate producer token in WAL history".into());
                }
                let meta = self
                    .producers
                    .entry(message.producer_id)
                    .or_insert(ProducerMeta {
                        epoch: message.producer_epoch,
                        next_seq: 0,
                    });
                if message.producer_epoch < meta.epoch {
                    return Err("older producer epoch in WAL history".into());
                }
                meta.epoch = message.producer_epoch;
                meta.next_seq = message.sequence + 1;
                recovered.push(recovered_message);
                records_verified += 2;
            }
            next_position += records.len() as u64;
        }
        Ok((recovered, records_verified))
    }
}

fn decode_wal_record(record: &Record) -> Result<DecodedRecord, String> {
    let kind = match record.kind {
        RecordKind::Message => 1,
        RecordKind::ProducerOutcome => 2,
        other => return Err(format!("unexpected WAL record kind {other:?}")),
    };
    Ok(DecodedRecord {
        kind,
        logical_offset: record.logical_offset,
        owner_epoch: record.owner_epoch,
        producer_id: record.producer_id,
        producer_epoch: record.producer_epoch,
        sequence: record.sequence,
        message_id: record.message_id,
        server_timestamp: record.server_timestamp,
        payload: record.payload.clone(),
    })
}

impl RedbStorage {
    fn lookup_tables<P, D>(
        producers: &P,
        dedup: &D,
        producer_id: u128,
        producer_epoch: u64,
        sequence: u64,
        digest: &[u8; 32],
        message_id: u128,
    ) -> Result<LookupResult, String>
    where
        P: ReadableTable<u128, &'static [u8]>,
        D: ReadableTable<&'static [u8], &'static [u8]>,
    {
        let meta_bytes = producers
            .get(producer_id)
            .map_err(|e| format!("redb producer get: {e}"))?
            .map(|guard| guard.value().to_vec());
        let meta = meta_bytes.as_deref().map(parse_producer_meta).transpose()?;
        let key = token_key(producer_id, producer_epoch, sequence);
        let should_read_outcome =
            meta.is_some_and(|meta| producer_epoch == meta.epoch && sequence < meta.next_seq);
        let outcome_bytes = if should_read_outcome {
            dedup
                .get(key.as_slice())
                .map_err(|e| format!("redb dedup get: {e}"))?
                .map(|guard| guard.value().to_vec())
        } else {
            None
        };
        let outcome = outcome_bytes.as_deref().map(parse_outcome).transpose()?;
        Ok(classify_lookup(
            meta,
            outcome,
            producer_epoch,
            sequence,
            digest,
            message_id,
        ))
    }

    fn commit_batch(&mut self, messages: &[PlannedMessage]) -> Result<BatchResult, String> {
        let started = Instant::now();
        let mut lookup_ns = Vec::with_capacity(messages.len());
        let mut lookup_kinds = Vec::with_capacity(messages.len());
        let offsets: Vec<u64> = messages.iter().map(|m| 2 * m.index as u64).collect();
        let mut txn = self
            .db
            .begin_write()
            .map_err(|e| format!("redb begin_write: {e}"))?;
        txn.set_durability(Durability::Immediate)
            .map_err(|e| format!("redb durability: {e}"))?;
        {
            let mut records = txn
                .open_table(RECORDS)
                .map_err(|e| format!("redb open records: {e}"))?;
            let mut dedup = txn
                .open_table(DEDUP)
                .map_err(|e| format!("redb open dedup: {e}"))?;
            let mut producers = txn
                .open_table(PRODUCERS)
                .map_err(|e| format!("redb open producers: {e}"))?;
            for message in messages {
                let lookup_started = Instant::now();
                let result = Self::lookup_tables(
                    &producers,
                    &dedup,
                    message.producer_id,
                    message.producer_epoch,
                    message.sequence,
                    &message.digest,
                    message.message_id,
                )?;
                lookup_ns.push(lookup_started.elapsed().as_nanos().min(u64::MAX as u128) as u64);
                lookup_kinds.push(result.kind);
                if result.kind != LookupKind::NewExpected {
                    return Err(format!(
                        "ingest lookup expected new_expected, got {:?}",
                        result.kind
                    ));
                }
                let message_offset = 2 * message.index as u64;
                let encoded_message = encode_record(1, message, message_offset);
                let encoded_outcome = encode_record(2, message, message_offset + 1);
                records
                    .insert(message_offset, encoded_message.as_slice())
                    .map_err(|e| format!("redb insert message: {e}"))?;
                records
                    .insert(message_offset + 1, encoded_outcome.as_slice())
                    .map_err(|e| format!("redb insert outcome: {e}"))?;
                let outcome = StoredOutcome {
                    digest: message.digest,
                    message_id: message.message_id,
                    offset: message_offset,
                };
                let outcome_bytes = encode_outcome(&outcome);
                let key = message.token_key();
                dedup
                    .insert(key.as_slice(), outcome_bytes.as_slice())
                    .map_err(|e| format!("redb insert dedup: {e}"))?;
                let meta = ProducerMeta {
                    epoch: message.producer_epoch,
                    next_seq: message.sequence + 1,
                };
                let meta_bytes = encode_producer_meta(meta);
                producers
                    .insert(message.producer_id, meta_bytes.as_slice())
                    .map_err(|e| format!("redb insert producer: {e}"))?;
            }
        }
        let prepare_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let commit_started = Instant::now();
        txn.commit().map_err(|e| format!("redb commit: {e}"))?;
        let durable_ns = commit_started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let total_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        Ok(BatchResult {
            lookup_ns,
            lookup_kinds,
            prepare_ns,
            durable_ns,
            total_ns,
            offsets,
        })
    }

    fn lookup_probe(&self, probe: &Probe) -> Result<LookupResult, String> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| format!("redb begin_read: {e}"))?;
        let producers = txn
            .open_table(PRODUCERS)
            .map_err(|e| format!("redb open producers read: {e}"))?;
        let dedup = txn
            .open_table(DEDUP)
            .map_err(|e| format!("redb open dedup read: {e}"))?;
        Self::lookup_tables(
            &producers,
            &dedup,
            probe.producer_id,
            probe.producer_epoch,
            probe.sequence,
            &probe.digest,
            probe.source_index as u128,
        )
    }

    fn maintenance(&mut self) -> Result<MaintenanceResult, String> {
        let dir = self
            .path
            .parent()
            .ok_or_else(|| "redb path has no parent".to_string())?;
        let before = dir_stats(dir)?;
        let started = Instant::now();
        let compacted = self
            .db
            .compact(CompactionMode::Balanced)
            .map_err(|e| format!("redb compact: {e}"))?;
        let compaction_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let after = dir_stats(dir)?;
        Ok(MaintenanceResult {
            compaction_supported: true,
            compaction_note: "redb Database::compact(CompactionMode::Balanced); no live-page deletion phase in this trace".into(),
            compaction_ns: Some(compaction_ns),
            compacted: Some(compacted),
            bytes_before: before.storage_bytes,
            bytes_after: after.storage_bytes,
            segments_before: None,
            segments_after: None,
        })
    }
}

fn recover_redb(
    db: &Database,
    cfg: &M0eConfig,
) -> Result<(Vec<RecoveredMessage>, usize, usize), String> {
    let read_txn = db
        .begin_read()
        .map_err(|e| format!("redb begin_read recover: {e}"))?;
    let records_table = read_txn
        .open_table(RECORDS)
        .map_err(|e| format!("redb open records recover: {e}"))?;
    let dedup_table = read_txn
        .open_table(DEDUP)
        .map_err(|e| format!("redb open dedup recover: {e}"))?;
    let producers_table = read_txn
        .open_table(PRODUCERS)
        .map_err(|e| format!("redb open producers recover: {e}"))?;
    let mut records: Vec<(u64, Vec<u8>)> = Vec::new();
    let iter = records_table
        .iter()
        .map_err(|e| format!("redb records iter: {e}"))?;
    for entry in iter {
        let (key, value) = entry.map_err(|e| format!("redb records entry: {e}"))?;
        let offset = key.value();
        if offset != records.len() as u64 {
            return Err("redb recovered record offset gap/order mismatch".into());
        }
        records.push((offset, value.value().to_vec()));
    }
    if records.len() % 2 != 0 {
        return Err("redb recovered record count is odd".into());
    }
    let mut recovered = Vec::new();
    let mut ledger_checks = 0usize;
    let mut expected_producer_next: HashMap<u128, ProducerMeta> = HashMap::new();
    let mut decoded_records = Vec::with_capacity(records.len());
    for (_offset, bytes) in &records {
        decoded_records.push(decode_record(bytes)?);
    }
    for pair in decoded_records.chunks(2) {
        if pair.len() != 2 {
            return Err("redb recovered incomplete pair".into());
        }
        let index = recovered.len();
        let expected_offset = 2 * index as u64;
        let recovered_message = validate_pair(&pair[0], &pair[1], expected_offset, index, cfg)?;
        let key = token_key(
            pair[0].producer_id,
            pair[0].producer_epoch,
            pair[0].sequence,
        );
        let ledger_bytes = dedup_table
            .get(key.as_slice())
            .map_err(|e| format!("redb dedup recover get: {e}"))?
            .map(|guard| guard.value().to_vec())
            .ok_or("redb dedup missing recovered outcome")?;
        let stored = parse_outcome(&ledger_bytes)?;
        if stored.digest != sha256_array(&pair[0].payload)
            || stored.message_id != pair[0].message_id
            || stored.offset != expected_offset
        {
            return Err("redb dedup outcome mismatch with recovered record".into());
        }
        ledger_checks += 1;
        let expected_meta = ProducerMeta {
            epoch: pair[0].producer_epoch,
            next_seq: pair[0].sequence + 1,
        };
        let previous = expected_producer_next.insert(pair[0].producer_id, expected_meta);
        if previous.is_some_and(|prev| {
            prev.epoch > expected_meta.epoch || prev.next_seq >= expected_meta.next_seq
        }) {
            return Err("redb recovered producer sequence order mismatch".into());
        }
        recovered.push(recovered_message);
    }
    if dedup_table
        .len()
        .map_err(|e| format!("redb dedup len: {e}"))?
        != recovered.len() as u64
    {
        return Err("redb dedup table count differs from recovered messages".into());
    }
    if producers_table
        .len()
        .map_err(|e| format!("redb producers len: {e}"))?
        != expected_producer_next.len() as u64
    {
        return Err("redb producer table count differs from recovered producers".into());
    }
    for (producer_id, expected_meta) in &expected_producer_next {
        let meta_bytes = producers_table
            .get(*producer_id)
            .map_err(|e| format!("redb producer recover get: {e}"))?
            .map(|guard| guard.value().to_vec())
            .ok_or("redb producers missing recovered producer")?;
        let meta = parse_producer_meta(&meta_bytes)?;
        if meta.epoch != expected_meta.epoch || meta.next_seq < expected_meta.next_seq {
            return Err("redb producer metadata mismatch with recovered records".into());
        }
        ledger_checks += 1;
    }
    Ok((recovered, records.len(), ledger_checks))
}

#[derive(Debug, Clone, Serialize)]
pub struct ProcIo {
    pub rchar: u64,
    pub wchar: u64,
    pub syscr: u64,
    pub syscw: u64,
    pub read_bytes: u64,
    pub write_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProcStats {
    pub rss_kb: Option<u64>,
    pub peak_rss_kb: Option<u64>,
    pub threads: Option<u64>,
    pub cpu_user_ticks: Option<u64>,
    pub cpu_system_ticks: Option<u64>,
}

pub fn proc_io() -> Option<ProcIo> {
    let text = fs::read_to_string("/proc/self/io").ok()?;
    let mut values = [0u64; 6];
    let mut seen = [false; 6];
    for line in text.lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let Ok(parsed) = value.trim().parse::<u64>() else {
            continue;
        };
        let slot = match key.trim() {
            "rchar" => 0,
            "wchar" => 1,
            "syscr" => 2,
            "syscw" => 3,
            "read_bytes" => 4,
            "write_bytes" => 5,
            _ => continue,
        };
        values[slot] = parsed;
        seen[slot] = true;
    }
    if seen.iter().any(|v| !v) {
        return None;
    }
    Some(ProcIo {
        rchar: values[0],
        wchar: values[1],
        syscr: values[2],
        syscw: values[3],
        read_bytes: values[4],
        write_bytes: values[5],
    })
}

pub fn proc_stats() -> ProcStats {
    let mut rss_kb = None;
    let mut peak_rss_kb = None;
    let mut threads = None;
    if let Ok(text) = fs::read_to_string("/proc/self/status") {
        for line in text.lines() {
            let mut fields = line.split_whitespace();
            let Some(key) = fields.next() else { continue };
            let value = fields.next().and_then(|v| v.parse::<u64>().ok());
            match key {
                "VmRSS:" => rss_kb = value,
                "VmHWM:" => peak_rss_kb = value,
                "Threads:" => threads = value,
                _ => {}
            }
        }
    }
    let mut cpu_user_ticks = None;
    let mut cpu_system_ticks = None;
    if let Ok(stat) = fs::read_to_string("/proc/self/stat")
        && let Some(end) = stat.rfind(')')
    {
        let rest: Vec<&str> = stat[end + 1..].split_whitespace().collect();
        if rest.len() >= 13 {
            cpu_user_ticks = rest[11].parse::<u64>().ok();
            cpu_system_ticks = rest[12].parse::<u64>().ok();
        }
    }
    ProcStats {
        rss_kb,
        peak_rss_kb,
        threads,
        cpu_user_ticks,
        cpu_system_ticks,
    }
}

pub fn write_ack_batch_line(
    file: &mut fs::File,
    config: &M0eConfig,
    batch: usize,
    batch_result: &BatchResult,
) -> Result<(), String> {
    let range = config.batch_range(batch);
    let mut messages = Vec::new();
    for (position, index) in range.clone().enumerate() {
        let message = config.message(index);
        messages.push(serde_json::json!({
            "message_id": message.message_id.to_string(),
            "producer_id": message.producer_id.to_string(),
            "producer_epoch": message.producer_epoch,
            "sequence": message.sequence,
            "message_offset": batch_result.offsets[position],
            "digest": hex_bytes(&message.digest),
        }));
    }
    let line = serde_json::to_vec(&serde_json::json!({
        "schema": 1,
        "batch": batch,
        "first_index": range.start,
        "count": range.len(),
        "messages": messages,
    }))
    .map_err(|e| format!("ack line encode: {e}"))?;
    file.write_all(&line)
        .and_then(|_| file.write_all(b"\n"))
        .and_then(|_| file.sync_data())
        .map_err(|e| format!("ack journal write/sync: {e}"))
}

pub fn open_ack_journal(path: &Path) -> Result<fs::File, String> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|e| format!("ack journal open: {e}"))?;
    file.sync_all()
        .map_err(|e| format!("ack journal sync: {e}"))?;
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(candidate: &str, records: usize, producers: usize, batch: usize) -> M0eConfig {
        M0eConfig {
            run: "unit".into(),
            profile: "unit".into(),
            candidate: candidate.into(),
            mode: "workload".into(),
            seed: 42,
            producers,
            records,
            payload_bytes: 64,
            batch_size: batch,
            lookup_probes: 32,
            max_outcomes: 1000,
            max_producers: 1000,
            max_segment_bytes: 64 * 1024,
            maintenance: false,
            snapshot_restore: false,
            crash_window: None,
            crash_barrier_batch: None,
        }
    }

    fn run_trace(cfg: &M0eConfig, dir: &Path) -> (Vec<RecoveredMessage>, Vec<RecoveredMessage>) {
        let (mut storage, _open_ns, _) = Storage::open_fresh(dir, cfg).unwrap();
        let mut expected = Vec::new();
        for batch in 0..cfg.batch_count() {
            let range = cfg.batch_range(batch);
            let messages: Vec<PlannedMessage> = range.clone().map(|i| cfg.message(i)).collect();
            let result = storage.commit_batch(&messages).unwrap();
            assert_eq!(result.offsets.len(), messages.len());
            assert_eq!(result.lookup_ns.len(), messages.len());
            for i in range {
                let m = cfg.message(i);
                expected.push(RecoveredMessage {
                    offset: 2 * i as u64,
                    message_id: m.message_id,
                    producer_id: m.producer_id,
                    producer_epoch: m.producer_epoch,
                    sequence: m.sequence,
                    payload_bytes: m.payload.len(),
                    digest: hex_bytes(&m.digest),
                });
            }
        }
        for i in 0..cfg.lookup_probes {
            let probe = cfg.probe(i, cfg.records).unwrap();
            let got = storage.lookup_probe(&probe).unwrap();
            assert_eq!(got.kind, probe.expected, "probe {i} kind");
            assert_eq!(got.offset, probe.expected_offset, "probe {i} offset");
        }
        drop(storage);
        let (recovered_storage, recovery) = Storage::open_existing_and_recover(dir, cfg).unwrap();
        assert_eq!(recovery.recovered, expected);
        for i in 0..cfg.lookup_probes {
            let probe = cfg.probe(i, recovery.recovered.len()).unwrap();
            let got = recovered_storage.lookup_probe(&probe).unwrap();
            assert_eq!(got.kind, probe.expected);
            assert_eq!(got.offset, probe.expected_offset);
        }
        (expected, recovery.recovered)
    }

    #[test]
    fn deterministic_trace_and_payload_identity() {
        let cfg = config(CANDIDATE_WAL, 32, 8, 4);
        let m = cfg.message(12);
        assert_eq!(m.producer_index, 4);
        assert_eq!(m.producer_id, 1004);
        assert_eq!(m.sequence, 1);
        let body = crate::payload(42, 12, 4, 64);
        assert_eq!(m.payload, body);
        let (id, publisher) = crate::payload_identity(&m.payload).unwrap();
        assert_eq!((id, publisher), (12, 4));
        assert_eq!(hex_bytes(&m.digest), crate::digest(&m.payload));
        assert_eq!(cfg.batch_count(), 8);
    }

    #[test]
    fn config_validation_rejects_invalid_bounds_and_crash_fields() {
        let mut cfg = config(CANDIDATE_WAL, 32, 8, 4);
        cfg.batch_size = 9;
        assert!(cfg.validate().is_err());
        let mut cfg = config(CANDIDATE_WAL, 32, 8, 4);
        cfg.max_outcomes = 8;
        assert!(cfg.validate().is_err());
        let mut cfg = config(CANDIDATE_WAL, 32, 8, 4);
        cfg.crash_window = Some("after_ack".into());
        assert!(cfg.validate().is_err());
        let mut cfg = config(CANDIDATE_WAL, 32, 8, 4);
        cfg.mode = "crash".into();
        cfg.crash_window = Some("before_commit".into());
        cfg.crash_barrier_batch = Some(0);
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn record_encoding_roundtrip_and_crc_negative() {
        let cfg = config(CANDIDATE_REDB, 8, 2, 2);
        let m = cfg.message(3);
        let mut bytes = encode_record(1, &m, 6);
        let decoded = decode_record(&bytes).unwrap();
        assert_eq!(decoded.kind, 1);
        assert_eq!(decoded.logical_offset, 6);
        assert_eq!(decoded.payload, m.payload);
        let last = bytes.len() - 1;
        bytes[last] ^= 0x80;
        assert!(decode_record(&bytes).is_err());
        let outcome = encode_record(2, &m, 7);
        let decoded = decode_record(&outcome).unwrap();
        assert_eq!(decoded.kind, 2);
        assert_eq!(decoded.payload, outcome_payload(6));
    }

    #[test]
    fn wal_and_redb_match_on_short_trace_and_recovery() {
        for candidate in CANDIDATES {
            let dir = tempfile::tempdir().unwrap();
            let cfg = config(candidate, 32, 8, 4);
            cfg.validate().unwrap();
            let (expected, recovered) = run_trace(&cfg, dir.path());
            assert_eq!(expected.len(), 32);
            assert_eq!(recovered.len(), 32);
        }
    }

    #[test]
    fn crash_window_recovery_prefix_and_ack_journal() {
        for candidate in CANDIDATES {
            let dir = tempfile::tempdir().unwrap();
            let mut cfg = config(candidate, 32, 8, 8);
            cfg.mode = "crash".into();
            cfg.crash_window = Some("after_commit_before_ack".into());
            cfg.crash_barrier_batch = Some(1);
            cfg.validate().unwrap();
            let (mut storage, _, _) = Storage::open_fresh(dir.path(), &cfg).unwrap();
            let mut ack = open_ack_journal(&dir.path().join("ack.tmp")).unwrap();
            let range = cfg.batch_range(0);
            let messages: Vec<PlannedMessage> = range.clone().map(|i| cfg.message(i)).collect();
            let result = storage.commit_batch(&messages).unwrap();
            write_ack_batch_line(&mut ack, &cfg, 0, &result).unwrap();
            let range = cfg.batch_range(1);
            let messages: Vec<PlannedMessage> = range.clone().map(|i| cfg.message(i)).collect();
            let result = storage.commit_batch(&messages).unwrap();
            assert_eq!(result.offsets[0], 16);
            drop(ack);
            drop(storage);
            let (recovered_storage, recovery) =
                Storage::open_existing_and_recover(dir.path(), &cfg).unwrap();
            assert_eq!(recovery.recovered.len(), 16);
            assert_eq!(recovered_storage.stats().unwrap().storage_bytes > 0, true);
            let ack_bytes = fs::read_to_string(dir.path().join("ack.tmp")).unwrap();
            assert!(ack_bytes.contains("\"batch\":0"));
            assert!(!ack_bytes.contains("\"batch\":1"));
        }
    }
}
