//! Fresh-only SQLite persistence backend of the Q2 shard state machine.
//!
//! This module is private to [`super`]. It stores the same deterministic
//! [`ShardState`] as the legacy `state.json` backend, but as canonical rows in a
//! single SQLite database. One OpenRaft `apply` batch is committed in exactly one
//! SQLite transaction: no prefix, no shared view and no completed response exists
//! before that transaction returns. A batch that cannot fit the configured bound is
//! refused before the first entry mutates memory, so a partially applied batch is
//! never published.
//!
//! The database uses the rollback journal (`PRAGMA journal_mode=DELETE`) and
//! `PRAGMA synchronous=FULL`. WAL was rejected because a corrupted WAL silently
//! reverted a committed state in the recorded probe.

use super::*;
use fs2::FileExt;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::path::Path;

/// Format version of the SQLite schema. Refused when it differs.
const DB_FORMAT: u32 = 1;
/// Marker document version written to `state.json` for the fresh backend.
const MARKER_VERSION: u16 = 2;
/// Marker format discriminant. A file with another shape is a legacy state file.
const MARKER_FORMAT: &str = "q2-fresh-sqlite";
/// Largest number of rows one apply transaction may change. Prototype value.
pub(super) const MAX_TXN_ROWS: u64 = 8192;
/// Largest canonical row bytes one apply transaction may change. Prototype value.
pub(super) const MAX_TXN_BYTES: u64 = 8 * 1024 * 1024;
/// Largest canonical logical state accepted by this backend, aligned with the
/// snapshot envelope.
pub(super) const MAX_SHARD_LOGICAL_BYTES: u64 = MAX_SNAPSHOT_BYTES as u64;

const DB_FILE: &str = "state.db";
const DB_TEMP_FILE: &str = "state.db.migrating";
const LOCK_FILE: &str = ".lock";

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct Marker {
    version: u16,
    format: String,
    identity: String,
    db_ready: bool,
}

/// One changed row group of one applied entry.
///
/// The parent records the exact rows a command changed, so a commit writes only the
/// affected rows instead of rewriting the whole state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Mutation {
    Partition(PartitionKey),
    Message(PartitionKey, u64),
    Payload(PartitionKey, u64),
    Producer(PartitionKey, ProducerKey),
    ProducerOutcome(PartitionKey, ProducerKey, u64),
    DeleteProducerOutcome(PartitionKey, ProducerKey, u64),
    Group(PartitionKey, u64),
    Sparse(PartitionKey, u64, u64),
    DeleteSparse(PartitionKey, u64, u64),
    AckOutcome(PartitionKey, u64, u64),
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct PartitionHeader {
    group_generation: u64,
    applied_count: u64,
    last_request_id: u128,
    last_metadata_epoch: u64,
    chain_digest: [u8; 32],
    incarnation: u128,
    next_logical_offset: u64,
    retained_payload_bytes: u64,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct MessageHeader {
    logical_offset: u64,
    message_id: u128,
    payload_digest: [u8; 32],
    principal: u128,
    producer_id: u128,
    producer_epoch: u64,
    sequence: u64,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct ProducerHeader {
    epoch: u64,
    next_sequence: u64,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct GroupHeader {
    generation: u64,
    cursor: u64,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct Meta {
    format: u32,
    identity: ShardGroupIdentity,
    applied: Option<LogId<ShardNodeId>>,
    membership: Option<StoredMembership<ShardNodeId, ShardNode>>,
    revision: u64,
    row_count: u64,
    logical_bytes: u64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct Provenance {
    pub(super) target: LogId<ShardNodeId>,
    pub(super) image_sha256: [u8; 32],
    pub(super) image_size: u64,
}

/// One open fresh-only SQLite store. The advisory lock is held for the machine
/// lifetime and releases when the process drops the store.
pub(super) struct SqliteStore {
    connection: std::sync::Mutex<Connection>,
    identity: ShardGroupIdentity,
    _lock: File,
    row_count: u64,
    logical_bytes: u64,
    failed: bool,
}

fn store_error(verb: ErrorVerb, message: impl Into<String>) -> StorageError<ShardNodeId> {
    storage_error(ErrorSubject::StateMachine, verb, invalid(message.into()))
}

fn sql_error(verb: ErrorVerb, error: impl std::fmt::Display) -> StorageError<ShardNodeId> {
    store_error(verb, format!("sqlite state store: {error}"))
}

/// Controlled transaction fault. Compiled only into the `fault-injection` build.
#[cfg(feature = "fault-injection")]
fn take_fault() -> Option<String> {
    let directory = std::env::var_os("ROVQET_Q2_STORE_FAULT_DIR")?;
    let node = std::env::var("ROVQET_Q2_STORE_NODE").unwrap_or_else(|_| "any".to_string());
    let path = Path::new(&directory).join(format!("fault-{node}"));
    let stage = std::fs::read_to_string(&path).ok()?.trim().to_string();
    let _ = std::fs::remove_file(&path);
    Some(stage)
}

#[cfg(not(feature = "fault-injection"))]
fn take_fault() -> Option<String> {
    None
}

/// Deterministic, parent-controlled kill point. The process writes a reached marker
/// and waits until the parent kills it. The default build compiles this away.
fn barrier(stage: &str) {
    #[cfg(feature = "fault-injection")]
    {
        let Ok(directory) = std::env::var("ROVQET_Q2_STORE_BARRIER_DIR") else {
            return;
        };
        let stage_file = Path::new(&directory).join("stage");
        let requested = match std::fs::read_to_string(&stage_file) {
            Ok(value) => value.trim().to_string(),
            Err(_) => return,
        };
        if requested != stage {
            return;
        }
        if let Ok(node) = std::env::var("ROVQET_Q2_STORE_NODE") {
            if let Ok(target) = std::env::var("ROVQET_Q2_STORE_BARRIER_NODE") {
                if node != target {
                    return;
                }
            }
        }
        if std::fs::create_dir_all(&directory).is_err() {
            return;
        }
        let marker = Path::new(&directory).join(format!("reached-{stage}"));
        let _ = std::fs::write(&marker, b"reached\n");
        loop {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
    #[cfg(not(feature = "fault-injection"))]
    {
        let _ = stage;
    }
}

fn write_marker(path: &Path, marker: &Marker) -> Result<(), StorageError<ShardNodeId>> {
    let body = serde_json::to_vec(marker)
        .map_err(|error| store_error(ErrorVerb::Write, format!("marker encode: {error}")))?;
    write_atomic(path, &body, Target::State, None)
}

fn read_marker(path: &Path) -> Result<Option<Marker>, StorageError<ShardNodeId>> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(store_error(ErrorVerb::Read, error.to_string())),
    };
    let value: serde_json::Value = serde_json::from_slice(&bytes).map_err(|error| {
        store_error(
            ErrorVerb::Read,
            format!("state.json is neither a legacy state nor a v2 marker: {error}"),
        )
    })?;
    if value.get("format").and_then(|value| value.as_str()) != Some(MARKER_FORMAT) {
        return Err(store_error(
            ErrorVerb::Read,
            "fresh-sqlite refuses a legacy state.json before any write",
        ));
    }
    let marker: Marker = serde_json::from_value(value)
        .map_err(|error| store_error(ErrorVerb::Read, format!("marker decode: {error}")))?;
    if marker.version != MARKER_VERSION {
        return Err(store_error(
            ErrorVerb::Read,
            format!("unsupported Q2 state marker version {}", marker.version),
        ));
    }
    Ok(Some(marker))
}

fn sync_directory(path: &Path) -> Result<(), StorageError<ShardNodeId>> {
    std::fs::File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| store_error(ErrorVerb::Write, error.to_string()))
}

fn schema(connection: &Connection) -> Result<(), StorageError<ShardNodeId>> {
    connection
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS meta (
                 id INTEGER PRIMARY KEY CHECK (id = 1),
                 document BLOB NOT NULL,
                 checksum BLOB NOT NULL
             );
             CREATE TABLE IF NOT EXISTS partitions (
                 key BLOB PRIMARY KEY,
                 value BLOB NOT NULL,
                 checksum BLOB NOT NULL
             );
             CREATE TABLE IF NOT EXISTS messages (
                 partition BLOB NOT NULL,
                 offset BLOB NOT NULL,
                 value BLOB NOT NULL,
                 checksum BLOB NOT NULL,
                 PRIMARY KEY (partition, offset)
             );
             CREATE TABLE IF NOT EXISTS payloads (
                 partition BLOB NOT NULL,
                 offset BLOB NOT NULL,
                 value BLOB NOT NULL,
                 checksum BLOB NOT NULL,
                 PRIMARY KEY (partition, offset)
             );
             CREATE TABLE IF NOT EXISTS producers (
                 partition BLOB NOT NULL,
                 producer BLOB NOT NULL,
                 value BLOB NOT NULL,
                 checksum BLOB NOT NULL,
                 PRIMARY KEY (partition, producer)
             );
             CREATE TABLE IF NOT EXISTS producer_outcomes (
                 partition BLOB NOT NULL,
                 producer BLOB NOT NULL,
                 sequence BLOB NOT NULL,
                 value BLOB NOT NULL,
                 checksum BLOB NOT NULL,
                 PRIMARY KEY (partition, producer, sequence)
             );
             CREATE TABLE IF NOT EXISTS groups (
                 partition BLOB NOT NULL,
                 group_id BLOB NOT NULL,
                 value BLOB NOT NULL,
                 checksum BLOB NOT NULL,
                 PRIMARY KEY (partition, group_id)
             );
             CREATE TABLE IF NOT EXISTS sparse_acks (
                 partition BLOB NOT NULL,
                 group_id BLOB NOT NULL,
                 offset BLOB NOT NULL,
                 value BLOB NOT NULL,
                 checksum BLOB NOT NULL,
                 PRIMARY KEY (partition, group_id, offset)
             );
             CREATE TABLE IF NOT EXISTS ack_outcomes (
                 partition BLOB NOT NULL,
                 group_id BLOB NOT NULL,
                 offset BLOB NOT NULL,
                 value BLOB NOT NULL,
                 checksum BLOB NOT NULL,
                 PRIMARY KEY (partition, group_id, offset)
             );
             CREATE TABLE IF NOT EXISTS provenance (
                 id INTEGER PRIMARY KEY CHECK (id = 1),
                 document BLOB NOT NULL,
                 image BLOB NOT NULL,
                 checksum BLOB NOT NULL
             );",
        )
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    connection
        .execute("PRAGMA user_version = 1", [])
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    Ok(())
}

fn configure(connection: &Connection) -> Result<(), StorageError<ShardNodeId>> {
    connection
        .busy_timeout(std::time::Duration::from_secs(5))
        .map_err(|error| sql_error(ErrorVerb::Read, error))?;
    connection
        .execute_batch("PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;")
        .map_err(|error| sql_error(ErrorVerb::Read, error))?;
    let journal: String = connection
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .map_err(|error| sql_error(ErrorVerb::Read, error))?;
    if !journal.eq_ignore_ascii_case("delete") {
        return Err(store_error(
            ErrorVerb::Read,
            format!("fresh-sqlite requires journal_mode=DELETE, got {journal}"),
        ));
    }
    let synchronous: i64 = connection
        .query_row("PRAGMA synchronous", [], |row| row.get(0))
        .map_err(|error| sql_error(ErrorVerb::Read, error))?;
    if synchronous != 2 {
        return Err(store_error(
            ErrorVerb::Read,
            format!("fresh-sqlite requires synchronous=FULL, got {synchronous}"),
        ));
    }
    let user_version: i64 = connection
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(|error| sql_error(ErrorVerb::Read, error))?;
    if user_version != DB_FORMAT as i64 {
        return Err(store_error(
            ErrorVerb::Read,
            format!("unsupported Q2 state database format {user_version}"),
        ));
    }
    Ok(())
}

fn lock(directory: &Path) -> Result<File, StorageError<ShardNodeId>> {
    std::fs::create_dir_all(directory)
        .map_err(|error| store_error(ErrorVerb::Write, error.to_string()))?;
    let path = directory.join(LOCK_FILE);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .map_err(|error| store_error(ErrorVerb::Write, error.to_string()))?;
    file.try_lock_exclusive().map_err(|error| {
        store_error(
            ErrorVerb::Write,
            format!("Q2 state directory is already locked: {error}"),
        )
    })?;
    Ok(file)
}

fn seed_meta(
    connection: &Connection,
    identity: ShardGroupIdentity,
) -> Result<(), StorageError<ShardNodeId>> {
    let meta = Meta {
        format: DB_FORMAT,
        identity,
        applied: None,
        membership: None,
        revision: 0,
        row_count: 0,
        logical_bytes: 0,
    };
    let document = serde_json::to_vec(&meta)
        .map_err(|error| store_error(ErrorVerb::Write, format!("meta encode: {error}")))?;
    let checksum = sha256(&document);
    connection
        .execute(
            "INSERT INTO meta(id, document, checksum) VALUES (1, ?1, ?2)",
            params![document, checksum.to_vec()],
        )
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    Ok(())
}

fn create_database(
    path: &Path,
    identity: ShardGroupIdentity,
) -> Result<(), StorageError<ShardNodeId>> {
    let connection = Connection::open(path).map_err(|error| sql_error(ErrorVerb::Write, error))?;
    configure_fresh(&connection)?;
    connection
        .execute_batch("PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;")
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    schema(&connection)?;
    seed_meta(&connection, identity)?;
    connection
        .close()
        .map_err(|(_, error)| sql_error(ErrorVerb::Write, error))?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|error| store_error(ErrorVerb::Write, error.to_string()))?;
    file.sync_all()
        .map_err(|error| store_error(ErrorVerb::Write, error.to_string()))?;
    Ok(())
}

fn configure_fresh(connection: &Connection) -> Result<(), StorageError<ShardNodeId>> {
    connection
        .execute_batch("PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;")
        .map_err(|error| sql_error(ErrorVerb::Write, error))
}

/// Opens (or, only for a brand-new directory, initializes) the fresh-only store.
///
/// `committed_log` must be true when the Raft directory already carries entries or a
/// purge point: a committed log is never a fresh state. All legacy artifacts are
/// refused before the marker or database is created.
pub(super) fn open(
    directory: &Path,
    identity: ShardGroupIdentity,
    committed_log: bool,
) -> Result<(SqliteStore, ShardState), StorageError<ShardNodeId>> {
    let lock = lock(directory)?;
    let marker_path = directory.join(STATE_FILE);
    let db_path = directory.join(DB_FILE);
    let temp_path = directory.join(DB_TEMP_FILE);
    let marker = read_marker(&marker_path)?;

    match marker {
        None => {
            if db_path.exists() || temp_path.exists() {
                return Err(store_error(
                    ErrorVerb::Read,
                    "fresh-sqlite refuses a database without a v2 marker",
                ));
            }
            if directory.join(SNAPSHOT_FILE).exists() || directory.join(SNAPSHOT_META_FILE).exists()
            {
                return Err(store_error(
                    ErrorVerb::Read,
                    "fresh-sqlite refuses an existing legacy snapshot directory",
                ));
            }
            if committed_log {
                return Err(store_error(
                    ErrorVerb::Read,
                    "fresh-sqlite refuses a directory with a committed Raft log",
                ));
            }
            let marker = Marker {
                version: MARKER_VERSION,
                format: MARKER_FORMAT.to_string(),
                identity: identity.render(),
                db_ready: false,
            };
            write_marker(&marker_path, &marker)?;
            create_database(&temp_path, identity)?;
            std::fs::rename(&temp_path, &db_path)
                .map_err(|error| store_error(ErrorVerb::Write, error.to_string()))?;
            sync_directory(directory)?;
            write_marker(
                &marker_path,
                &Marker {
                    db_ready: true,
                    ..marker
                },
            )?;
        }
        Some(marker) => {
            if marker.identity != identity.render() {
                return Err(store_error(
                    ErrorVerb::Read,
                    "Q2 state marker identity mismatch",
                ));
            }
            if marker.db_ready {
                if !db_path.exists() {
                    return Err(store_error(
                        ErrorVerb::Read,
                        "Q2 state marker says ready but state.db is missing",
                    ));
                }
            } else if db_path.exists() {
                let connection = Connection::open(&db_path)
                    .map_err(|error| sql_error(ErrorVerb::Read, error))?;
                let empty = database_is_empty(&connection)?;
                connection
                    .close()
                    .map_err(|(_, error)| sql_error(ErrorVerb::Read, error))?;
                if !empty {
                    return Err(store_error(
                        ErrorVerb::Read,
                        "Q2 state marker is not ready but the database is not empty",
                    ));
                }
            } else if temp_path.exists() {
                let connection = Connection::open(&temp_path)
                    .map_err(|error| sql_error(ErrorVerb::Read, error))?;
                let empty = database_is_empty(&connection)?;
                connection
                    .close()
                    .map_err(|(_, error)| sql_error(ErrorVerb::Read, error))?;
                if !empty {
                    return Err(store_error(
                        ErrorVerb::Read,
                        "unfinished Q2 database marker is not empty",
                    ));
                }
                std::fs::rename(&temp_path, &db_path)
                    .map_err(|error| store_error(ErrorVerb::Write, error.to_string()))?;
                sync_directory(directory)?;
            } else {
                create_database(&temp_path, identity)?;
                std::fs::rename(&temp_path, &db_path)
                    .map_err(|error| store_error(ErrorVerb::Write, error.to_string()))?;
                sync_directory(directory)?;
            }
            if !marker.db_ready {
                write_marker(
                    &marker_path,
                    &Marker {
                        db_ready: true,
                        ..marker
                    },
                )?;
            }
        }
    }

    let connection =
        Connection::open(&db_path).map_err(|error| sql_error(ErrorVerb::Read, error))?;
    configure(&connection)?;
    integrity(&connection)?;
    let state = load_state(&connection, identity)?;
    let (row_count, logical_bytes) = load_meta_counters(&connection)?;
    Ok((
        SqliteStore {
            connection: std::sync::Mutex::new(connection),
            identity,
            _lock: lock,
            row_count,
            logical_bytes,
            failed: false,
        },
        state,
    ))
}

fn database_is_empty(connection: &Connection) -> Result<bool, StorageError<ShardNodeId>> {
    let table: Option<i64> = connection
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='meta'",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| sql_error(ErrorVerb::Read, error))?;
    if table.unwrap_or(0) == 0 {
        return Ok(true);
    }
    let applied: Option<Vec<u8>> = connection
        .query_row("SELECT document FROM meta WHERE id = 1", [], |row| {
            row.get(0)
        })
        .optional()
        .map_err(|error| sql_error(ErrorVerb::Read, error))?;
    let Some(document) = applied else {
        return Ok(true);
    };
    let meta: Meta = serde_json::from_slice(&document)
        .map_err(|error| store_error(ErrorVerb::Read, format!("meta decode: {error}")))?;
    Ok(meta.applied.is_none() && meta.row_count == 0)
}

fn integrity(connection: &Connection) -> Result<(), StorageError<ShardNodeId>> {
    let result: String = connection
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .map_err(|error| sql_error(ErrorVerb::Read, error))?;
    if result != "ok" {
        return Err(store_error(
            ErrorVerb::Read,
            format!("sqlite integrity_check failed: {result}"),
        ));
    }
    Ok(())
}

fn load_meta(connection: &Connection) -> Result<Meta, StorageError<ShardNodeId>> {
    let (document, checksum): (Vec<u8>, Vec<u8>) = connection
        .query_row(
            "SELECT document, checksum FROM meta WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|error| sql_error(ErrorVerb::Read, error))?;
    if checksum.as_slice() != sha256(&document) {
        return Err(store_error(ErrorVerb::Read, "meta checksum mismatch"));
    }
    let meta: Meta = serde_json::from_slice(&document)
        .map_err(|error| store_error(ErrorVerb::Read, format!("meta decode: {error}")))?;
    if meta.format != DB_FORMAT {
        return Err(store_error(
            ErrorVerb::Read,
            format!("unsupported meta format {}", meta.format),
        ));
    }
    Ok(meta)
}

fn load_meta_counters(connection: &Connection) -> Result<(u64, u64), StorageError<ShardNodeId>> {
    let meta = load_meta(connection)?;
    Ok((meta.row_count, meta.logical_bytes))
}

fn partition_bytes(key: &PartitionKey) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(20);
    bytes.extend_from_slice(&key.tenant_id.to_be_bytes());
    bytes.extend_from_slice(&key.topic_id.to_be_bytes());
    bytes.extend_from_slice(&key.partition_id.to_be_bytes());
    bytes
}

fn parse_partition(bytes: &[u8]) -> Result<PartitionKey, String> {
    if bytes.len() != 20 {
        return Err(format!(
            "partition key has {} bytes, expected 20",
            bytes.len()
        ));
    }
    Ok(PartitionKey {
        tenant_id: u64::from_be_bytes(bytes[0..8].try_into().expect("slice")),
        topic_id: u64::from_be_bytes(bytes[8..16].try_into().expect("slice")),
        partition_id: u32::from_be_bytes(bytes[16..20].try_into().expect("slice")),
    })
}

fn producer_bytes(key: &ProducerKey) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(32);
    bytes.extend_from_slice(&key.principal.to_be_bytes());
    bytes.extend_from_slice(&key.producer_id.to_be_bytes());
    bytes
}

fn parse_producer(bytes: &[u8]) -> Result<ProducerKey, String> {
    if bytes.len() != 32 {
        return Err(format!(
            "producer key has {} bytes, expected 32",
            bytes.len()
        ));
    }
    Ok(ProducerKey {
        principal: u128::from_be_bytes(bytes[0..16].try_into().expect("slice")),
        producer_id: u128::from_be_bytes(bytes[16..32].try_into().expect("slice")),
    })
}

fn u64_bytes(value: u64) -> [u8; 8] {
    value.to_be_bytes()
}

fn parse_u64(bytes: &[u8]) -> Result<u64, String> {
    if bytes.len() != 8 {
        return Err(format!("u64 key has {} bytes, expected 8", bytes.len()));
    }
    Ok(u64::from_be_bytes(bytes.try_into().expect("slice")))
}

fn row_checksum(tag: &[u8], parts: &[&[u8]], value: &[u8]) -> [u8; 32] {
    let mut preimage = Vec::with_capacity(tag.len() + value.len() + 64);
    preimage.extend_from_slice(tag);
    for part in parts {
        preimage.extend_from_slice(part);
    }
    preimage.extend_from_slice(value);
    sha256(&preimage)
}

fn verified_bytes(
    tag: &[u8],
    parts: &[&[u8]],
    value: Vec<u8>,
    checksum: Vec<u8>,
) -> Result<Vec<u8>, String> {
    if checksum.len() != 32 {
        return Err(format!("{tag:?} row checksum has {} bytes", checksum.len()));
    }
    if row_checksum(tag, parts, &value)[..] != checksum[..] {
        return Err(format!("{tag:?} row checksum mismatch"));
    }
    Ok(value)
}

fn load_state(
    connection: &Connection,
    identity: ShardGroupIdentity,
) -> Result<ShardState, StorageError<ShardNodeId>> {
    let meta = load_meta(connection)?;
    if meta.identity != identity {
        return Err(store_error(
            ErrorVerb::Read,
            "Q2 state database identity mismatch",
        ));
    }
    let mut state = ShardState::new(identity);
    state.last_applied = meta.applied;
    state.membership = meta.membership.clone();
    state.revision = meta.revision;

    let mut partitions: BTreeMap<Vec<u8>, PartitionState> = BTreeMap::new();
    {
        let mut statement = connection
            .prepare("SELECT key, value, checksum FROM partitions ORDER BY key")
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                ))
            })
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        for row in rows {
            let (key, value, checksum) = row.map_err(|error| sql_error(ErrorVerb::Read, error))?;
            let value = verified_bytes(b"partitions", &[&key], value, checksum)
                .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
            let header: PartitionHeader = serde_json::from_slice(&value).map_err(|error| {
                store_error(ErrorVerb::Read, format!("partition decode: {error}"))
            })?;
            let key = parse_partition(&key)
                .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
            partitions.insert(
                partition_bytes(&key),
                PartitionState {
                    group_generation: header.group_generation,
                    groups: BTreeMap::new(),
                    applied_count: header.applied_count,
                    last_request_id: header.last_request_id,
                    last_metadata_epoch: header.last_metadata_epoch,
                    chain_digest: header.chain_digest,
                    incarnation: header.incarnation,
                    next_logical_offset: header.next_logical_offset,
                    messages: Vec::new(),
                    producers: BTreeMap::new(),
                    retained_payload_bytes: header.retained_payload_bytes,
                },
            );
        }
    }

    let mut messages: BTreeMap<(Vec<u8>, u64), MessageHeader> = BTreeMap::new();
    {
        let mut statement = connection
            .prepare("SELECT partition, offset, value, checksum FROM messages")
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                ))
            })
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        for row in rows {
            let (partition, offset, value, checksum) =
                row.map_err(|error| sql_error(ErrorVerb::Read, error))?;
            let value = verified_bytes(b"messages", &[&partition, &offset], value, checksum)
                .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
            let header: MessageHeader = serde_json::from_slice(&value).map_err(|error| {
                store_error(ErrorVerb::Read, format!("message decode: {error}"))
            })?;
            let offset = parse_u64(&offset)
                .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
            if !partitions.contains_key(&partition) {
                return Err(store_error(
                    ErrorVerb::Read,
                    format!(
                        "message row for unknown partition {}",
                        parse_partition(&partition)
                            .map(|key| key.to_string())
                            .unwrap_or_default()
                    ),
                ));
            }
            messages.insert((partition, offset), header);
        }
    }

    let mut payloads: BTreeMap<(Vec<u8>, u64), Vec<u8>> = BTreeMap::new();
    {
        let mut statement = connection
            .prepare("SELECT partition, offset, value, checksum FROM payloads")
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                ))
            })
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        for row in rows {
            let (partition, offset, value, checksum) =
                row.map_err(|error| sql_error(ErrorVerb::Read, error))?;
            let value = verified_bytes(b"payloads", &[&partition, &offset], value, checksum)
                .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
            let offset = parse_u64(&offset)
                .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
            payloads.insert((partition, offset), value);
        }
    }

    for (key, mut partition) in partitions {
        let key_text = parse_partition(&key)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let mut expected = 0u64;
        loop {
            let Some(header) = messages.remove(&(key.clone(), expected)) else {
                break;
            };
            if header.logical_offset != expected {
                return Err(store_error(
                    ErrorVerb::Read,
                    format!(
                        "message offset {} is stored at {expected}",
                        header.logical_offset
                    ),
                ));
            }
            let payload = payloads.remove(&(key.clone(), expected)).ok_or_else(|| {
                store_error(
                    ErrorVerb::Read,
                    format!("message {key_text}:{expected} has no payload row"),
                )
            })?;
            if sha256(&payload) != header.payload_digest {
                return Err(store_error(
                    ErrorVerb::Read,
                    format!("message {key_text}:{expected} payload digest mismatch"),
                ));
            }
            partition.messages.push(CommittedMessage {
                logical_offset: header.logical_offset,
                message_id: header.message_id,
                payload_digest: header.payload_digest,
                payload,
                principal: header.principal,
                producer_id: header.producer_id,
                producer_epoch: header.producer_epoch,
                sequence: header.sequence,
            });
            expected = expected.saturating_add(1);
        }
        if !messages.keys().any(|(partition, _)| partition == &key) {
            // all messages of this partition were consumed
        } else {
            return Err(store_error(
                ErrorVerb::Read,
                format!("partition {key_text} has a non-contiguous message offset"),
            ));
        }
        if partition.next_logical_offset != partition.messages.len() as u64 {
            return Err(store_error(
                ErrorVerb::Read,
                format!(
                    "partition {key_text} next offset {} differs from {} messages",
                    partition.next_logical_offset,
                    partition.messages.len()
                ),
            ));
        }
        let retained: u64 = partition
            .messages
            .iter()
            .map(|message| message.payload.len() as u64)
            .sum();
        if retained != partition.retained_payload_bytes {
            return Err(store_error(
                ErrorVerb::Read,
                format!(
                    "partition {key_text} retained bytes {} differ from {retained}",
                    partition.retained_payload_bytes
                ),
            ));
        }
        state.partitions.insert(key_text, partition);
    }
    if !messages.is_empty() || !payloads.is_empty() {
        return Err(store_error(
            ErrorVerb::Read,
            "orphan message or payload rows",
        ));
    }

    load_producers(connection, &mut state)?;
    load_groups(connection, &mut state)?;

    for (key, partition) in &state.partitions {
        validate_committed_messages(key, partition)
            .map_err(|error| store_error(ErrorVerb::Read, format!("partition {key}: {error}")))?;
    }
    let (rows, bytes) = count_rows(connection)?;
    if rows != meta.row_count || bytes != meta.logical_bytes {
        return Err(store_error(
            ErrorVerb::Read,
            format!(
                "logical counters differ: meta {}/{} rows/bytes, table {rows}/{bytes}",
                meta.row_count, meta.logical_bytes
            ),
        ));
    }
    Ok(state)
}

fn load_producers(
    connection: &Connection,
    state: &mut ShardState,
) -> Result<(), StorageError<ShardNodeId>> {
    let mut rows = Vec::new();
    {
        let mut statement = connection
            .prepare("SELECT partition, producer, value, checksum FROM producers")
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        let mapped = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                ))
            })
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        for row in mapped {
            rows.push(row.map_err(|error| sql_error(ErrorVerb::Read, error))?);
        }
    }
    for (partition, producer, value, checksum) in rows {
        let value = verified_bytes(b"producers", &[&partition, &producer], value, checksum)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let header: ProducerHeader = serde_json::from_slice(&value)
            .map_err(|error| store_error(ErrorVerb::Read, format!("producer decode: {error}")))?;
        let key = parse_partition(&partition)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let producer = parse_producer(&producer)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let target = state.partitions.get_mut(&key).ok_or_else(|| {
            store_error(
                ErrorVerb::Read,
                format!("producer row for unknown partition {key}"),
            )
        })?;
        target.producers.insert(
            producer,
            ProducerState {
                epoch: header.epoch,
                next_sequence: header.next_sequence,
                outcomes: BTreeMap::new(),
            },
        );
    }

    let mut outcomes = Vec::new();
    {
        let mut statement = connection
            .prepare("SELECT partition, producer, sequence, value, checksum FROM producer_outcomes")
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        let mapped = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                    row.get::<_, Vec<u8>>(4)?,
                ))
            })
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        for row in mapped {
            outcomes.push(row.map_err(|error| sql_error(ErrorVerb::Read, error))?);
        }
    }
    for (partition, producer, sequence, value, checksum) in outcomes {
        let value = verified_bytes(
            b"producer_outcomes",
            &[&partition, &producer, &sequence],
            value,
            checksum,
        )
        .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let outcome: ProducerOutcome = serde_json::from_slice(&value).map_err(|error| {
            store_error(ErrorVerb::Read, format!("producer outcome decode: {error}"))
        })?;
        let key = parse_partition(&partition)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let producer = parse_producer(&producer)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let sequence = parse_u64(&sequence)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let target = state.partitions.get_mut(&key).ok_or_else(|| {
            store_error(
                ErrorVerb::Read,
                format!("producer outcome row for unknown partition {key}"),
            )
        })?;
        let producer_state = target.producers.get_mut(&producer).ok_or_else(|| {
            store_error(
                ErrorVerb::Read,
                format!("producer outcome row for unknown producer {producer}"),
            )
        })?;
        if sequence >= producer_state.next_sequence {
            return Err(store_error(
                ErrorVerb::Read,
                format!("producer outcome {producer}:{sequence} is not below next_sequence"),
            ));
        }
        if outcome.logical_offset >= target.next_logical_offset {
            return Err(store_error(
                ErrorVerb::Read,
                format!("producer outcome {producer}:{sequence} names an uncommitted offset"),
            ));
        }
        producer_state.outcomes.insert(sequence, outcome);
    }
    Ok(())
}

fn load_groups(
    connection: &Connection,
    state: &mut ShardState,
) -> Result<(), StorageError<ShardNodeId>> {
    let mut groups = Vec::new();
    {
        let mut statement = connection
            .prepare("SELECT partition, group_id, value, checksum FROM groups")
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        let mapped = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                ))
            })
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        for row in mapped {
            groups.push(row.map_err(|error| sql_error(ErrorVerb::Read, error))?);
        }
    }
    for (partition, group_id, value, checksum) in groups {
        let value = verified_bytes(b"groups", &[&partition, &group_id], value, checksum)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let header: GroupHeader = serde_json::from_slice(&value)
            .map_err(|error| store_error(ErrorVerb::Read, format!("group decode: {error}")))?;
        let key = parse_partition(&partition)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let group_id = parse_u64(&group_id)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let target = state.partitions.get_mut(&key).ok_or_else(|| {
            store_error(
                ErrorVerb::Read,
                format!("group row for unknown partition {key}"),
            )
        })?;
        if header.cursor > target.next_logical_offset {
            return Err(store_error(
                ErrorVerb::Read,
                format!("group {group_id} cursor exceeds the committed offset"),
            ));
        }
        target.groups.insert(
            group_id,
            ReplicatedGroupState {
                generation: header.generation,
                cursor: header.cursor,
                sparse_acks: BTreeSet::new(),
                outcomes: BTreeMap::new(),
            },
        );
    }

    let mut sparse = Vec::new();
    {
        let mut statement = connection
            .prepare("SELECT partition, group_id, offset, value, checksum FROM sparse_acks")
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        let mapped = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                    row.get::<_, Vec<u8>>(4)?,
                ))
            })
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        for row in mapped {
            sparse.push(row.map_err(|error| sql_error(ErrorVerb::Read, error))?);
        }
    }
    for (partition, group_id, offset, value, checksum) in sparse {
        verified_bytes(
            b"sparse_acks",
            &[&partition, &group_id, &offset],
            value,
            checksum,
        )
        .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let key = parse_partition(&partition)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let group_id = parse_u64(&group_id)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let offset =
            parse_u64(&offset).map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let target = state.partitions.get_mut(&key).ok_or_else(|| {
            store_error(
                ErrorVerb::Read,
                format!("sparse ACK row for unknown partition {key}"),
            )
        })?;
        let group = target.groups.get_mut(&group_id).ok_or_else(|| {
            store_error(
                ErrorVerb::Read,
                format!("sparse ACK row for unknown group {group_id}"),
            )
        })?;
        if offset < group.cursor || offset >= target.next_logical_offset {
            return Err(store_error(
                ErrorVerb::Read,
                format!("sparse ACK {group_id}:{offset} is outside the committed range"),
            ));
        }
        group.sparse_acks.insert(offset);
    }

    let mut outcomes = Vec::new();
    {
        let mut statement = connection
            .prepare("SELECT partition, group_id, offset, value, checksum FROM ack_outcomes")
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        let mapped = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                    row.get::<_, Vec<u8>>(4)?,
                ))
            })
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        for row in mapped {
            outcomes.push(row.map_err(|error| sql_error(ErrorVerb::Read, error))?);
        }
    }
    for (partition, group_id, offset, value, checksum) in outcomes {
        let value = verified_bytes(
            b"ack_outcomes",
            &[&partition, &group_id, &offset],
            value,
            checksum,
        )
        .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let outcome: CommittedAck = serde_json::from_slice(&value).map_err(|error| {
            store_error(ErrorVerb::Read, format!("ACK outcome decode: {error}"))
        })?;
        let key = parse_partition(&partition)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let group_id = parse_u64(&group_id)
            .map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let offset =
            parse_u64(&offset).map_err(|error| store_error(ErrorVerb::Read, error.to_string()))?;
        let target = state.partitions.get_mut(&key).ok_or_else(|| {
            store_error(
                ErrorVerb::Read,
                format!("ACK outcome row for unknown partition {key}"),
            )
        })?;
        let group = target.groups.get_mut(&group_id).ok_or_else(|| {
            store_error(
                ErrorVerb::Read,
                format!("ACK outcome row for unknown group {group_id}"),
            )
        })?;
        if offset >= target.next_logical_offset {
            return Err(store_error(
                ErrorVerb::Read,
                format!("ACK outcome {group_id}:{offset} names an uncommitted offset"),
            ));
        }
        group.outcomes.insert(offset, outcome);
    }
    for (key, partition) in &state.partitions {
        for (group_id, group) in &partition.groups {
            if group.sparse_acks.contains(&group.cursor) {
                return Err(store_error(
                    ErrorVerb::Read,
                    format!("group {group_id} of {key} has a sparse ACK at its cursor"),
                ));
            }
        }
    }
    Ok(())
}

fn count_rows(connection: &Connection) -> Result<(u64, u64), StorageError<ShardNodeId>> {
    let mut rows = 0u64;
    let mut bytes = 0u64;
    for table in [
        "partitions",
        "messages",
        "payloads",
        "producers",
        "producer_outcomes",
        "groups",
        "sparse_acks",
        "ack_outcomes",
    ] {
        let mut statement = connection
            .prepare(&format!("SELECT value, checksum FROM {table}"))
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        let mapped = statement
            .query_map([], |row| {
                Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?))
            })
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        for row in mapped {
            let (value, checksum) = row.map_err(|error| sql_error(ErrorVerb::Read, error))?;
            rows = rows.saturating_add(1);
            bytes = bytes
                .saturating_add(value.len() as u64)
                .saturating_add(checksum.len() as u64);
        }
    }
    // Key bytes are not recoverable from this query; add them from each table's key
    // columns so the startup recomputation matches the transactional accounting.
    for (table, key_columns) in [
        ("partitions", vec!["key"]),
        ("messages", vec!["partition", "offset"]),
        ("payloads", vec!["partition", "offset"]),
        ("producers", vec!["partition", "producer"]),
        (
            "producer_outcomes",
            vec!["partition", "producer", "sequence"],
        ),
        ("groups", vec!["partition", "group_id"]),
        ("sparse_acks", vec!["partition", "group_id", "offset"]),
        ("ack_outcomes", vec!["partition", "group_id", "offset"]),
    ] {
        let mut statement = connection
            .prepare(&format!("SELECT {} FROM {table}", key_columns.join(", ")))
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        let mapped = statement
            .query_map([], |row| {
                let mut length = 0usize;
                for index in 0..key_columns.len() {
                    let part: Vec<u8> = row.get(index)?;
                    length += part.len();
                }
                Ok(length as u64)
            })
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        for row in mapped {
            bytes = bytes.saturating_add(row.map_err(|error| sql_error(ErrorVerb::Read, error))?);
        }
    }
    Ok((rows, bytes))
}

impl SqliteStore {
    /// Commits one whole OpenRaft apply batch in one transaction. A failure leaves the
    /// database at the previous committed prefix and poisons this store: the route is
    /// fenced and never publishes the in-memory result.
    pub(super) fn commit(
        &mut self,
        state: &ShardState,
        mutations: &[Mutation],
    ) -> Result<(u64, u64), StorageError<ShardNodeId>> {
        if self.failed {
            return Err(store_error(
                ErrorVerb::Write,
                "Q2 sqlite store is fenced after an earlier commit failure",
            ));
        }
        let prior_rows = self.row_count;
        let prior_bytes = self.logical_bytes;
        let result = self.commit_inner(state, mutations).map(|()| {
            (
                self.row_count.abs_diff(prior_rows),
                self.logical_bytes.abs_diff(prior_bytes),
            )
        });
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn commit_inner(
        &mut self,
        state: &ShardState,
        mutations: &[Mutation],
    ) -> Result<(), StorageError<ShardNodeId>> {
        let connection = self
            .connection
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| sql_error(ErrorVerb::Write, error))?;
        let mut rows = self.row_count as i64;
        let mut bytes = self.logical_bytes as i64;
        for mutation in mutations {
            apply_mutation(&transaction, state, mutation, &mut rows, &mut bytes)?;
        }
        if rows < 0 || bytes < 0 {
            return Err(store_error(
                ErrorVerb::Write,
                "Q2 sqlite row accounting underflow",
            ));
        }
        let meta = Meta {
            format: DB_FORMAT,
            identity: self.identity,
            applied: state.last_applied,
            membership: state.membership.clone(),
            revision: state.revision,
            row_count: rows as u64,
            logical_bytes: bytes as u64,
        };
        write_meta(&transaction, &meta)?;
        let fault = take_fault();
        if fault.as_deref() == Some("apply_before_commit") {
            return Err(store_error(
                ErrorVerb::Write,
                "injected Q2 apply failure before commit",
            ));
        }
        barrier("apply_before_commit");
        transaction
            .commit()
            .map_err(|error| sql_error(ErrorVerb::Write, error))?;
        barrier("apply_after_commit");
        if fault.as_deref() == Some("apply_after_commit") {
            return Err(store_error(
                ErrorVerb::Write,
                "injected Q2 apply failure after commit (outcome uncertain)",
            ));
        }
        self.row_count = rows as u64;
        self.logical_bytes = bytes as u64;
        Ok(())
    }

    /// Installs a validated snapshot and its provenance in one transaction. The image
    /// is stored in the same commit as the applied full `LogId`, membership and
    /// revision, so a crash can always recover the exact image that was activated.
    pub(super) fn install(
        &mut self,
        state: &ShardState,
        meta: &SnapshotMeta<ShardNodeId, ShardNode>,
        image: &[u8],
    ) -> Result<(), StorageError<ShardNodeId>> {
        if self.failed {
            return Err(store_error(
                ErrorVerb::Write,
                "Q2 sqlite store is fenced after an earlier commit failure",
            ));
        }
        let connection = self
            .connection
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| sql_error(ErrorVerb::Write, error))?;
        for table in [
            "partitions",
            "messages",
            "payloads",
            "producers",
            "producer_outcomes",
            "groups",
            "sparse_acks",
            "ack_outcomes",
        ] {
            transaction
                .execute(&format!("DELETE FROM {table}"), [])
                .map_err(|error| sql_error(ErrorVerb::Write, error))?;
        }
        let mut rows = 0i64;
        let mut bytes = 0i64;
        for (key, partition) in &state.partitions {
            insert_partition(&transaction, key, partition, &mut rows, &mut bytes)?;
            for message in &partition.messages {
                insert_message(
                    &transaction,
                    key,
                    message.logical_offset,
                    message,
                    &mut rows,
                    &mut bytes,
                )?;
                insert_payload(
                    &transaction,
                    key,
                    message.logical_offset,
                    &message.payload,
                    &mut rows,
                    &mut bytes,
                )?;
            }
            for (producer, producer_state) in &partition.producers {
                insert_producer(
                    &transaction,
                    key,
                    producer,
                    producer_state,
                    &mut rows,
                    &mut bytes,
                )?;
                for (sequence, outcome) in &producer_state.outcomes {
                    insert_producer_outcome(
                        &transaction,
                        key,
                        producer,
                        *sequence,
                        outcome,
                        &mut rows,
                        &mut bytes,
                    )?;
                }
            }
            for (group_id, group) in &partition.groups {
                insert_group(&transaction, key, *group_id, group, &mut rows, &mut bytes)?;
                for offset in &group.sparse_acks {
                    insert_sparse(&transaction, key, *group_id, *offset, &mut rows, &mut bytes)?;
                }
                for (offset, outcome) in &group.outcomes {
                    insert_ack_outcome(
                        &transaction,
                        key,
                        *group_id,
                        *offset,
                        outcome,
                        &mut rows,
                        &mut bytes,
                    )?;
                }
            }
        }
        let meta_document = Meta {
            format: DB_FORMAT,
            identity: self.identity,
            applied: state.last_applied,
            membership: state.membership.clone(),
            revision: state.revision,
            row_count: rows as u64,
            logical_bytes: bytes as u64,
        };
        write_meta(&transaction, &meta_document)?;
        let provenance = Provenance {
            target: meta.last_log_id.ok_or_else(|| {
                store_error(ErrorVerb::Write, "snapshot install has no full LogId")
            })?,
            image_sha256: sha256(image),
            image_size: image.len() as u64,
        };
        let document = serde_json::to_vec(&provenance).map_err(|error| {
            store_error(ErrorVerb::Write, format!("provenance encode: {error}"))
        })?;
        let mut checksum_input = document.clone();
        checksum_input.extend_from_slice(image);
        let checksum = sha256(&checksum_input);
        transaction
            .execute(
                "INSERT INTO provenance(id, document, image, checksum) VALUES (1, ?1, ?2, ?3)
                 ON CONFLICT(id) DO UPDATE SET document=excluded.document,
                 image=excluded.image, checksum=excluded.checksum",
                params![document, image, checksum.to_vec()],
            )
            .map_err(|error| sql_error(ErrorVerb::Write, error))?;
        let fault = take_fault();
        if fault.as_deref() == Some("install_before_commit") {
            return Err(store_error(
                ErrorVerb::Write,
                "injected Q2 snapshot install failure before commit",
            ));
        }
        barrier("install_before_commit");
        transaction.commit().map_err(|error| {
            self.failed = true;
            sql_error(ErrorVerb::Write, error)
        })?;
        barrier("install_after_commit");
        if fault.as_deref() == Some("install_after_commit") {
            return Err(store_error(
                ErrorVerb::Write,
                "injected Q2 snapshot install failure after commit (outcome uncertain)",
            ));
        }
        self.row_count = rows as u64;
        self.logical_bytes = bytes as u64;
        Ok(())
    }

    /// The validated install provenance, if one was committed.
    pub(super) fn provenance(
        &self,
    ) -> Result<Option<(Provenance, Vec<u8>)>, StorageError<ShardNodeId>> {
        let connection = self
            .connection
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let row: Option<(Vec<u8>, Vec<u8>, Vec<u8>)> = connection
            .query_row(
                "SELECT document, image, checksum FROM provenance WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|error| sql_error(ErrorVerb::Read, error))?;
        let Some((document, image, checksum)) = row else {
            return Ok(None);
        };
        let mut input = document.clone();
        input.extend_from_slice(&image);
        if checksum.as_slice() != sha256(&input) {
            return Err(store_error(
                ErrorVerb::Read,
                "install provenance checksum mismatch",
            ));
        }
        let provenance: Provenance = serde_json::from_slice(&document)
            .map_err(|error| store_error(ErrorVerb::Read, format!("provenance decode: {error}")))?;
        if provenance.image_size != image.len() as u64 || provenance.image_sha256 != sha256(&image)
        {
            return Err(store_error(
                ErrorVerb::Read,
                "install provenance image identity mismatch",
            ));
        }
        Ok(Some((provenance, image)))
    }

    pub(super) fn is_fenced(&self) -> bool {
        self.failed
    }

    pub(super) fn logical_bytes(&self) -> u64 {
        self.logical_bytes
    }
}

fn write_meta(transaction: &Transaction<'_>, meta: &Meta) -> Result<(), StorageError<ShardNodeId>> {
    let document = serde_json::to_vec(meta)
        .map_err(|error| store_error(ErrorVerb::Write, format!("meta encode: {error}")))?;
    let checksum = sha256(&document);
    transaction
        .execute(
            "INSERT INTO meta(id, document, checksum) VALUES (1, ?1, ?2)
             ON CONFLICT(id) DO UPDATE SET document=excluded.document,
             checksum=excluded.checksum",
            params![document, checksum.to_vec()],
        )
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    Ok(())
}

fn existing_size(
    transaction: &Transaction<'_>,
    sql: &str,
    parameters: &[&dyn rusqlite::ToSql],
) -> Result<(i64, i64), StorageError<ShardNodeId>> {
    let row: Option<(i64, i64)> = transaction
        .query_row(sql, parameters, |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()
        .map_err(|error| sql_error(ErrorVerb::Read, error))?;
    Ok(row.unwrap_or((0, 0)))
}

fn account_insert(
    rows: &mut i64,
    bytes: &mut i64,
    key_len: usize,
    old: (i64, i64),
    value_len: usize,
) {
    let old_total = if old.1 > 0 {
        key_len as i64 + old.0 + old.1
    } else {
        0
    };
    let new_total = (key_len + value_len + 32) as i64;
    *rows += i64::from(old.1 == 0);
    *bytes += new_total - old_total;
}

fn account_delete(rows: &mut i64, bytes: &mut i64, key_len: usize, old: (i64, i64)) {
    if old.1 > 0 {
        *rows -= 1;
        *bytes -= old.0 + old.1 + key_len as i64;
    }
}

fn apply_mutation(
    transaction: &Transaction<'_>,
    state: &ShardState,
    mutation: &Mutation,
    rows: &mut i64,
    bytes: &mut i64,
) -> Result<(), StorageError<ShardNodeId>> {
    match mutation {
        Mutation::Partition(key) => {
            let partition = state.partitions.get(key).ok_or_else(|| {
                store_error(
                    ErrorVerb::Write,
                    format!("missing partition {key} in batch state"),
                )
            })?;
            insert_partition(transaction, key, partition, rows, bytes)
        }
        Mutation::Message(key, offset) => {
            let message = state
                .partitions
                .get(key)
                .and_then(|partition| partition.messages.get(*offset as usize))
                .ok_or_else(|| {
                    store_error(
                        ErrorVerb::Write,
                        format!("missing message {key}:{offset} in batch state"),
                    )
                })?;
            if message.logical_offset != *offset {
                return Err(store_error(
                    ErrorVerb::Write,
                    format!("message {key}:{offset} has a different logical offset"),
                ));
            }
            insert_message(transaction, key, *offset, message, rows, bytes)
        }
        Mutation::Payload(key, offset) => {
            let payload = state
                .partitions
                .get(key)
                .and_then(|partition| partition.messages.get(*offset as usize))
                .map(|message| &message.payload)
                .ok_or_else(|| {
                    store_error(
                        ErrorVerb::Write,
                        format!("missing payload {key}:{offset} in batch state"),
                    )
                })?;
            insert_payload(transaction, key, *offset, payload, rows, bytes)
        }
        Mutation::Producer(key, producer) => {
            let value = state
                .partitions
                .get(key)
                .and_then(|partition| partition.producers.get(producer))
                .ok_or_else(|| {
                    store_error(
                        ErrorVerb::Write,
                        format!("missing producer {key}:{producer} in batch state"),
                    )
                })?;
            insert_producer(transaction, key, producer, value, rows, bytes)
        }
        Mutation::ProducerOutcome(key, producer, sequence) => {
            let outcome = state
                .partitions
                .get(key)
                .and_then(|partition| partition.producers.get(producer))
                .and_then(|producer| producer.outcomes.get(sequence))
                .ok_or_else(|| {
                    store_error(
                        ErrorVerb::Write,
                        format!("missing outcome {key}:{producer}:{sequence} in batch state"),
                    )
                })?;
            insert_producer_outcome(transaction, key, producer, *sequence, outcome, rows, bytes)
        }
        Mutation::DeleteProducerOutcome(key, producer, sequence) => {
            delete_producer_outcome(transaction, key, producer, *sequence, rows, bytes)
        }
        Mutation::Group(key, group_id) => {
            let group = state
                .partitions
                .get(key)
                .and_then(|partition| partition.groups.get(group_id))
                .ok_or_else(|| {
                    store_error(
                        ErrorVerb::Write,
                        format!("missing group {key}:{group_id} in batch state"),
                    )
                })?;
            insert_group(transaction, key, *group_id, group, rows, bytes)
        }
        Mutation::Sparse(key, group_id, offset) => {
            insert_sparse(transaction, key, *group_id, *offset, rows, bytes)
        }
        Mutation::DeleteSparse(key, group_id, offset) => {
            delete_sparse(transaction, key, *group_id, *offset, rows, bytes)
        }
        Mutation::AckOutcome(key, group_id, offset) => {
            let outcome = state
                .partitions
                .get(key)
                .and_then(|partition| partition.groups.get(group_id))
                .and_then(|group| group.outcomes.get(offset))
                .ok_or_else(|| {
                    store_error(
                        ErrorVerb::Write,
                        format!("missing ACK outcome {key}:{group_id}:{offset} in batch state"),
                    )
                })?;
            insert_ack_outcome(transaction, key, *group_id, *offset, outcome, rows, bytes)
        }
    }
}

fn insert_partition(
    transaction: &Transaction<'_>,
    key: &PartitionKey,
    partition: &PartitionState,
    rows: &mut i64,
    bytes: &mut i64,
) -> Result<(), StorageError<ShardNodeId>> {
    let key = partition_bytes(key);
    let header = PartitionHeader {
        group_generation: partition.group_generation,
        applied_count: partition.applied_count,
        last_request_id: partition.last_request_id,
        last_metadata_epoch: partition.last_metadata_epoch,
        chain_digest: partition.chain_digest,
        incarnation: partition.incarnation,
        next_logical_offset: partition.next_logical_offset,
        retained_payload_bytes: partition.retained_payload_bytes,
    };
    let value = serde_json::to_vec(&header)
        .map_err(|error| store_error(ErrorVerb::Write, format!("partition encode: {error}")))?;
    let checksum = row_checksum(b"partitions", &[&key], &value);
    let old = existing_size(
        transaction,
        "SELECT length(value), length(checksum) FROM partitions WHERE key = ?1",
        &[&key],
    )?;
    account_insert(rows, bytes, key.len(), old, value.len());
    transaction
        .execute(
            "INSERT INTO partitions(key, value, checksum) VALUES (?1, ?2, ?3)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value, checksum=excluded.checksum",
            params![key, value, checksum.to_vec()],
        )
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    Ok(())
}

fn insert_message(
    transaction: &Transaction<'_>,
    key: &PartitionKey,
    offset: u64,
    message: &CommittedMessage,
    rows: &mut i64,
    bytes: &mut i64,
) -> Result<(), StorageError<ShardNodeId>> {
    let partition = partition_bytes(key);
    let offset = u64_bytes(offset);
    let header = MessageHeader {
        logical_offset: message.logical_offset,
        message_id: message.message_id,
        payload_digest: message.payload_digest,
        principal: message.principal,
        producer_id: message.producer_id,
        producer_epoch: message.producer_epoch,
        sequence: message.sequence,
    };
    let value = serde_json::to_vec(&header)
        .map_err(|error| store_error(ErrorVerb::Write, format!("message encode: {error}")))?;
    let checksum = row_checksum(b"messages", &[&partition, &offset], &value);
    let old = existing_size(
        transaction,
        "SELECT length(value), length(checksum) FROM messages WHERE partition = ?1 AND offset = ?2",
        &[&partition, &offset],
    )?;
    account_insert(
        rows,
        bytes,
        partition.len() + offset.len(),
        old,
        value.len(),
    );
    transaction
        .execute(
            "INSERT INTO messages(partition, offset, value, checksum) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(partition, offset) DO UPDATE SET value=excluded.value,
             checksum=excluded.checksum",
            params![partition, offset, value, checksum.to_vec()],
        )
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    Ok(())
}

fn insert_payload(
    transaction: &Transaction<'_>,
    key: &PartitionKey,
    offset: u64,
    payload: &[u8],
    rows: &mut i64,
    bytes: &mut i64,
) -> Result<(), StorageError<ShardNodeId>> {
    let partition = partition_bytes(key);
    let offset = u64_bytes(offset);
    let checksum = row_checksum(b"payloads", &[&partition, &offset], payload);
    let old = existing_size(
        transaction,
        "SELECT length(value), length(checksum) FROM payloads WHERE partition = ?1 AND offset = ?2",
        &[&partition, &offset],
    )?;
    account_insert(
        rows,
        bytes,
        partition.len() + offset.len(),
        old,
        payload.len(),
    );
    transaction
        .execute(
            "INSERT INTO payloads(partition, offset, value, checksum) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(partition, offset) DO UPDATE SET value=excluded.value,
             checksum=excluded.checksum",
            params![partition, offset, payload, checksum.to_vec()],
        )
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    Ok(())
}

fn insert_producer(
    transaction: &Transaction<'_>,
    key: &PartitionKey,
    producer: &ProducerKey,
    state: &ProducerState,
    rows: &mut i64,
    bytes: &mut i64,
) -> Result<(), StorageError<ShardNodeId>> {
    let partition = partition_bytes(key);
    let producer = producer_bytes(producer);
    let header = ProducerHeader {
        epoch: state.epoch,
        next_sequence: state.next_sequence,
    };
    let value = serde_json::to_vec(&header)
        .map_err(|error| store_error(ErrorVerb::Write, format!("producer encode: {error}")))?;
    let checksum = row_checksum(b"producers", &[&partition, &producer], &value);
    let old = existing_size(
        transaction,
        "SELECT length(value), length(checksum) FROM producers WHERE partition = ?1 AND producer = ?2",
        &[&partition, &producer],
    )?;
    account_insert(
        rows,
        bytes,
        partition.len() + producer.len(),
        old,
        value.len(),
    );
    transaction
        .execute(
            "INSERT INTO producers(partition, producer, value, checksum) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(partition, producer) DO UPDATE SET value=excluded.value,
             checksum=excluded.checksum",
            params![partition, producer, value, checksum.to_vec()],
        )
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    Ok(())
}

fn insert_producer_outcome(
    transaction: &Transaction<'_>,
    key: &PartitionKey,
    producer: &ProducerKey,
    sequence: u64,
    outcome: &ProducerOutcome,
    rows: &mut i64,
    bytes: &mut i64,
) -> Result<(), StorageError<ShardNodeId>> {
    let partition = partition_bytes(key);
    let producer = producer_bytes(producer);
    let sequence = u64_bytes(sequence);
    let value = serde_json::to_vec(outcome)
        .map_err(|error| store_error(ErrorVerb::Write, format!("outcome encode: {error}")))?;
    let checksum = row_checksum(
        b"producer_outcomes",
        &[&partition, &producer, &sequence],
        &value,
    );
    let old = existing_size(
        transaction,
        "SELECT length(value), length(checksum) FROM producer_outcomes
         WHERE partition = ?1 AND producer = ?2 AND sequence = ?3",
        &[&partition, &producer, &sequence],
    )?;
    account_insert(
        rows,
        bytes,
        partition.len() + producer.len() + sequence.len(),
        old,
        value.len(),
    );
    transaction
        .execute(
            "INSERT INTO producer_outcomes(partition, producer, sequence, value, checksum)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(partition, producer, sequence) DO UPDATE SET value=excluded.value,
             checksum=excluded.checksum",
            params![partition, producer, sequence, value, checksum.to_vec()],
        )
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    Ok(())
}

fn delete_producer_outcome(
    transaction: &Transaction<'_>,
    key: &PartitionKey,
    producer: &ProducerKey,
    sequence: u64,
    rows: &mut i64,
    bytes: &mut i64,
) -> Result<(), StorageError<ShardNodeId>> {
    let partition = partition_bytes(key);
    let producer = producer_bytes(producer);
    let sequence = u64_bytes(sequence);
    let old = existing_size(
        transaction,
        "SELECT length(value), length(checksum) FROM producer_outcomes
         WHERE partition = ?1 AND producer = ?2 AND sequence = ?3",
        &[&partition, &producer, &sequence],
    )?;
    account_delete(
        rows,
        bytes,
        partition.len() + producer.len() + sequence.len(),
        old,
    );
    transaction
        .execute(
            "DELETE FROM producer_outcomes WHERE partition = ?1 AND producer = ?2 AND sequence = ?3",
            params![partition, producer, sequence],
        )
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    Ok(())
}

fn insert_group(
    transaction: &Transaction<'_>,
    key: &PartitionKey,
    group_id: u64,
    group: &ReplicatedGroupState,
    rows: &mut i64,
    bytes: &mut i64,
) -> Result<(), StorageError<ShardNodeId>> {
    let partition = partition_bytes(key);
    let group_id = u64_bytes(group_id);
    let header = GroupHeader {
        generation: group.generation,
        cursor: group.cursor,
    };
    let value = serde_json::to_vec(&header)
        .map_err(|error| store_error(ErrorVerb::Write, format!("group encode: {error}")))?;
    let checksum = row_checksum(b"groups", &[&partition, &group_id], &value);
    let old = existing_size(
        transaction,
        "SELECT length(value), length(checksum) FROM groups WHERE partition = ?1 AND group_id = ?2",
        &[&partition, &group_id],
    )?;
    account_insert(
        rows,
        bytes,
        partition.len() + group_id.len(),
        old,
        value.len(),
    );
    transaction
        .execute(
            "INSERT INTO groups(partition, group_id, value, checksum) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(partition, group_id) DO UPDATE SET value=excluded.value,
             checksum=excluded.checksum",
            params![partition, group_id, value, checksum.to_vec()],
        )
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    Ok(())
}

fn insert_sparse(
    transaction: &Transaction<'_>,
    key: &PartitionKey,
    group_id: u64,
    offset: u64,
    rows: &mut i64,
    bytes: &mut i64,
) -> Result<(), StorageError<ShardNodeId>> {
    let partition = partition_bytes(key);
    let group_id = u64_bytes(group_id);
    let offset = u64_bytes(offset);
    let value: &[u8] = &[];
    let checksum = row_checksum(b"sparse_acks", &[&partition, &group_id, &offset], value);
    let old = existing_size(
        transaction,
        "SELECT length(value), length(checksum) FROM sparse_acks
         WHERE partition = ?1 AND group_id = ?2 AND offset = ?3",
        &[&partition, &group_id, &offset],
    )?;
    account_insert(
        rows,
        bytes,
        partition.len() + group_id.len() + offset.len(),
        old,
        0,
    );
    transaction
        .execute(
            "INSERT INTO sparse_acks(partition, group_id, offset, value, checksum)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(partition, group_id, offset) DO UPDATE SET value=excluded.value,
             checksum=excluded.checksum",
            params![partition, group_id, offset, value, checksum.to_vec()],
        )
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    Ok(())
}

fn delete_sparse(
    transaction: &Transaction<'_>,
    key: &PartitionKey,
    group_id: u64,
    offset: u64,
    rows: &mut i64,
    bytes: &mut i64,
) -> Result<(), StorageError<ShardNodeId>> {
    let partition = partition_bytes(key);
    let group_id = u64_bytes(group_id);
    let offset = u64_bytes(offset);
    let old = existing_size(
        transaction,
        "SELECT length(value), length(checksum) FROM sparse_acks
         WHERE partition = ?1 AND group_id = ?2 AND offset = ?3",
        &[&partition, &group_id, &offset],
    )?;
    account_delete(
        rows,
        bytes,
        partition.len() + group_id.len() + offset.len(),
        old,
    );
    transaction
        .execute(
            "DELETE FROM sparse_acks WHERE partition = ?1 AND group_id = ?2 AND offset = ?3",
            params![partition, group_id, offset],
        )
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    Ok(())
}

fn insert_ack_outcome(
    transaction: &Transaction<'_>,
    key: &PartitionKey,
    group_id: u64,
    offset: u64,
    outcome: &CommittedAck,
    rows: &mut i64,
    bytes: &mut i64,
) -> Result<(), StorageError<ShardNodeId>> {
    let partition = partition_bytes(key);
    let group_id = u64_bytes(group_id);
    let offset = u64_bytes(offset);
    let value = serde_json::to_vec(outcome)
        .map_err(|error| store_error(ErrorVerb::Write, format!("ACK outcome encode: {error}")))?;
    let checksum = row_checksum(b"ack_outcomes", &[&partition, &group_id, &offset], &value);
    let old = existing_size(
        transaction,
        "SELECT length(value), length(checksum) FROM ack_outcomes
         WHERE partition = ?1 AND group_id = ?2 AND offset = ?3",
        &[&partition, &group_id, &offset],
    )?;
    account_insert(
        rows,
        bytes,
        partition.len() + group_id.len() + offset.len(),
        old,
        value.len(),
    );
    transaction
        .execute(
            "INSERT INTO ack_outcomes(partition, group_id, offset, value, checksum)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(partition, group_id, offset) DO UPDATE SET value=excluded.value,
             checksum=excluded.checksum",
            params![partition, group_id, offset, value, checksum.to_vec()],
        )
        .map_err(|error| sql_error(ErrorVerb::Write, error))?;
    Ok(())
}

/// Test-only helpers for the private backend contract.
#[cfg(test)]
mod tests {
    use super::*;

    fn identity() -> ShardGroupIdentity {
        ShardGroupIdentity {
            cluster_id: 7,
            shard_id: 9,
        }
    }

    fn key() -> PartitionKey {
        PartitionKey {
            tenant_id: 1,
            topic_id: 3,
            partition_id: 0,
        }
    }

    #[test]
    fn a_failed_commit_rolls_back_the_whole_batch_and_fences_the_store() {
        let directory = tempfile::tempdir().expect("tempdir");
        let (mut store, empty) = open(directory.path(), identity(), false).expect("fresh store");
        assert_eq!(empty.last_applied, None);

        // The first row is valid; the second references a message that is not in the
        // state. The transaction must roll back the first row too.
        let mut candidate = ShardState::new(identity());
        candidate.partitions.insert(
            key(),
            PartitionState {
                applied_count: 1,
                ..PartitionState::empty()
            },
        );
        let mutations = [Mutation::Partition(key()), Mutation::Message(key(), 99)];
        assert!(
            store.commit(&candidate, &mutations).is_err(),
            "the invalid row must fail the transaction"
        );
        assert!(store.is_fenced(), "a failed commit fences the voter");
        drop(store);

        let (store, state) = open(directory.path(), identity(), false).expect("reopen");
        assert_eq!(state.last_applied, None);
        assert!(state.partitions.is_empty(), "no partial prefix survived");
        assert!(!store.is_fenced());
    }

    #[test]
    fn a_fenced_store_refuses_every_later_commit() {
        let directory = tempfile::tempdir().expect("tempdir");
        let (mut store, state) = open(directory.path(), identity(), false).expect("fresh store");
        assert!(store.commit(&state, &[Mutation::Partition(key())]).is_err());
        assert!(store.is_fenced());
        let error = store
            .commit(&state, &[Mutation::Partition(key())])
            .expect_err("fenced");
        assert!(format!("{error:?}").contains("fenced"));
    }
}
