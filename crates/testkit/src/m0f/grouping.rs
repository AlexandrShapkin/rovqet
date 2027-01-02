//! Durable-shard grouping trials for ADR-005.
//!
//! Q1 uses the real `rovqet-wal` append/sync/recovery path with a testkit-only
//! shared-shard adapter that maps multiple logical partitions onto one physical WAL
//! (logical offsets encoded in the record payload). Q2 uses the real
//! `rovqet-consensus` OpenRaft RF=3 shard groups with actual durable storage and
//! loopback transport. No broker listener or production grouping code is changed.
use crate::m0f::{
    CAMPAIGN, ControlProbe, JsonlOut, TrialConfig, digest_hex, hex_bytes, now_ns, parse_flags,
    run_dir_arg, sha256_bytes, workload_payload, write_json,
};
use rovqet_consensus::sm::StateBackend;
use rovqet_consensus::types::{ShardCommand, ShardCommandResponse, ShardNodeId, ShardPublish};
use rovqet_consensus::{ShardAuthority, ShardNode, ShardNodeConfig};
use rovqet_control::ids::{
    ClusterId, LeaseValidity, MetadataRevision, NodeId, OwnershipEpoch, PeerEndpoint,
};
use rovqet_control::metadata::{
    DurableClass, MetadataSnapshot, MetadataStore, NodeEntry, PartitionPlacement, TopicPolicy,
};
use rovqet_core::{DurableOffset, PartitionRef};
use rovqet_wal::{Config as WalConfig, Record, RecordKind, Wal};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub const Q1_CANDIDATES: [&str; 3] = ["q1-g1", "q1-g4", "q1-g16"];
pub const Q2_CANDIDATES: [&str; 3] = ["q2-g1", "q2-g2", "q2-g4"];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupingCandidate {
    pub name: String,
    pub partitions_per_shard: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupingSettings {
    pub layer: String,
    pub mode: String,
    pub q1_partitions: u32,
    pub q2_partitions: u32,
    pub q1_candidates: Vec<GroupingCandidate>,
    pub q2_candidates: Vec<GroupingCandidate>,
    pub payload_bytes: usize,
    pub q1_rounds: u32,
    pub q1_hot_rounds: u32,
    pub q1_hot_per_round: u32,
    pub q1_cold_per_round: u32,
    pub q2_uniform_writes: u32,
    pub q2_hot_writes: u32,
    pub q2_hot_fraction_percent: u32,
    pub q2_catchup_initial_writes: u32,
    pub q2_catchup_post_snapshot_writes: u32,
    pub rf: u32,
    pub election_timeout_ms: u64,
    pub heartbeat_interval_ms: u64,
    pub snapshot_logs_since_last: u64,
    pub max_payload_entries: u64,
    pub max_segment_bytes: u64,
    pub control_probe: bool,
    pub control_probe_interval_us: u64,
    pub lease_valid_for_ms: u64,
}

fn candidate_for<'a>(
    settings: &'a GroupingSettings,
    name: &str,
) -> Result<&'a GroupingCandidate, String> {
    let list = if settings.layer == "q1" {
        &settings.q1_candidates
    } else {
        &settings.q2_candidates
    };
    list.iter()
        .find(|candidate| candidate.name == name)
        .ok_or_else(|| {
            format!(
                "unknown grouping candidate {name} for layer {}",
                settings.layer
            )
        })
}

fn snapshot_proc() -> serde_json::Value {
    json!({
        "io": crate::m0e::proc_io(),
        "stats": crate::m0e::proc_stats(),
    })
}

#[derive(Clone)]
struct PlannedQ1Message {
    id: u64,
    partition: u32,
    logical_offset: u64,
    payload: Vec<u8>,
    digest: String,
}

fn q1_plan(
    settings: &GroupingSettings,
    seed: u64,
    candidate: &GroupingCandidate,
) -> Result<Vec<Vec<PlannedQ1Message>>, String> {
    let p = settings.q1_partitions;
    let group_size = candidate.partitions_per_shard.max(1);
    let mut next_logical = vec![0u64; p as usize];
    let mut next_id = 0u64;
    let mut rounds: Vec<Vec<PlannedQ1Message>> = Vec::new();
    if settings.mode == "hot_partition" {
        for r in 0..settings.q1_hot_rounds {
            let mut round = Vec::new();
            for _ in 0..settings.q1_hot_per_round {
                let pid = 0u32;
                let id = next_id;
                next_id += 1;
                let payload = workload_payload(seed, id, settings.payload_bytes);
                let digest = digest_hex(&payload);
                round.push(PlannedQ1Message {
                    id,
                    partition: pid,
                    logical_offset: next_logical[pid as usize],
                    payload,
                    digest,
                });
                next_logical[pid as usize] += 1;
            }
            for j in 0..settings.q1_cold_per_round {
                let pid = 1 + ((r * settings.q1_cold_per_round + j) % (p - 1));
                let id = next_id;
                next_id += 1;
                let payload = workload_payload(seed, id, settings.payload_bytes);
                let digest = digest_hex(&payload);
                round.push(PlannedQ1Message {
                    id,
                    partition: pid,
                    logical_offset: next_logical[pid as usize],
                    payload,
                    digest,
                });
                next_logical[pid as usize] += 1;
            }
            rounds.push(round);
        }
    } else {
        for _ in 0..settings.q1_rounds {
            let mut round = Vec::new();
            for pid in 0..p {
                let id = next_id;
                next_id += 1;
                let payload = workload_payload(seed, id, settings.payload_bytes);
                let digest = digest_hex(&payload);
                round.push(PlannedQ1Message {
                    id,
                    partition: pid,
                    logical_offset: next_logical[pid as usize],
                    payload,
                    digest,
                });
                next_logical[pid as usize] += 1;
            }
            rounds.push(round);
        }
    }
    let _ = group_size;
    Ok(rounds)
}

fn wal_record_payload(partition: u32, logical_offset: u64, payload: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(12 + payload.len());
    bytes.extend_from_slice(&partition.to_be_bytes());
    bytes.extend_from_slice(&logical_offset.to_be_bytes());
    bytes.extend_from_slice(payload);
    bytes
}

fn wal_config(settings: &GroupingSettings, group: u32, partition_count: u32) -> WalConfig {
    let _ = partition_count;
    WalConfig {
        cluster_id: 7,
        node_id: 1,
        partition: PartitionRef {
            tenant_id: 1,
            topic_id: 9,
            partition_id: 5000 + group,
        },
        incarnation: 1,
        max_segment_bytes: settings.max_segment_bytes.max(65_536),
        max_record_bytes: 65_536,
        max_pending_bytes: 4 * 1024 * 1024,
        max_pending_records: 1024,
        max_segments: 1024,
        max_records: 100_000,
    }
}

fn grouping_metadata(
    settings: &GroupingSettings,
    partitions: u32,
    group_size: u32,
    durable_class: DurableClass,
) -> MetadataSnapshot {
    let shards = partitions.div_ceil(group_size.max(1));
    let nodes = vec![NodeEntry {
        node: NodeId::new(1).unwrap(),
        endpoint: PeerEndpoint {
            node: NodeId::new(1).unwrap(),
            address: "127.0.0.1:21000".parse().unwrap(),
        },
    }];
    let topics = vec![TopicPolicy {
        topic_id: 9,
        durable_class,
        policy_revision: 1,
    }];
    let placements = (0..partitions)
        .map(|pid| PartitionPlacement {
            partition: PartitionRef {
                tenant_id: 1,
                topic_id: 9,
                partition_id: pid,
            },
            owner: NodeId::new(1).unwrap(),
            ownership_epoch: OwnershipEpoch::new(1).unwrap(),
            lease: LeaseValidity::new(settings.lease_valid_for_ms.max(1)).unwrap(),
            desired_replicas: settings.rf.max(1),
            shard_id: u64::from(pid / group_size.max(1)),
            required_policy_revision: 1,
        })
        .collect();
    let _ = shards;
    MetadataSnapshot {
        cluster_id: ClusterId::new(7).unwrap(),
        revision: MetadataRevision::new(1).unwrap(),
        issued_at_ms: 1,
        revalidate_after_ms: settings.lease_valid_for_ms.max(1),
        nodes,
        topics,
        partitions: placements,
        acl_revision: 1,
        policy_revision: 1,
        capability_revision: 1,
    }
}

fn tree_stats(dir: &Path) -> Result<(u64, u64), String> {
    fn walk(dir: &Path, bytes: &mut u64, files: &mut u64) -> Result<(), String> {
        for entry in std::fs::read_dir(dir).map_err(|e| format!("read_dir: {e}"))? {
            let entry = entry.map_err(|e| format!("dir entry: {e}"))?;
            let metadata = entry.metadata().map_err(|e| format!("metadata: {e}"))?;
            if metadata.is_dir() {
                walk(&entry.path(), bytes, files)?;
            } else if metadata.is_file() {
                *files += 1;
                *bytes += metadata.len();
            }
        }
        Ok(())
    }
    let mut bytes = 0u64;
    let mut files = 0u64;
    if dir.exists() {
        walk(dir, &mut bytes, &mut files)?;
    }
    Ok((bytes, files))
}

async fn wait_all_voters_caught_up(
    nodes: &[Vec<Option<ShardNode>>],
    rf: usize,
    timeout: Duration,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    loop {
        let mut all_ok = true;
        for group in nodes {
            let mut max_applied = 0u64;
            let mut max_revision = 0u64;
            for slot in group.iter().take(rf) {
                if let Some(node) = slot.as_ref() {
                    max_applied = max_applied.max(node.last_applied_index().await.unwrap_or(0));
                    max_revision = max_revision.max(node.applied_state().revision);
                }
            }
            for slot in group.iter().take(rf) {
                if let Some(node) = slot.as_ref() {
                    let applied = node.last_applied_index().await.unwrap_or(0);
                    let revision = node.applied_state().revision;
                    if applied < max_applied || revision < max_revision {
                        all_ok = false;
                    }
                }
            }
        }
        if all_ok {
            return Ok(());
        }
        if Instant::now() > deadline {
            return Err("voters did not converge to the committed applied prefix".into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn emit_proc_delta(
    out: &mut JsonlOut,
    before: &serde_json::Value,
    after: &serde_json::Value,
) -> Result<(), String> {
    out.record(&json!({
        "event": "proc",
        "before": before,
        "after": after,
    }))
}

pub fn run_q1(
    config: &TrialConfig,
    settings: GroupingSettings,
    data_dir: &Path,
    out_path: &Path,
) -> Result<(), String> {
    let candidate = candidate_for(&settings, &config.candidate)?.clone();
    let group_size = candidate.partitions_per_shard.max(1);
    let partitions = settings.q1_partitions;
    let group_count = partitions.div_ceil(group_size);
    let plan = q1_plan(&settings, config.seed, &candidate)?;
    std::fs::create_dir_all(data_dir).map_err(|e| format!("data dir: {e}"))?;
    let mut out = JsonlOut::create(out_path)?;
    out.record(&json!({
        "event": "header",
        "campaign": CAMPAIGN,
        "profile": config.profile,
        "candidate": config.candidate,
        "seed": config.seed,
        "block": config.block,
        "experiment": "grouping",
        "layer": "q1",
        "mode": settings.mode,
        "settings": settings,
        "partitions_per_shard": group_size,
        "shard_groups": group_count,
    }))?;
    let before_proc = snapshot_proc();
    let wall_start = Instant::now();
    let origin = Instant::now();
    let mut opens = Vec::with_capacity(group_count as usize);
    for group in 0..group_count {
        let dir = data_dir.join(format!("q1-group-{group}"));
        std::fs::create_dir_all(&dir).map_err(|e| format!("wal dir group {group}: {e}"))?;
        let open_start = Instant::now();
        let wal = Wal::open(&dir, wal_config(&settings, group, partitions))
            .map_err(|e| format!("wal open group {group}: {e}"))?;
        opens.push((
            wal,
            open_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
        ));
    }
    let probe = if settings.control_probe {
        Some(ControlProbe::start(settings.control_probe_interval_us))
    } else {
        None
    };
    let mut next_physical = vec![0u64; group_count as usize];
    let mut total_messages = 0u64;
    let mut hot_messages = 0u64;
    let mut cold_messages = 0u64;
    for (round_index, round) in plan.iter().enumerate() {
        let mut by_group: BTreeMap<u32, Vec<&PlannedQ1Message>> = BTreeMap::new();
        for message in round {
            let group = message.partition / group_size;
            by_group.entry(group).or_default().push(message);
        }
        for (group, messages) in by_group {
            let (wal, _) = &mut opens[group as usize];
            let mut pending = Vec::with_capacity(messages.len());
            for message in messages {
                let physical = next_physical[group as usize];
                let record = Record {
                    kind: RecordKind::Message,
                    logical_offset: physical,
                    owner_epoch: 1,
                    producer_id: u128::from(message.partition) + 1,
                    producer_epoch: 1,
                    sequence: message.logical_offset,
                    message_id: u128::from(message.id),
                    server_timestamp: 0,
                    payload: wal_record_payload(
                        message.partition,
                        message.logical_offset,
                        &message.payload,
                    ),
                };
                let enqueue_ns = now_ns(origin);
                wal.enqueue(record)
                    .map_err(|e| format!("wal enqueue group {group}: {e}"))?;
                pending.push((message, physical, enqueue_ns));
                next_physical[group as usize] += 1;
                total_messages += 1;
                if settings.mode == "hot_partition" && message.partition == 0 {
                    hot_messages += 1;
                } else if settings.mode == "hot_partition" {
                    cold_messages += 1;
                }
            }
            let sync_start_ns = now_ns(origin);
            let durable = wal
                .sync()
                .map_err(|e| format!("wal sync group {group}: {e}"))?;
            let sync_end_ns = now_ns(origin);
            out.record(&json!({
                "event": "sync",
                "group": group,
                "round": round_index,
                "sync_start_ns": sync_start_ns,
                "sync_end_ns": sync_end_ns,
                "sync_ns": sync_end_ns.saturating_sub(sync_start_ns),
                "committed_sequence": durable.map(|offset| offset.sequence),
            }))?;
            for (message, physical, enqueue_ns) in pending {
                let wait_ns = sync_end_ns.saturating_sub(enqueue_ns);
                out.record(&json!({
                    "event": "message",
                    "id": message.id,
                    "partition": message.partition,
                    "logical_offset": message.logical_offset,
                    "shard_group": group,
                    "physical_offset": physical,
                    "round": round_index,
                    "enqueue_ns": enqueue_ns,
                    "commit_ns": sync_end_ns,
                    "latency_ns": wait_ns,
                    "payload_digest": message.digest,
                    "payload_bytes": message.payload.len(),
                }))?;
            }
        }
    }
    let write_done_ns = now_ns(origin);
    // Retention metadata is a testkit-only per-partition sidecar. No logical offset
    // is reused and no other partition's floor changes.
    let mut retention_floors = vec![0u64; partitions as usize];
    let retention_update_ns;
    if settings.mode == "recovery_retention" {
        let before_floors = retention_floors.clone();
        let start = Instant::now();
        retention_floors[0] = 2;
        retention_update_ns = start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        let isolated = retention_floors[1..].iter().all(|floor| *floor == 0)
            && before_floors == vec![0u64; partitions as usize];
        out.record(&json!({
            "event": "retention_update",
            "partition": 0,
            "floor": retention_floors[0],
            "floor_array": retention_floors,
            "isolated": isolated,
            "update_ns": retention_update_ns,
        }))?;
    }
    // Persist the testkit retention metadata sidecar for the recovery process.
    let retention_file = data_dir.join("retention.json");
    let retention_value = json!({
        "floors": retention_floors,
        "next_logical_offsets": plan.iter().flatten().fold(
            vec![0u64; partitions as usize],
            |mut acc, message| {
                let slot = &mut acc[message.partition as usize];
                *slot = (*slot).max(message.logical_offset + 1);
                acc
            }
        ),
    });
    write_json(&retention_file, &retention_value)?;
    let metadata = grouping_metadata(
        &settings,
        partitions,
        group_size,
        DurableClass::DurableLocal,
    );
    let metadata_validate_start = Instant::now();
    metadata
        .validate()
        .map_err(|e| format!("metadata validate: {e:?}"))?;
    let metadata_validate_ns = metadata_validate_start
        .elapsed()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64;
    let metadata_store = MetadataStore::new(ClusterId::new(7).unwrap());
    let metadata_install_start = Instant::now();
    metadata_store
        .install(metadata)
        .map_err(|e| format!("metadata install: {e:?}"))?;
    let metadata_install_ns = metadata_install_start
        .elapsed()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64;
    out.record(&json!({
        "event": "metadata",
        "revision": 1,
        "partitions": partitions,
        "shards": group_count,
        "partitions_per_shard": group_size,
        "validate_ns": metadata_validate_ns,
        "install_ns": metadata_install_ns,
    }))?;
    drop(opens);
    let (stored_bytes, file_count) = tree_stats(data_dir)?;
    let wall_ns = wall_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
    if let Some(probe) = probe {
        let samples = probe.finish();
        out.record(&json!({
            "event": "control_probe",
            "interval_us": settings.control_probe_interval_us,
            "samples_ns": samples,
        }))?;
    }
    let after_proc = snapshot_proc();
    emit_proc_delta(&mut out, &before_proc, &after_proc)?;
    out.record(&json!({
        "event": "summary",
        "layer": "q1",
        "mode": settings.mode,
        "messages": total_messages,
        "hot_messages": hot_messages,
        "cold_messages": cold_messages,
        "payload_bytes": settings.payload_bytes,
        "logical_bytes": total_messages * settings.payload_bytes as u64,
        "shard_groups": group_count,
        "partitions": partitions,
        "partitions_per_shard": group_size,
        "stored_bytes": stored_bytes,
        "file_count": file_count,
        "write_amp_milli": if total_messages == 0 {
            0
        } else {
            stored_bytes.saturating_mul(1000)
                / (total_messages * settings.payload_bytes as u64).max(1)
        },
        "write_done_ns": write_done_ns,
        "wall_ns": wall_ns,
    }))?;
    out.finish()
}

pub fn run_q1_recover(
    config: &TrialConfig,
    settings: GroupingSettings,
    data_dir: &Path,
    out_path: &Path,
) -> Result<(), String> {
    let candidate = candidate_for(&settings, &config.candidate)?.clone();
    let group_size = candidate.partitions_per_shard.max(1);
    let partitions = settings.q1_partitions;
    let group_count = partitions.div_ceil(group_size);
    let plan = q1_plan(&settings, config.seed, &candidate)?;
    let expected: Vec<PlannedQ1Message> = plan.into_iter().flatten().collect();
    let mut out = JsonlOut::create(out_path)?;
    out.record(&json!({
        "event": "header",
        "campaign": CAMPAIGN,
        "profile": config.profile,
        "candidate": config.candidate,
        "seed": config.seed,
        "block": config.block,
        "experiment": "grouping",
        "layer": "q1-recover",
        "mode": settings.mode,
        "settings": settings,
        "partitions_per_shard": group_size,
        "shard_groups": group_count,
    }))?;
    let before_proc = snapshot_proc();
    let wall_start = Instant::now();
    let retention_data = std::fs::read_to_string(data_dir.join("retention.json"))
        .map_err(|e| format!("retention read: {e}"))?;
    let retention: serde_json::Value =
        serde_json::from_str(&retention_data).map_err(|e| format!("retention parse: {e}"))?;
    let floors: Vec<u64> = retention["floors"]
        .as_array()
        .ok_or_else(|| "floors missing".to_string())?
        .iter()
        .map(|v| v.as_u64().ok_or_else(|| "floor value".to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    let retention_check = {
        let isolated = floors.len() == partitions as usize
            && floors[0]
                == if settings.mode == "recovery_retention" {
                    2
                } else {
                    0
                }
            && floors[1..].iter().all(|floor| *floor == 0);
        json!({
            "event": "retention_check",
            "partition": 0,
            "floor": floors.first().copied().unwrap_or(0),
            "floor_array": floors,
            "isolated": isolated,
        })
    };
    out.record(&retention_check)?;
    let mut recovered_by_partition: HashMap<u32, Vec<(u64, String)>> = HashMap::new();
    let mut total_recovered = 0u64;
    for group in 0..group_count {
        let dir = data_dir.join(format!("q1-group-{group}"));
        let open_start = Instant::now();
        let wal = Wal::open(&dir, wal_config(&settings, group, partitions))
            .map_err(|e| format!("wal reopen group {group}: {e}"))?;
        let open_ns = open_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        let scan_start = Instant::now();
        let committed = wal.committed_position();
        let records = match committed {
            Some(position) => wal
                .read(
                    DurableOffset {
                        log_incarnation: position.log_incarnation,
                        sequence: 0,
                    },
                    100_000,
                    100 * 1024 * 1024,
                )
                .map_err(|e| format!("wal read group {group}: {e}"))?,
            None => Vec::new(),
        };
        let scan_ns = scan_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        for (index, record) in records.iter().enumerate() {
            if record.logical_offset != index as u64 {
                return Err(format!("physical offset mismatch group {group} at {index}"));
            }
            if record.payload.len() < 12 {
                return Err(format!("short testkit payload group {group}"));
            }
            let partition = u32::from_be_bytes(record.payload[..4].try_into().unwrap());
            let logical_offset = u64::from_be_bytes(record.payload[4..12].try_into().unwrap());
            let payload = &record.payload[12..];
            let digest = digest_hex(payload);
            let key = partition;
            let entries = recovered_by_partition.entry(key).or_default();
            let expected_offset = entries.len() as u64;
            if logical_offset != expected_offset {
                return Err(format!(
                    "logical offset mismatch partition {partition}: {logical_offset} != {expected_offset}"
                ));
            }
            entries.push((record.message_id as u64, digest.clone()));
            total_recovered += 1;
            out.record(&json!({
                "event": "recovered",
                "id": record.message_id as u64,
                "partition": partition,
                "shard_group": group,
                "physical_offset": index,
                "logical_offset": logical_offset,
                "payload_digest": digest,
                "payload_bytes": payload.len(),
            }))?;
        }
        out.record(&json!({
            "event": "recovery",
            "group": group,
            "open_ns": open_ns,
            "scan_ns": scan_ns,
            "records": records.len(),
        }))?;
    }
    // Adapter self-check against the deterministic plan; the independent Python
    // oracle repeats this comparison from recovered events and frozen plans.
    let mut expected_by_partition: HashMap<u32, Vec<(u64, String)>> = HashMap::new();
    for message in &expected {
        expected_by_partition
            .entry(message.partition)
            .or_default()
            .push((message.id, message.digest.clone()));
    }
    if recovered_by_partition != expected_by_partition || total_recovered != expected.len() as u64 {
        return Err("recovered records do not match deterministic plan".into());
    }
    let (stored_bytes, file_count) = tree_stats(data_dir)?;
    let after_proc = snapshot_proc();
    emit_proc_delta(&mut out, &before_proc, &after_proc)?;
    out.record(&json!({
        "event": "summary",
        "layer": "q1-recover",
        "mode": settings.mode,
        "recovered": total_recovered,
        "shard_groups": group_count,
        "partitions": partitions,
        "stored_bytes": stored_bytes,
        "file_count": file_count,
        "wall_ns": wall_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
    }))?;
    out.finish()
}

fn free_addresses(count: usize) -> Result<Vec<SocketAddr>, String> {
    let mut listeners = Vec::with_capacity(count);
    for _ in 0..count {
        let listener =
            TcpListener::bind("127.0.0.1:0").map_err(|e| format!("bind free port: {e}"))?;
        listeners.push(listener);
    }
    let mut addresses = Vec::with_capacity(count);
    for listener in &listeners {
        addresses.push(
            listener
                .local_addr()
                .map_err(|e| format!("local addr: {e}"))?,
        );
    }
    drop(listeners);
    Ok(addresses)
}

async fn start_group(
    group: u64,
    addresses: &[SocketAddr],
    voter_dirs: &[PathBuf],
    settings: &GroupingSettings,
) -> Result<(Vec<ShardNode>, u64), String> {
    let mut configs = Vec::new();
    for (voter, address) in addresses.iter().enumerate() {
        let peers = addresses
            .iter()
            .enumerate()
            .filter(|(other, _)| *other != voter)
            .map(|(other, peer_address)| (other as ShardNodeId, *peer_address))
            .collect();
        configs.push(ShardNodeConfig {
            id: voter as ShardNodeId,
            cluster_id: 7,
            shard_id: group,
            listen: *address,
            peers,
            data_directory: voter_dirs[voter].clone(),
            bootstrap: voter == 0,
            election_timeout_ms: settings.election_timeout_ms,
            heartbeat_interval_ms: settings.heartbeat_interval_ms,
            max_payload_entries: settings.max_payload_entries,
            snapshot_logs_since_last: settings.snapshot_logs_since_last,
            diagnostic: None,
            state_backend: StateBackend::Legacy,
        });
    }
    let mut nodes = Vec::with_capacity(configs.len());
    for config in configs {
        let node = ShardNode::start(config)
            .await
            .map_err(|e| format!("shard {group} voter start: {e}"))?;
        nodes.push(node);
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        for node in &nodes {
            if let Some((leader, _term)) = node.leader_with_term().await {
                return Ok((nodes, leader));
            }
        }
        if Instant::now() > deadline {
            return Err(format!("shard {group}: no leader elected"));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn q2_partition_plan(settings: &GroupingSettings, mode: &str, seed: u64) -> Vec<(u64, u32, u64)> {
    let partitions = settings.q2_partitions;
    let mut plan = Vec::new();
    let mut sequence = 0u64;
    let count = match mode {
        "hot_partition" => settings.q2_hot_writes,
        "catchup_snapshot" => {
            settings.q2_catchup_initial_writes + settings.q2_catchup_post_snapshot_writes
        }
        _ => settings.q2_uniform_writes,
    };
    for index in 0..count {
        let pid = if mode == "hot_partition" {
            let hot = ((index * settings.q2_hot_fraction_percent) % 100)
                < settings.q2_hot_fraction_percent;
            if hot {
                0
            } else {
                1 + (index % (partitions.saturating_sub(1).max(1)))
            }
        } else if mode == "catchup_snapshot" {
            index % partitions.min(4)
        } else {
            index % partitions
        };
        let _ = seed;
        plan.push((sequence, pid, index as u64));
        sequence += 1;
    }
    plan
}

async fn propose_publish(
    out: &mut JsonlOut,
    nodes: &mut [Vec<Option<ShardNode>>],
    group_leaders: &[u64],
    group_size: u32,
    settings: &GroupingSettings,
    seed: u64,
    pid: u32,
    sequence: u64,
    id: u64,
) -> Result<(), String> {
    let group = (pid / group_size) as usize;
    let leader = group_leaders[group] as usize;
    let payload = workload_payload(seed, id, settings.payload_bytes);
    let digest = sha256_bytes(&payload);
    let publish = ShardPublish {
        partition: PartitionRef {
            tenant_id: 1,
            topic_id: 9,
            partition_id: pid,
        },
        durable_class: 2,
        incarnation: 1,
        metadata_epoch: 1,
        principal: 1,
        producer_id: u128::from(100 + pid),
        producer_epoch: 1,
        sequence,
        message_id: u128::from(id) + 1,
        payload: payload.clone(),
        payload_digest: digest,
    };
    let requested_ns = Instant::now();
    let response = nodes[group][leader]
        .as_ref()
        .ok_or_else(|| "leader node missing".to_string())?
        .propose(ShardCommand::Publish(publish))
        .await
        .map_err(|e| format!("propose publish id {id}: {e}"))?;
    let committed_ns = requested_ns.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
    match response {
        ShardCommandResponse::Published {
            index,
            logical_offset,
            message_id,
            duplicate,
            ..
        } => {
            let verified =
                logical_offset == sequence && !duplicate && message_id == u128::from(id) + 1;
            out.record(&json!({
                "event": "publish",
                "id": id,
                "partition": pid,
                "shard_group": group,
                "leader": leader,
                "sequence": sequence,
                "message_id": message_id.to_string(),
                "payload_digest": hex_bytes(&digest),
                "payload_bytes": payload.len(),
                "requested_ns": 0,
                "commit_ns": committed_ns,
                "logical_offset": logical_offset,
                "raft_index": index,
                "duplicate": duplicate,
                "verified": verified,
            }))?;
            if !verified {
                return Err(format!("unexpected publish response for id {id}"));
            }
        }
        other => {
            return Err(format!("publish id {id} rejected: {other:?}"));
        }
    }
    Ok(())
}

async fn shutdown_all(nodes: &mut [Vec<Option<ShardNode>>]) -> Result<Vec<u64>, String> {
    let mut shutdown_ns = Vec::new();
    for group in nodes.iter_mut() {
        for slot in group.iter_mut() {
            if let Some(node) = slot.take() {
                let start = Instant::now();
                node.shutdown()
                    .await
                    .map_err(|e| format!("shard shutdown: {e}"))?;
                shutdown_ns.push(start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64);
            }
        }
    }
    Ok(shutdown_ns)
}

#[allow(clippy::too_many_arguments)]
async fn run_q2_impl(
    config: &TrialConfig,
    settings: GroupingSettings,
    data_dir: &Path,
    out_path: &Path,
) -> Result<(), String> {
    let candidate = candidate_for(&settings, &config.candidate)?.clone();
    let group_size = candidate.partitions_per_shard.max(1);
    let partitions = settings.q2_partitions;
    let group_count = partitions.div_ceil(group_size);
    let rf = settings.rf.max(1);
    let mut out = JsonlOut::create(out_path)?;
    out.record(&json!({
        "event": "header",
        "campaign": CAMPAIGN,
        "profile": config.profile,
        "candidate": config.candidate,
        "seed": config.seed,
        "block": config.block,
        "experiment": "grouping",
        "layer": "q2",
        "mode": settings.mode,
        "settings": settings,
        "partitions_per_shard": group_size,
        "shard_groups": group_count,
        "replication_factor": rf,
    }))?;
    let before_proc = snapshot_proc();
    let wall_start = Instant::now();
    std::fs::create_dir_all(data_dir).map_err(|e| format!("data dir: {e}"))?;
    // Metadata snapshot for the grouped logical partitions (testkit-only install).
    let metadata = grouping_metadata(
        &settings,
        partitions,
        group_size,
        DurableClass::DurableQuorum,
    );
    let metadata_validate_start = Instant::now();
    metadata
        .validate()
        .map_err(|e| format!("metadata validate: {e:?}"))?;
    let metadata_validate_ns = metadata_validate_start
        .elapsed()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64;
    let metadata_store = MetadataStore::new(ClusterId::new(7).unwrap());
    let metadata_install_start = Instant::now();
    metadata_store
        .install(metadata)
        .map_err(|e| format!("metadata install: {e:?}"))?;
    let metadata_install_ns = metadata_install_start
        .elapsed()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64;
    out.record(&json!({
        "event": "metadata",
        "revision": 1,
        "partitions": partitions,
        "shards": group_count,
        "partitions_per_shard": group_size,
        "validate_ns": metadata_validate_ns,
        "install_ns": metadata_install_ns,
    }))?;
    let total_voters = group_count as usize * rf as usize;
    let addresses = free_addresses(total_voters)?;
    let mut nodes: Vec<Vec<Option<ShardNode>>> = (0..group_count)
        .map(|_| (0..rf).map(|_| None).collect())
        .collect();
    let mut group_leaders = Vec::with_capacity(group_count as usize);
    let start_groups = Instant::now();
    let mut voter_directories = Vec::new();
    for group in 0..group_count as usize {
        let base = group * rf as usize;
        let group_addresses = &addresses[base..base + rf as usize];
        let dirs: Vec<PathBuf> = (0..rf as usize)
            .map(|voter| {
                data_dir
                    .join(format!("shard-{group}"))
                    .join(format!("voter-{voter}"))
            })
            .collect();
        for dir in &dirs {
            std::fs::create_dir_all(dir).map_err(|e| format!("voter dir: {e}"))?;
        }
        voter_directories.push(dirs.clone());
        let (started, leader) =
            start_group(group as u64, group_addresses, &dirs, &settings).await?;
        for (voter, node) in started.into_iter().enumerate() {
            nodes[group][voter] = Some(node);
        }
        group_leaders.push(leader);
        out.record(&json!({
            "event": "group_start",
            "group": group,
            "shard_id": group,
            "leader": leader,
            "voters": rf,
            "elapsed_ns": start_groups.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
        }))?;
        for voter in 0..rf as usize {
            if let Some(node) = nodes[group][voter].as_ref() {
                node.install_authority(Some(ShardAuthority {
                    owner: leader,
                    epoch: 1,
                }));
            }
        }
    }
    let started_proc = snapshot_proc();
    out.record(&json!({
        "event": "groups_started",
        "groups": group_count,
        "rf": rf,
        "voters": total_voters,
        "elapsed_ns": start_groups.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
        "proc": started_proc,
    }))?;
    let probe = if settings.control_probe {
        Some(ControlProbe::start(settings.control_probe_interval_us))
    } else {
        None
    };
    let mut sequences = vec![0u64; partitions as usize];
    let mut published = 0u64;
    let mut group0_initial = 0u64;
    let mut group0_post = 0u64;
    let mut next_global_id = 0u64;
    if settings.mode == "catchup_snapshot" {
        let leader = group_leaders[0] as usize;
        let initial = settings.q2_catchup_initial_writes;
        for index in 0..initial {
            let pid = index % partitions.min(group_size);
            let sequence = sequences[pid as usize];
            sequences[pid as usize] += 1;
            propose_publish(
                &mut out,
                &mut nodes,
                &group_leaders,
                group_size,
                &settings,
                config.seed,
                pid,
                sequence,
                next_global_id,
            )
            .await?;
            next_global_id += 1;
            published += 1;
            group0_initial += 1;
        }
        let trigger_start = Instant::now();
        nodes[0][leader]
            .as_ref()
            .ok_or_else(|| "leader missing".to_string())?
            .trigger_snapshot()
            .await
            .map_err(|e| format!("trigger snapshot: {e}"))?;
        let trigger_snapshot_ns =
            trigger_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        let applied_target = nodes[0][leader]
            .as_ref()
            .unwrap()
            .last_applied_index()
            .await
            .unwrap_or(0);
        let snapshot_deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(snapshot) = nodes[0][leader].as_ref().unwrap().last_snapshot().await {
                if snapshot.0 >= applied_target {
                    break;
                }
            }
            if Instant::now() > snapshot_deadline {
                return Err("leader snapshot was not built in time".into());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let follower = (leader + 1) % rf as usize;
        let shutdown_start = Instant::now();
        if let Some(node) = nodes[0][follower].take() {
            node.shutdown()
                .await
                .map_err(|e| format!("follower shutdown: {e}"))?;
        }
        let follower_shutdown_ns = shutdown_start
            .elapsed()
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        let post = settings.q2_catchup_post_snapshot_writes;
        for index in 0..post {
            let pid = index % partitions.min(group_size);
            let sequence = sequences[pid as usize];
            sequences[pid as usize] += 1;
            propose_publish(
                &mut out,
                &mut nodes,
                &group_leaders,
                group_size,
                &settings,
                config.seed,
                pid,
                sequence,
                next_global_id,
            )
            .await?;
            next_global_id += 1;
            published += 1;
            group0_post += 1;
        }
        let leader_revision = nodes[0][leader].as_ref().unwrap().applied_state().revision;
        let leader_applied = nodes[0][leader]
            .as_ref()
            .unwrap()
            .last_applied_index()
            .await
            .unwrap_or(0);
        let restart_config = ShardNodeConfig {
            id: follower as ShardNodeId,
            cluster_id: 7,
            shard_id: 0,
            listen: addresses[follower],
            peers: (0..rf as usize)
                .filter(|other| *other != follower)
                .map(|other| (other as ShardNodeId, addresses[other]))
                .collect(),
            data_directory: voter_directories[0][follower].clone(),
            bootstrap: false,
            election_timeout_ms: settings.election_timeout_ms,
            heartbeat_interval_ms: settings.heartbeat_interval_ms,
            max_payload_entries: settings.max_payload_entries,
            snapshot_logs_since_last: settings.snapshot_logs_since_last,
            diagnostic: None,
            state_backend: StateBackend::Legacy,
        };
        let recovery_start = Instant::now();
        let restarted = loop {
            match ShardNode::start(restart_config.clone()).await {
                Ok(node) => break node,
                Err(error) => {
                    if recovery_start.elapsed() > Duration::from_secs(15) {
                        return Err(format!("follower restart failed: {error}"));
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        };
        let follower_recovery_start_ns = recovery_start
            .elapsed()
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        nodes[0][follower] = Some(restarted);
        nodes[0][follower]
            .as_ref()
            .unwrap()
            .install_authority(Some(ShardAuthority {
                owner: group_leaders[0],
                epoch: 1,
            }));
        let catchup_deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let follower_node = nodes[0][follower].as_ref().unwrap();
            let follower_revision = follower_node.applied_state().revision;
            let follower_applied = follower_node.last_applied_index().await.unwrap_or(0);
            if follower_applied >= leader_applied && follower_revision >= leader_revision {
                break;
            }
            if Instant::now() > catchup_deadline {
                return Err(format!(
                    "follower catch-up timeout: applied {follower_applied}/{leader_applied}, revision {follower_revision}/{leader_revision}"
                ));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let catchup_ns = recovery_start
            .elapsed()
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        let follower_node = nodes[0][follower].as_ref().unwrap();
        let follower_applied = follower_node.last_applied_index().await.unwrap_or(0);
        let follower_revision = follower_node.applied_state().revision;
        let follower_snapshot = follower_node.last_snapshot().await;
        let follower_purged = follower_node.purged_index().await;
        out.record(&json!({
            "event": "catchup",
            "group": 0,
            "leader": leader,
            "follower": follower,
            "initial_writes": initial,
            "post_snapshot_writes": post,
            "trigger_snapshot_ns": trigger_snapshot_ns,
            "leader_applied_index": leader_applied,
            "leader_revision": leader_revision,
            "follower_shutdown_ns": follower_shutdown_ns,
            "follower_recovery_start_ns": follower_recovery_start_ns,
            "follower_applied_index": follower_applied,
            "follower_revision": follower_revision,
            "catchup_ns": catchup_ns,
            "follower_snapshot": follower_snapshot,
            "follower_purged": follower_purged,
            "caught_up": true,
        }))?;
    } else {
        let count = if settings.mode == "hot_partition" {
            settings.q2_hot_writes
        } else {
            settings.q2_uniform_writes
        };
        let _plan = q2_partition_plan(&settings, &settings.mode, config.seed);
        for index in 0..count {
            let pid = if settings.mode == "hot_partition" {
                let hot = ((index * settings.q2_hot_fraction_percent) % 100)
                    < settings.q2_hot_fraction_percent;
                if hot {
                    0
                } else {
                    1 + (index % (partitions.saturating_sub(1).max(1)))
                }
            } else {
                index % partitions
            };
            let sequence = sequences[pid as usize];
            sequences[pid as usize] += 1;
            propose_publish(
                &mut out,
                &mut nodes,
                &group_leaders,
                group_size,
                &settings,
                config.seed,
                pid,
                sequence,
                next_global_id,
            )
            .await?;
            next_global_id += 1;
            published += 1;
        }
    }
    wait_all_voters_caught_up(&nodes, rf as usize, Duration::from_secs(10)).await?;
    // Emit final applied state for every live voter; the oracle requires all voters
    // of each group to agree on the committed prefix.
    for group in 0..group_count as usize {
        for voter in 0..rf as usize {
            if let Some(node) = nodes[group][voter].as_ref() {
                let state = node.applied_state();
                let partitions_json: Vec<serde_json::Value> = state
                    .partitions
                    .iter()
                    .map(|(key, partition)| {
                        json!({
                            "partition": key.partition_id,
                            "applied_count": partition.applied_count,
                            "next_logical_offset": partition.next_logical_offset,
                            "message_count": partition.messages.len(),
                            "last_metadata_epoch": partition.last_metadata_epoch,
                            "chain_digest": hex_bytes(&partition.chain_digest),
                        })
                    })
                    .collect();
                out.record(&json!({
                    "event": "voter_state",
                    "group": group,
                    "voter": voter,
                    "revision": state.revision,
                    "last_applied": state.last_applied.map(|log| log.index),
                    "partitions": partitions_json,
                }))?;
            }
        }
    }
    if let Some(probe) = probe {
        let samples = probe.finish();
        out.record(&json!({
            "event": "control_probe",
            "interval_us": settings.control_probe_interval_us,
            "samples_ns": samples,
        }))?;
    }
    let shutdown_ns = shutdown_all(&mut nodes).await?;
    let (stored_bytes, file_count) = tree_stats(data_dir)?;
    let after_proc = snapshot_proc();
    emit_proc_delta(&mut out, &before_proc, &after_proc)?;
    out.record(&json!({
        "event": "summary",
        "layer": "q2",
        "mode": settings.mode,
        "published": published,
        "initial_writes": group0_initial,
        "post_snapshot_writes": group0_post,
        "payload_bytes": settings.payload_bytes,
        "logical_bytes": published * settings.payload_bytes as u64,
        "shard_groups": group_count,
        "partitions": partitions,
        "partitions_per_shard": group_size,
        "rf": rf,
        "voters": total_voters,
        "stored_bytes": stored_bytes,
        "file_count": file_count,
        "write_amp_milli": if published == 0 {
            0
        } else {
            stored_bytes.saturating_mul(1000)
                / (published * settings.payload_bytes as u64).max(1)
        },
        "shutdown_count": shutdown_ns.len(),
        "max_shutdown_ns": shutdown_ns.iter().copied().max().unwrap_or(0),
        "wall_ns": wall_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
    }))?;
    out.finish()
}

pub fn run_q2(
    config: &TrialConfig,
    settings: GroupingSettings,
    data_dir: &Path,
    out_path: &Path,
) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("tokio runtime: {e}"))?;
    runtime.block_on(run_q2_impl(config, settings, data_dir, out_path))
}

pub fn dispatch(args: &[String]) -> Result<(), String> {
    let flags = parse_flags(args)?;
    let config_path = run_dir_arg(&flags, "--config")?;
    let data_dir = run_dir_arg(&flags, "--data-dir")?;
    let command = flags.get("--layer").map(|v| v.as_str()).unwrap_or("");
    let out_path = if flags.contains_key("--out") {
        PathBuf::from(&flags["--out"])
    } else {
        run_dir_arg(&flags, "--out-dir")?.join("events.jsonl")
    };
    let config = TrialConfig::load(&config_path)?;
    let settings: GroupingSettings = serde_json::from_value(config.settings.clone())
        .map_err(|e| format!("grouping settings: {e}"))?;
    match command {
        "q1" => run_q1(&config, settings, &data_dir, &out_path),
        "q1-recover" => run_q1_recover(&config, settings, &data_dir, &out_path),
        "q2" => run_q2(&config, settings, &data_dir, &out_path),
        other => Err(format!("unknown grouping layer {other}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn settings(layer: &str, mode: &str) -> GroupingSettings {
        GroupingSettings {
            layer: layer.into(),
            mode: mode.into(),
            q1_partitions: 16,
            q2_partitions: 4,
            q1_candidates: vec![
                GroupingCandidate {
                    name: "q1-g1".into(),
                    partitions_per_shard: 1,
                },
                GroupingCandidate {
                    name: "q1-g4".into(),
                    partitions_per_shard: 4,
                },
                GroupingCandidate {
                    name: "q1-g16".into(),
                    partitions_per_shard: 16,
                },
            ],
            q2_candidates: vec![
                GroupingCandidate {
                    name: "q2-g1".into(),
                    partitions_per_shard: 1,
                },
                GroupingCandidate {
                    name: "q2-g2".into(),
                    partitions_per_shard: 2,
                },
                GroupingCandidate {
                    name: "q2-g4".into(),
                    partitions_per_shard: 4,
                },
            ],
            payload_bytes: 64,
            q1_rounds: 4,
            q1_hot_rounds: 5,
            q1_hot_per_round: 12,
            q1_cold_per_round: 4,
            q2_uniform_writes: 12,
            q2_hot_writes: 20,
            q2_hot_fraction_percent: 80,
            q2_catchup_initial_writes: 8,
            q2_catchup_post_snapshot_writes: 4,
            rf: 3,
            election_timeout_ms: 150,
            heartbeat_interval_ms: 50,
            snapshot_logs_since_last: 4,
            max_payload_entries: 16,
            max_segment_bytes: 1_048_576,
            control_probe: true,
            control_probe_interval_us: 1000,
            lease_valid_for_ms: 60_000,
        }
    }
    #[test]
    fn q1_plan_is_deterministic_and_offsets_are_partition_local() {
        let s = settings("q1", "hot_partition");
        let cand = GroupingCandidate {
            name: "q1-g4".into(),
            partitions_per_shard: 4,
        };
        let plan = q1_plan(&s, 42, &cand).unwrap();
        assert_eq!(plan.len(), 5);
        assert!(plan.iter().all(|round| round.len() == 16));
        let flat: Vec<_> = plan.iter().flatten().collect();
        assert_eq!(flat.iter().filter(|m| m.partition == 0).count(), 60);
        let mut per_partition = HashMap::new();
        for message in flat {
            let slot = per_partition.entry(message.partition).or_insert(0u64);
            assert_eq!(message.logical_offset, *slot);
            *slot += 1;
        }
    }
    #[test]
    fn q1_uniform_offsets_fit_grouping_metadata() {
        let s = settings("q1", "uniform");
        let metadata = grouping_metadata(&s, 16, 4, DurableClass::DurableLocal);
        metadata.validate().unwrap();
        assert_eq!(metadata.partitions.len(), 16);
        assert!(
            metadata
                .partitions
                .iter()
                .all(|p| p.shard_id == u64::from(p.partition.partition_id / 4))
        );
    }
}
