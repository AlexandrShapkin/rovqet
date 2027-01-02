//! Placement candidates (ADR-004) exercised through the real `rovqet-control`
//! metadata snapshot validation and owner-aware routing decision seam.
use crate::m0f::{
    CAMPAIGN, JsonlOut, TrialConfig, mix64, now_ns, parse_flags, run_dir_arg, sha256_bytes,
};
use rovqet_control::ids::{
    ClusterId, LeaseValidity, MetadataRevision, NodeId, OwnershipEpoch, PeerEndpoint, TrustContext,
};
use rovqet_control::metadata::{
    DurableClass, MetadataSnapshot, MetadataStore, NodeEntry, PartitionPlacement, TopicPolicy,
};
use rovqet_control::routing::{RouteDecision, decide};
use rovqet_core::PartitionRef;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeSet, HashSet};
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

pub const RENDEZVOUS: &str = "rendezvous";
pub const CONSISTENT_RING: &str = "consistent_ring";
pub const CANDIDATES: [&str; 2] = [RENDEZVOUS, CONSISTENT_RING];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeSetting {
    pub node: u64,
    pub rack: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementSettings {
    pub nodes: Vec<NodeSetting>,
    pub partitions: u32,
    pub replicas: u32,
    pub requests: u32,
    pub hot_fraction_percent: u32,
    pub hot_partition: u32,
    pub mode: String,
    pub duration_ms: u64,
    pub mutation_rate_per_sec: u64,
    pub stale_transitions: u32,
    pub stale_requests: u32,
    pub stale_requests_per_transition: u32,
    pub ring_vnodes: u64,
    pub lease_valid_for_ms: u64,
}

fn hash_u64(text: &str) -> u64 {
    let digest = sha256_bytes(text.as_bytes());
    u64::from_be_bytes(digest[..8].try_into().unwrap())
}

fn partition_key(pid: u32) -> String {
    format!("1:9:{pid}")
}

fn rendezvous_order(nodes: &[NodeSetting], alive: &BTreeSet<u64>, key: &str) -> Vec<NodeSetting> {
    let mut scored: Vec<(u64, &NodeSetting)> = nodes
        .iter()
        .filter(|node| alive.contains(&node.node))
        .map(|node| {
            let score = hash_u64(&format!("rvq-rv:{}:{}", node.node, key));
            (score, node)
        })
        .collect();
    scored.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.node.cmp(&b.1.node)));
    scored.into_iter().map(|(_, node)| node.clone()).collect()
}

fn ring_tokens(nodes: &[NodeSetting], vnodes: u64) -> Vec<(u64, u64, &NodeSetting)> {
    let mut tokens = Vec::new();
    for node in nodes {
        for v in 0..vnodes {
            let token = hash_u64(&format!("rvq-ring:node:{}:vnode:{}", node.node, v));
            tokens.push((token, node.node, node));
        }
    }
    tokens.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    tokens
}

fn ring_order(
    nodes: &[NodeSetting],
    alive: &BTreeSet<u64>,
    key: &str,
    vnodes: u64,
) -> Vec<NodeSetting> {
    let tokens = ring_tokens(nodes, vnodes);
    if tokens.is_empty() {
        return Vec::new();
    }
    let position = hash_u64(&format!("rvq-ring-key:{key}"));
    let start = tokens
        .iter()
        .position(|token| token.0 >= position)
        .unwrap_or(0);
    let mut ordered = Vec::new();
    let mut seen = HashSet::new();
    for offset in 0..tokens.len() {
        let (_, node_id, node) = &tokens[(start + offset) % tokens.len()];
        if alive.contains(node_id) && seen.insert(*node_id) {
            ordered.push((*node).clone());
        }
    }
    ordered
}

pub fn owner_and_replicas(
    candidate: &str,
    nodes: &[NodeSetting],
    alive: &BTreeSet<u64>,
    pid: u32,
    replicas: u32,
    ring_vnodes: u64,
) -> (u64, Vec<(u64, String)>) {
    let key = partition_key(pid);
    let ordered = match candidate {
        RENDEZVOUS => rendezvous_order(nodes, alive, &key),
        CONSISTENT_RING => ring_order(nodes, alive, &key, ring_vnodes),
        _ => Vec::new(),
    };
    if ordered.is_empty() {
        return (0, Vec::new());
    }
    let owner = ordered[0].node;
    let want = (replicas as usize).max(1).min(ordered.len());
    let mut chosen: Vec<(u64, String)> = Vec::new();
    let mut used = HashSet::new();
    let mut racks = BTreeSet::new();
    // First pass: distribute replicas across distinct failure domains.
    for node in &ordered {
        if chosen.len() >= want {
            break;
        }
        if racks.insert(node.rack.clone()) {
            chosen.push((node.node, node.rack.clone()));
            used.insert(node.node);
        }
    }
    // Second pass: fill remaining replicas when fewer failure domains exist.
    for node in &ordered {
        if chosen.len() >= want {
            break;
        }
        if used.insert(node.node) {
            chosen.push((node.node, node.rack.clone()));
        }
    }
    (owner, chosen)
}

pub fn desired_owners(
    candidate: &str,
    nodes: &[NodeSetting],
    alive: &BTreeSet<u64>,
    partitions: u32,
    replicas: u32,
    ring_vnodes: u64,
) -> (Vec<u64>, Vec<Vec<(u64, String)>>) {
    let mut owners = Vec::with_capacity(partitions as usize);
    let mut replica_sets = Vec::with_capacity(partitions as usize);
    for pid in 0..partitions {
        let (owner, reps) = owner_and_replicas(candidate, nodes, alive, pid, replicas, ring_vnodes);
        owners.push(owner);
        replica_sets.push(reps);
    }
    (owners, replica_sets)
}

fn endpoint(node: u64) -> PeerEndpoint {
    let address: SocketAddr = format!("127.0.0.1:{}", 20000 + node).parse().unwrap();
    PeerEndpoint {
        node: NodeId::new(node).unwrap(),
        address,
    }
}

fn build_snapshot(
    settings: &PlacementSettings,
    revision: u64,
    alive: &BTreeSet<u64>,
    owners: &[u64],
    epochs: &[u64],
) -> MetadataSnapshot {
    let cluster_id = ClusterId::new(7).unwrap();
    let nodes = settings
        .nodes
        .iter()
        .filter(|node| alive.contains(&node.node))
        .map(|node| NodeEntry {
            node: NodeId::new(node.node).unwrap(),
            endpoint: endpoint(node.node),
        })
        .collect();
    let topics = vec![TopicPolicy {
        topic_id: 9,
        durable_class: DurableClass::DurableQuorum,
        policy_revision: 1,
    }];
    let partitions = owners
        .iter()
        .zip(epochs.iter())
        .enumerate()
        .map(|(pid, (owner, epoch))| PartitionPlacement {
            partition: PartitionRef {
                tenant_id: 1,
                topic_id: 9,
                partition_id: pid as u32,
            },
            owner: NodeId::new(*owner).unwrap(),
            ownership_epoch: OwnershipEpoch::new(*epoch).unwrap(),
            lease: LeaseValidity::new(settings.lease_valid_for_ms.max(1)).unwrap(),
            desired_replicas: settings.replicas.max(1),
            shard_id: 0,
            required_policy_revision: 1,
        })
        .collect();
    MetadataSnapshot {
        cluster_id,
        revision: MetadataRevision::new(revision).unwrap(),
        issued_at_ms: revision,
        revalidate_after_ms: settings.lease_valid_for_ms.max(1),
        nodes,
        topics,
        partitions,
        acl_revision: 1,
        policy_revision: 1,
        capability_revision: 1,
    }
}

fn decision_name(decision: &RouteDecision) -> String {
    match decision {
        RouteDecision::Local { .. } => "local".into(),
        RouteDecision::Forward { .. } => "forward".into(),
        RouteDecision::StaleEpoch { .. } => "stale_epoch".into(),
        RouteDecision::ExpiredAuthority => "expired_authority".into(),
        RouteDecision::NoMetadata => "no_metadata".into(),
        RouteDecision::UnknownPartition => "unknown_partition".into(),
        RouteDecision::ForwardHopExceeded => "forward_hop_exceeded".into(),
    }
}

fn trust_for(settings: &PlacementSettings, alive: &BTreeSet<u64>, node: u64) -> TrustContext {
    let peers = settings
        .nodes
        .iter()
        .filter(|entry| alive.contains(&entry.node))
        .map(|entry| endpoint(entry.node))
        .collect();
    TrustContext::new(
        ClusterId::new(7).unwrap(),
        NodeId::new(node).unwrap(),
        peers,
    )
}

fn partition_ref(pid: u32) -> PartitionRef {
    PartitionRef {
        tenant_id: 1,
        topic_id: 9,
        partition_id: pid,
    }
}

fn emit_partitions(
    out: &mut JsonlOut,
    settings: &PlacementSettings,
    owners: &[u64],
    epochs: &[u64],
    replica_sets: &[Vec<(u64, String)>],
) -> Result<(), String> {
    for pid in 0..settings.partitions {
        out.record(&json!({
            "event": "partition",
            "partition": pid,
            "owner": owners[pid as usize],
            "epoch": epochs[pid as usize],
            "replicas": replica_sets[pid as usize].iter().map(|(node, _)| *node).collect::<Vec<_>>(),
            "racks": replica_sets[pid as usize].iter().map(|(_, rack)| rack.clone()).collect::<Vec<_>>(),
        }))?;
    }
    Ok(())
}

fn request_partition(settings: &PlacementSettings, seed: u64, id: u32, hot: bool) -> u32 {
    if hot {
        settings.hot_partition % settings.partitions
    } else {
        (mix64(seed ^ u64::from(id).wrapping_mul(0x9e3779b97f4a7c15) ^ 0x51ed270b)
            % u64::from(settings.partitions)) as u32
    }
}

fn entry_node(settings: &PlacementSettings, alive: &BTreeSet<u64>, seed: u64, id: u32) -> u64 {
    let nodes: Vec<u64> = settings
        .nodes
        .iter()
        .filter(|node| alive.contains(&node.node))
        .map(|node| node.node)
        .collect();
    let index = (mix64(seed ^ u64::from(id) ^ 0xE1) as usize) % nodes.len();
    nodes[index]
}

fn resolve_route(
    stores_by_node: &std::collections::HashMap<u64, MetadataStore>,
    settings: &PlacementSettings,
    alive: &BTreeSet<u64>,
    pid: u32,
    entry: u64,
    expected_epoch: u64,
) -> Result<(String, u64, u32, bool, u64), String> {
    let start = Instant::now();
    let store = stores_by_node
        .get(&entry)
        .ok_or_else(|| "missing entry store".to_string())?;
    let trust = trust_for(settings, alive, entry);
    let partition = partition_ref(pid);
    let decision = decide(store, &trust, &partition, Some(expected_epoch), false);
    let decision_name_string = decision_name(&decision);
    let mut target = entry;
    let mut hops = 0u32;
    let mut served = false;
    match decision {
        RouteDecision::Local { .. } => served = true,
        RouteDecision::Forward { target: to, .. } => {
            hops = 1;
            target = to.get();
            let target_store = stores_by_node
                .get(&target)
                .ok_or_else(|| "missing forward target".to_string())?;
            let target_trust = trust_for(settings, alive, target);
            let second = decide(
                target_store,
                &target_trust,
                &partition,
                Some(expected_epoch),
                true,
            );
            served = matches!(second, RouteDecision::Local { .. });
            if !served {
                return Err(format!(
                    "forward target did not serve locally: {:?}",
                    decision_name(&second)
                ));
            }
        }
        _ => {}
    }
    let route_ns = start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
    Ok((decision_name_string, target, hops, served, route_ns))
}

fn wait_until(origin: Instant, target_ns: u64) {
    let now = now_ns(origin);
    if target_ns > now {
        let remaining = target_ns - now;
        if remaining > 200_000 {
            std::thread::sleep(Duration::from_nanos(remaining - 100_000));
        }
        while now_ns(origin) < target_ns {
            std::hint::spin_loop();
        }
    }
}

pub fn run_placement(
    config: &TrialConfig,
    settings: PlacementSettings,
    out_path: &Path,
) -> Result<(), String> {
    let mut out = JsonlOut::create(out_path)?;
    out.record(&json!({
        "event": "header",
        "campaign": CAMPAIGN,
        "profile": config.profile,
        "candidate": config.candidate,
        "seed": config.seed,
        "block": config.block,
        "experiment": "placement",
        "settings": settings,
    }))?;
    let before_io = crate::m0e::proc_io();
    let before_stats = crate::m0e::proc_stats();
    let start = Instant::now();
    let mut alive: BTreeSet<u64> = settings.nodes.iter().map(|node| node.node).collect();
    let mut epochs = vec![1u64; settings.partitions as usize];
    let (mut owners, mut replicas) = desired_owners(
        &config.candidate,
        &settings.nodes,
        &alive,
        settings.partitions,
        settings.replicas,
        settings.ring_vnodes,
    );
    let cluster = ClusterId::new(7).unwrap();
    let mut node_stores: std::collections::HashMap<u64, MetadataStore> = settings
        .nodes
        .iter()
        .map(|node| (node.node, MetadataStore::new(cluster)))
        .collect();
    let initial = build_snapshot(&settings, 1, &alive, &owners, &epochs);
    {
        let validate_start = Instant::now();
        initial.validate().map_err(|e| format!("validate: {e:?}"))?;
        let validate_ns = validate_start
            .elapsed()
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        for node in &settings.nodes {
            let start_install = Instant::now();
            node_stores
                .get_mut(&node.node)
                .unwrap()
                .install(initial.clone())
                .map_err(|e| format!("install: {e:?}"))?;
            out.record(&json!({
                "event": "metadata_install",
                "revision": 1,
                "node": node.node,
                "validate_ns": validate_ns,
                "install_ns": start_install.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
            }))?;
        }
    }

    if settings.mode == "uniform" || settings.mode == "hot_key" {
        let hot_mode = settings.mode == "hot_key";
        emit_partitions(&mut out, &settings, &owners, &epochs, &replicas)?;
        let mut route_latencies = Vec::with_capacity(settings.requests as usize);
        for id in 0..settings.requests {
            let hot = hot_mode && (id % 100) < settings.hot_fraction_percent;
            let pid = request_partition(&settings, config.seed, id, hot);
            let entry = entry_node(&settings, &alive, config.seed, id);
            let epoch = epochs[pid as usize];
            let (decision, target, hops, served, route_ns) =
                resolve_route(&node_stores, &settings, &alive, pid, entry, epoch)?;
            route_latencies.push(route_ns);
            out.record(&json!({
                "event": "request",
                "id": id,
                "partition": pid,
                "hot": hot,
                "entry_node": entry,
                "owner": owners[pid as usize],
                "epoch": epoch,
                "decision": decision,
                "target_node": target,
                "hops": hops,
                "served": served,
                "route_ns": route_ns,
            }))?;
        }
        let _ = route_latencies;
    } else if settings.mode == "metadata_churn" {
        let rate = settings.mutation_rate_per_sec.max(1);
        let total = (rate * settings.duration_ms / 1000).max(1);
        let mut previous = initial.clone();
        let churn_start = Instant::now();
        let mut total_changed = 0u64;
        let mut total_neighbor_violations = 0u64;
        for k in 0..total {
            let planned_ns = k * 1_000_000_000 / rate;
            wait_until(churn_start, planned_ns);
            let actual_ns = now_ns(churn_start);
            let target_node: u64 = 5 - ((k / 2) % 4);
            let action = if k % 2 == 0 { "remove" } else { "add" };
            if action == "remove" {
                if !alive.remove(&target_node) {
                    return Err(format!("remove of absent node {target_node}"));
                }
            } else if !alive.insert(target_node) {
                return Err(format!("add of present node {target_node}"));
            }
            let old_owners = owners.clone();
            let old_epochs = epochs.clone();
            let (new_owners, new_replicas) = desired_owners(
                &config.candidate,
                &settings.nodes,
                &alive,
                settings.partitions,
                settings.replicas,
                settings.ring_vnodes,
            );
            let mut changed = 0u64;
            let mut neighbor_violations = 0u64;
            let mut removed_owned_before = 0u64;
            for pid in 0..settings.partitions as usize {
                let old_owner = old_owners[pid];
                let new_owner = new_owners[pid];
                if action == "remove" && old_owner == target_node {
                    removed_owned_before += 1;
                }
                if old_owner != new_owner {
                    changed += 1;
                    epochs[pid] += 1;
                    if action == "remove" {
                        if old_owner != target_node && alive.contains(&old_owner) {
                            neighbor_violations += 1;
                        }
                    } else if old_owner != target_node
                        && alive.contains(&old_owner)
                        && new_owner != target_node
                    {
                        neighbor_violations += 1;
                    }
                }
            }
            owners = new_owners;
            replicas = new_replicas;
            total_changed += changed;
            total_neighbor_violations += neighbor_violations;
            let revision = k + 2;
            let snapshot = build_snapshot(&settings, revision, &alive, &owners, &epochs);
            let validate_start = Instant::now();
            snapshot
                .validate()
                .map_err(|e| format!("validate: {e:?}"))?;
            let validate_ns = validate_start
                .elapsed()
                .as_nanos()
                .min(u128::from(u64::MAX)) as u64;
            let install_start = Instant::now();
            for node in settings
                .nodes
                .iter()
                .filter(|node| alive.contains(&node.node))
            {
                node_stores
                    .get_mut(&node.node)
                    .unwrap()
                    .install(snapshot.clone())
                    .map_err(|e| format!("install: {e:?}"))?;
            }
            let install_ns = install_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            let live_node = *alive.iter().next().unwrap();
            let regression_rejected = node_stores
                .get_mut(&live_node)
                .unwrap()
                .install(previous.clone())
                .is_err();
            // Stale epoch redirect/refresh and bounded-forward check on a changed partition.
            let changed_pid = (0..settings.partitions)
                .find(|pid| old_owners[*pid as usize] != owners[*pid as usize])
                .unwrap_or(0);
            let new_owner = owners[changed_pid as usize];
            let old_epoch = old_epochs[changed_pid as usize];
            let new_epoch = epochs[changed_pid as usize];
            let stale_entry = old_owners[changed_pid as usize];
            let stale_entry = if alive.contains(&stale_entry) && stale_entry != new_owner {
                stale_entry
            } else {
                *alive
                    .iter()
                    .find(|node| **node != new_owner)
                    .ok_or_else(|| "no stale entry node".to_string())?
            };
            let stale_trust = trust_for(&settings, &alive, stale_entry);
            let partition = partition_ref(changed_pid);
            let stale_decision = decide(
                node_stores.get(&stale_entry).unwrap(),
                &stale_trust,
                &partition,
                Some(old_epoch),
                false,
            );
            let stale_epoch_rejected = matches!(stale_decision, RouteDecision::StaleEpoch { .. });
            let (refresh_decision, refresh_target, refresh_hops, refresh_ok, _) = resolve_route(
                &node_stores,
                &settings,
                &alive,
                changed_pid,
                stale_entry,
                new_epoch,
            )?;
            let loop_probe_node = alive
                .iter()
                .find(|node| **node != new_owner && **node != stale_entry)
                .or_else(|| alive.iter().find(|node| **node != new_owner))
                .copied();
            let loop_bound_rejected = if let Some(probe_node) = loop_probe_node {
                let trust = trust_for(&settings, &alive, probe_node);
                let decision = decide(
                    node_stores.get(&probe_node).unwrap(),
                    &trust,
                    &partition,
                    Some(new_epoch),
                    true,
                );
                matches!(decision, RouteDecision::ForwardHopExceeded)
            } else {
                false
            };
            previous = snapshot;
            out.record(&json!({
                "event": "mutation",
                "index": k,
                "revision": revision,
                "planned_offset_ns": planned_ns,
                "actual_offset_ns": actual_ns,
                "action": action,
                "target_node": target_node,
                "alive_nodes": alive.iter().copied().collect::<Vec<_>>(),
                "changed_count": changed,
                "removed_owned_before": removed_owned_before,
                "neighbor_violations": neighbor_violations,
                "epoch_bumped": changed,
                "validate_ns": validate_ns,
                "install_ns": install_ns,
                "installed_nodes": alive.len(),
                "revision_regression_rejected": regression_rejected,
                "stale_epoch_rejected": stale_epoch_rejected,
                "refresh_decision": refresh_decision,
                "refresh_target": refresh_target,
                "refresh_hops": refresh_hops,
                "refresh_ok": refresh_ok,
                "loop_bound_rejected": loop_bound_rejected,
            }))?;
        }
        emit_partitions(&mut out, &settings, &owners, &epochs, &replicas)?;
        out.record(&json!({
            "event": "churn_summary",
            "mutations": total,
            "total_changed": total_changed,
            "total_neighbor_violations": total_neighbor_violations,
            "final_alive_nodes": alive.iter().copied().collect::<Vec<_>>(),
        }))?;
    } else if settings.mode == "stale_map" {
        let transitions = settings.stale_transitions.max(1);
        let per_transition = if settings.stale_requests_per_transition > 0 {
            settings.stale_requests_per_transition
        } else {
            (settings.requests / transitions).max(1)
        };
        let mut previous = initial.clone();
        let mut stale_count = 0u64;
        let mut direct_count = 0u64;
        let mut total_requests = 0u64;
        let mut expired_checked = false;
        for k in 0..transitions {
            let target_node: u64 = 5 - ((u64::from(k) / 2) % 4);
            let action = if k % 2 == 0 { "remove" } else { "add" };
            if action == "remove" {
                alive.remove(&target_node);
            } else {
                alive.insert(target_node);
            }
            let old_owners = owners.clone();
            let old_epochs = epochs.clone();
            let (new_owners, new_replicas) = desired_owners(
                &config.candidate,
                &settings.nodes,
                &alive,
                settings.partitions,
                settings.replicas,
                settings.ring_vnodes,
            );
            let mut changed_pids = Vec::new();
            for pid in 0..settings.partitions as usize {
                if old_owners[pid] != new_owners[pid] {
                    epochs[pid] += 1;
                    changed_pids.push(pid as u32);
                }
            }
            owners = new_owners;
            replicas = new_replicas;
            let revision = u64::from(k) + 2;
            let snapshot = build_snapshot(&settings, revision, &alive, &owners, &epochs);
            let validate_start = Instant::now();
            snapshot
                .validate()
                .map_err(|e| format!("validate: {e:?}"))?;
            let validate_ns = validate_start
                .elapsed()
                .as_nanos()
                .min(u128::from(u64::MAX)) as u64;
            let install_start = Instant::now();
            for node in settings
                .nodes
                .iter()
                .filter(|node| alive.contains(&node.node))
            {
                node_stores
                    .get_mut(&node.node)
                    .unwrap()
                    .install(snapshot.clone())
                    .map_err(|e| format!("install: {e:?}"))?;
            }
            let install_ns = install_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            let live_node = *alive.iter().next().unwrap();
            let regression_rejected = node_stores
                .get_mut(&live_node)
                .unwrap()
                .install(previous.clone())
                .is_err();
            let new_owner = owners[0];
            let probe_node = *alive
                .iter()
                .find(|node| **node != new_owner)
                .ok_or_else(|| "no non-owner node".to_string())?;
            let loop_bound_rejected = {
                let trust = trust_for(&settings, &alive, probe_node);
                let decision = decide(
                    node_stores.get(&probe_node).unwrap(),
                    &trust,
                    &partition_ref(0),
                    Some(epochs[0]),
                    true,
                );
                matches!(decision, RouteDecision::ForwardHopExceeded)
            };
            for j in 0..per_transition {
                let id = total_requests;
                total_requests += 1;
                let client_stale = j % 2 == 1 && !changed_pids.is_empty();
                let pid = if client_stale {
                    changed_pids[(j as usize / 2) % changed_pids.len()]
                } else {
                    request_partition(&settings, config.seed, id as u32, false)
                };
                let entry = entry_node(&settings, &alive, config.seed, id as u32);
                let current_epoch = epochs[pid as usize];
                let expected = if client_stale {
                    old_epochs[pid as usize]
                } else {
                    current_epoch
                };
                let route_start = Instant::now();
                let trust = trust_for(&settings, &alive, entry);
                let partition = partition_ref(pid);
                let first = decide(
                    node_stores.get(&entry).unwrap(),
                    &trust,
                    &partition,
                    Some(expected),
                    false,
                );
                let mut decisions = vec![decision_name(&first)];
                let redirected = matches!(first, RouteDecision::StaleEpoch { .. });
                let mut refreshed = false;
                let mut hops = 0u32;
                let mut served = false;
                let mut current_expected = expected;
                let mut current_entry = entry;
                if redirected {
                    current_expected = current_epoch;
                    refreshed = true;
                    let second = decide(
                        node_stores.get(&current_entry).unwrap(),
                        &trust,
                        &partition,
                        Some(current_expected),
                        false,
                    );
                    decisions.push(decision_name(&second));
                    match second {
                        RouteDecision::Local { .. } => served = true,
                        RouteDecision::Forward { target, .. } => {
                            hops = 1;
                            current_entry = target.get();
                            let target_trust = trust_for(&settings, &alive, current_entry);
                            let third = decide(
                                node_stores.get(&current_entry).unwrap(),
                                &target_trust,
                                &partition,
                                Some(current_expected),
                                true,
                            );
                            decisions.push(decision_name(&third));
                            served = matches!(third, RouteDecision::Local { .. });
                        }
                        _ => {}
                    }
                } else {
                    match first {
                        RouteDecision::Local { .. } => served = true,
                        RouteDecision::Forward { target, .. } => {
                            hops = 1;
                            current_entry = target.get();
                            let target_trust = trust_for(&settings, &alive, current_entry);
                            let second = decide(
                                node_stores.get(&current_entry).unwrap(),
                                &target_trust,
                                &partition,
                                Some(current_expected),
                                true,
                            );
                            decisions.push(decision_name(&second));
                            served = matches!(second, RouteDecision::Local { .. });
                        }
                        _ => {}
                    }
                }
                let route_ns = route_start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                if client_stale {
                    stale_count += 1;
                } else {
                    direct_count += 1;
                }
                out.record(&json!({
                    "event": "request",
                    "id": id,
                    "transition": k,
                    "partition": pid,
                    "owner": owners[pid as usize],
                    "epoch": epochs[pid as usize],
                    "entry_node": entry,
                    "expected_epoch": expected,
                    "client_stale": client_stale,
                    "decisions": decisions,
                    "redirected": redirected,
                    "refreshed": refreshed,
                    "hops": hops,
                    "calls": decisions.len(),
                    "served": served,
                    "route_ns": route_ns,
                }))?;
            }
            if !expired_checked && k == 0 {
                expired_checked = true;
                let mut expired_settings = settings.clone();
                expired_settings.lease_valid_for_ms = 1;
                let expired_snapshot =
                    build_snapshot(&expired_settings, 1, &alive, &owners, &epochs);
                let expired_store = MetadataStore::new(cluster);
                expired_store
                    .install(expired_snapshot)
                    .map_err(|e| format!("expired install: {e:?}"))?;
                std::thread::sleep(Duration::from_millis(2));
                let expired_entry = *alive.iter().next().unwrap();
                let trust = trust_for(&settings, &alive, expired_entry);
                let decision = decide(
                    &expired_store,
                    &trust,
                    &partition_ref(0),
                    Some(epochs[0]),
                    false,
                );
                out.record(&json!({
                    "event": "expired_check",
                    "decision": decision_name(&decision),
                    "rejected": matches!(decision, RouteDecision::ExpiredAuthority),
                }))?;
            }
            previous = snapshot;
            out.record(&json!({
                "event": "transition",
                "index": k,
                "revision": revision,
                "action": action,
                "target_node": target_node,
                "changed_count": changed_pids.len(),
                "alive_nodes": alive.iter().copied().collect::<Vec<_>>(),
                "validate_ns": validate_ns,
                "install_ns": install_ns,
                "revision_regression_rejected": regression_rejected,
                "loop_bound_rejected": loop_bound_rejected,
            }))?;
        }
        emit_partitions(&mut out, &settings, &owners, &epochs, &replicas)?;
        out.record(&json!({
            "event": "stale_summary",
            "transitions": transitions,
            "requests": total_requests,
            "stale_requests": stale_count,
            "direct_requests": direct_count,
        }))?;
    } else {
        return Err(format!("unknown placement mode {}", settings.mode));
    }

    let after_stats = crate::m0e::proc_stats();
    let after_io = crate::m0e::proc_io();
    out.record(&json!({
        "event": "proc",
        "before": {"io": before_io, "stats": before_stats},
        "after": {"io": after_io, "stats": after_stats},
    }))?;
    out.record(&json!({
        "event": "summary",
        "wall_ns": start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
        "partitions": settings.partitions,
        "nodes": settings.nodes.len(),
        "mode": settings.mode,
    }))?;
    out.finish()
}

pub fn dispatch(args: &[String]) -> Result<(), String> {
    let flags = parse_flags(args)?;
    let config_path = run_dir_arg(&flags, "--config")?;
    let out_path = if flags.contains_key("--out") {
        std::path::PathBuf::from(&flags["--out"])
    } else {
        run_dir_arg(&flags, "--out-dir")?.join("events.jsonl")
    };
    let config = TrialConfig::load(&config_path)?;
    let settings: PlacementSettings = serde_json::from_value(config.settings.clone())
        .map_err(|e| format!("placement settings: {e}"))?;
    run_placement(&config, settings, &out_path)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn settings() -> PlacementSettings {
        PlacementSettings {
            nodes: vec![
                NodeSetting {
                    node: 1,
                    rack: "a".into(),
                },
                NodeSetting {
                    node: 2,
                    rack: "a".into(),
                },
                NodeSetting {
                    node: 3,
                    rack: "b".into(),
                },
                NodeSetting {
                    node: 4,
                    rack: "b".into(),
                },
                NodeSetting {
                    node: 5,
                    rack: "c".into(),
                },
            ],
            partitions: 32,
            replicas: 3,
            requests: 8,
            hot_fraction_percent: 80,
            hot_partition: 0,
            mode: "uniform".into(),
            duration_ms: 10,
            mutation_rate_per_sec: 1,
            stale_transitions: 2,
            stale_requests: 8,
            stale_requests_per_transition: 4,
            ring_vnodes: 64,
            lease_valid_for_ms: 60_000,
        }
    }
    #[test]
    fn placement_is_stable_on_leave_and_spreads_racks() {
        let s = settings();
        let all: BTreeSet<u64> = (1..=5).collect();
        for candidate in CANDIDATES {
            let (owners, reps) = desired_owners(candidate, &s.nodes, &all, 32, 3, 64);
            assert_eq!(owners.len(), 32);
            for set in &reps {
                assert_eq!(set.len(), 3);
                let racks: BTreeSet<&str> = set.iter().map(|(_, rack)| rack.as_str()).collect();
                assert_eq!(racks.len(), 3);
            }
            let mut reduced = all.clone();
            reduced.remove(&5);
            let (reduced_owners, _) = desired_owners(candidate, &s.nodes, &reduced, 32, 3, 64);
            for pid in 0..32 {
                if owners[pid] != 5 {
                    assert_eq!(owners[pid], reduced_owners[pid]);
                }
            }
        }
    }
    #[test]
    fn snapshot_validation_and_routing_reject_stale_epoch() {
        let s = settings();
        let all: BTreeSet<u64> = (1..=5).collect();
        let (owners, _) = desired_owners(RENDEZVOUS, &s.nodes, &all, 32, 3, 64);
        let epochs = vec![1u64; 32];
        let snapshot = build_snapshot(&s, 1, &all, &owners, &epochs);
        snapshot.validate().unwrap();
        let store = MetadataStore::new(ClusterId::new(7).unwrap());
        store.install(snapshot).unwrap();
        let mut trust_peers = Vec::new();
        for entry in &s.nodes {
            trust_peers.push(endpoint(entry.node));
        }
        let trust = TrustContext::new(
            ClusterId::new(7).unwrap(),
            NodeId::new(owners[0]).unwrap(),
            trust_peers,
        );
        let decision = decide(&store, &trust, &partition_ref(0), Some(99), false);
        assert!(matches!(decision, RouteDecision::StaleEpoch { .. }));
    }
}
