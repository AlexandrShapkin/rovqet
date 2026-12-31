#!/usr/bin/env python3
"""Deterministic, versioned Rovqet capacity model (M0.1a).

The model separates measured coefficients, explicit planning assumptions and
unknown inputs from predicted results. Missing evidence is never substituted as
zero: unknown inputs either come from a caller-declared scenario assumption and
are reported as assumed, or cause a fail-closed UNDECIDABLE_UNKNOWN_INPUT
decision with explicit diagnostics.
"""
from __future__ import annotations

import argparse
import copy
import json
import math
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_MODEL_PATH = ROOT / "benchmarks" / "capacity-model-v1.json"
ALLOWED_STATUS = {"measured", "assumed", "unknown"}
REQUIRED_HOST_KEYS = (
    "ram_bytes",
    "cpu_cores",
    "fd_limit",
    "nic_ingress_bytes_per_sec",
    "nic_egress_bytes_per_sec",
    "disk_bytes_per_sec",
    "disk_iops",
)


class ModelError(ValueError):
    """Invalid model/scenario input."""


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _require_positive(mapping: dict[str, Any], key: str, where: str) -> float:
    if key not in mapping:
        raise ModelError(f"missing {where}.{key}")
    value = mapping[key]
    if not _is_number(value) or value <= 0:
        raise ModelError(f"{where}.{key} must be a positive finite number")
    return float(value)


def _require_nonnegative(mapping: dict[str, Any], key: str, where: str) -> float:
    if key not in mapping:
        raise ModelError(f"missing {where}.{key}")
    value = mapping[key]
    if not _is_number(value) or value < 0:
        raise ModelError(f"{where}.{key} must be a non-negative finite number")
    return float(value)


def load_model(path: str | Path = DEFAULT_MODEL_PATH) -> dict[str, Any]:
    with Path(path).open(encoding="utf-8") as handle:
        model = json.load(handle)
    validate_model(model)
    return model


def validate_model(model: dict[str, Any]) -> None:
    if not isinstance(model, dict):
        raise ModelError("model must be a JSON object")
    if model.get("schema_version") != 1:
        raise ModelError("unsupported capacity model schema_version")
    if not isinstance(model.get("model_version"), str) or not model["model_version"]:
        raise ModelError("model_version is required")
    if not isinstance(model.get("coefficients"), dict) or not model["coefficients"]:
        raise ModelError("coefficients are required")
    for name, entry in model["coefficients"].items():
        if not isinstance(entry, dict):
            raise ModelError(f"coefficient {name} must be an object")
        status = entry.get("status")
        if status not in ALLOWED_STATUS:
            raise ModelError(f"coefficient {name} has invalid status {status!r}")
        if status == "unknown":
            if entry.get("value") is not None:
                raise ModelError(f"unknown coefficient {name} must have null value")
        elif not _is_number(entry.get("value")) or entry["value"] < 0:
            raise ModelError(f"{status} coefficient {name} needs a non-negative numeric value")
        if not isinstance(entry.get("unit"), str) or not entry["unit"]:
            raise ModelError(f"coefficient {name} needs a unit")
        if not isinstance(entry.get("source"), str):
            raise ModelError(f"coefficient {name} needs a source/provenance note")
    for key in ("configured_runtime_snapshot", "evidence_refs", "worked_example",
                "validation_points", "validation_acceptance"):
        if key not in model:
            raise ModelError(f"model missing {key}")
    if not isinstance(model["worked_example"], dict):
        raise ModelError("worked_example must be an object")
    if not isinstance(model["validation_points"], list) or not model["validation_points"]:
        raise ModelError("validation_points must be a non-empty list")
    seen_ids: set[str] = set()
    for point in model["validation_points"]:
        if not isinstance(point, dict) or not point.get("id") or not point.get("scenario"):
            raise ModelError("each validation point needs id and scenario")
        if point["id"] in seen_ids:
            raise ModelError(f"duplicate validation point {point['id']}")
        seen_ids.add(point["id"])
        if point.get("frozen") is not True:
            raise ModelError(f"validation point {point['id']} must be frozen")
    required_cfg = (
        "connection_envelope_bytes",
        "subscription_default_credit_bytes",
        "subscription_default_credit_messages",
        "q0_global_ingress_bytes",
        "q0_global_ingress_messages",
        "q0_global_outbound_bytes",
        "q0_tenant_outbound_bytes",
        "q0_topic_outbound_bytes",
        "q0_outbound_messages",
        "q0_global_egress_bytes_per_sec",
        "q0_global_egress_deliveries_per_sec",
        "q0_overflow_pressure_pct",
        "q0_overflow_shed_pct",
        "q1_queue_bytes",
        "q1_wal_max_pending_bytes",
        "q1_wal_record_overhead_bytes",
        "q1_outcome_payload_bytes",
        "q1_wal_records_per_publish",
        "transport_control_bytes",
    )
    cfg = model["configured_runtime_snapshot"]
    if not isinstance(cfg, dict):
        raise ModelError("configured_runtime_snapshot must be an object")
    for key in required_cfg:
        if key not in cfg or not _is_number(cfg[key]) or cfg[key] < 0:
            raise ModelError(f"configured_runtime_snapshot.{key} is required and numeric")


def _normalize_host(scenario: dict[str, Any]) -> dict[str, Any]:
    host = scenario.get("host")
    if not isinstance(host, dict):
        raise ModelError("scenario.host is required")
    out = dict(host)
    for key in REQUIRED_HOST_KEYS:
        out[key] = _require_positive(host, key, "host")
    for key in ("disk_parallelism",):
        val = host.get(key, 1.0)
        if not _is_number(val) or val <= 0:
            raise ModelError(f"host.{key} must be positive")
        out[key] = float(val)
    for key in ("durable_backlog_budget_bytes", "connection_budget_bytes", "fsync_p99_budget_ms"):
        if key in host and host[key] is not None:
            out[key] = _require_nonnegative(host, key, "host") if key != "fsync_p99_budget_ms" else _require_positive(host, key, "host")
    return out


def _normalize_workload(scenario: dict[str, Any], cfg: dict[str, Any]) -> dict[str, Any]:
    workload = scenario.get("workload")
    if not isinstance(workload, dict):
        raise ModelError("scenario.workload is required")
    wl: dict[str, Any] = {}
    connections = workload.get("connections")
    if not isinstance(connections, int) or isinstance(connections, bool) or connections < 0:
        raise ModelError("workload.connections must be a non-negative integer")
    wl["connections"] = connections
    idle = workload.get("idle_connections", connections)
    if not isinstance(idle, int) or isinstance(idle, bool) or idle < 0 or idle > connections:
        raise ModelError("workload.idle_connections must be an integer between 0 and connections")
    wl["idle_connections"] = idle
    tls = workload.get("tls_enabled", False)
    if not isinstance(tls, bool):
        raise ModelError("workload.tls_enabled must be a boolean")
    wl["tls_enabled"] = tls
    cluster_nodes = workload.get("cluster_nodes", 1)
    if not isinstance(cluster_nodes, int) or isinstance(cluster_nodes, bool) or cluster_nodes < 1:
        raise ModelError("workload.cluster_nodes must be >= 1")
    wl["cluster_nodes"] = cluster_nodes

    q0 = workload.get("q0", {})
    if not isinstance(q0, dict):
        raise ModelError("workload.q0 must be an object")
    offered = _require_nonnegative(q0, "offered_rate", "workload.q0") if "offered_rate" in q0 else 0.0
    recipients = q0.get("recipients", 0)
    if not isinstance(recipients, int) or isinstance(recipients, bool) or recipients < 0:
        raise ModelError("workload.q0.recipients must be a non-negative integer")
    payload = q0.get("payload_bytes", 256)
    if not isinstance(payload, int) or isinstance(payload, bool) or payload <= 0 or payload > 1024 * 1024:
        raise ModelError("workload.q0.payload_bytes must be 1..1048576")
    if offered > 0 and recipients == 0:
        raise ModelError("workload.q0.recipients must be >=1 when offered_rate > 0")
    partitions = q0.get("partitions", 4)
    if not isinstance(partitions, int) or isinstance(partitions, bool) or partitions < 1:
        raise ModelError("workload.q0.partitions must be >= 1")
    if "inflight_messages" in q0:
        inflight = q0["inflight_messages"]
        if not isinstance(inflight, int) or isinstance(inflight, bool) or inflight < 0:
            raise ModelError("workload.q0.inflight_messages must be >= 0")
    else:
        inflight = int(cfg["q0_global_ingress_messages"]) if offered > 0 else 0
    wl["q0"] = {
        "offered_rate": offered,
        "recipients": recipients,
        "payload_bytes": payload,
        "partitions": partitions,
        "inflight_messages": inflight,
    }
    subs = workload.get("active_subscriptions", recipients)
    if not isinstance(subs, int) or isinstance(subs, bool) or subs < 0:
        raise ModelError("workload.active_subscriptions must be >= 0")
    wl["active_subscriptions"] = subs

    q1 = workload.get("q1", {})
    if not isinstance(q1, dict):
        raise ModelError("workload.q1 must be an object")
    q1_rate = _require_nonnegative(q1, "committed_rate", "workload.q1") if "committed_rate" in q1 else 0.0
    q1_payload = q1.get("payload_bytes", 256)
    if not isinstance(q1_payload, int) or isinstance(q1_payload, bool) or not 0 < q1_payload <= 1024 * 1024:
        raise ModelError("workload.q1.payload_bytes must be 1..1048576")
    q1_parts = q1.get("partitions", 0)
    if not isinstance(q1_parts, int) or isinstance(q1_parts, bool) or q1_parts < 0:
        raise ModelError("workload.q1.partitions must be >= 0")
    batch = q1.get("group_commit_batch", 1)
    if not isinstance(batch, int) or isinstance(batch, bool) or batch < 1:
        raise ModelError("workload.q1.group_commit_batch must be >= 1")
    if (q1_rate > 0 or q1.get("aux_durable_syncs_per_sec", 0) > 0) and q1_parts == 0:
        raise ModelError("workload.q1.partitions must be >=1 when Q1 durable work is present")
    wl["q1"] = {
        "committed_rate": q1_rate,
        "payload_bytes": q1_payload,
        "partitions": q1_parts,
        "group_commit_batch": batch,
        "aux_durable_syncs_per_sec": _require_nonnegative(q1, "aux_durable_syncs_per_sec", "workload.q1") if "aux_durable_syncs_per_sec" in q1 else 0.0,
        "aux_durable_bytes_per_sec": _require_nonnegative(q1, "aux_durable_bytes_per_sec", "workload.q1") if "aux_durable_bytes_per_sec" in q1 else 0.0,
        "consumer_delivery_copies_per_sec": _require_nonnegative(q1, "consumer_delivery_copies_per_sec", "workload.q1") if "consumer_delivery_copies_per_sec" in q1 else 0.0,
    }

    q2 = workload.get("q2", {})
    if not isinstance(q2, dict):
        raise ModelError("workload.q2 must be an object")
    q2_rate = _require_nonnegative(q2, "committed_rate", "workload.q2") if "committed_rate" in q2 else 0.0
    q2_payload = q2.get("payload_bytes", 256)
    if not isinstance(q2_payload, int) or isinstance(q2_payload, bool) or not 0 < q2_payload <= 1024 * 1024:
        raise ModelError("workload.q2.payload_bytes must be 1..1048576")
    q2_rf = q2.get("replication_factor", 3)
    if not isinstance(q2_rf, int) or isinstance(q2_rf, bool) or q2_rf < 1:
        raise ModelError("workload.q2.replication_factor must be >= 1")
    shards = q2.get("shards", 1)
    if not isinstance(shards, int) or isinstance(shards, bool) or shards < 1:
        raise ModelError("workload.q2.shards must be >= 1")
    leader = q2.get("leader", True)
    if not isinstance(leader, bool):
        raise ModelError("workload.q2.leader must be a boolean")
    history = q2.get("history_entries")
    if history is not None and (not isinstance(history, int) or isinstance(history, bool) or history < 0):
        raise ModelError("workload.q2.history_entries must be a non-negative integer or null")
    wl["q2"] = {
        "committed_rate": q2_rate,
        "payload_bytes": q2_payload,
        "replication_factor": q2_rf,
        "shards": shards,
        "leader": leader,
        "history_entries": history,
        "consumer_delivery_copies_per_sec": _require_nonnegative(q2, "consumer_delivery_copies_per_sec", "workload.q2") if "consumer_delivery_copies_per_sec" in q2 else 0.0,
    }
    wl["control_ingress_bytes_per_sec"] = _require_nonnegative(workload, "control_ingress_bytes_per_sec", "workload") if "control_ingress_bytes_per_sec" in workload else 0.0
    wl["control_egress_bytes_per_sec"] = _require_nonnegative(workload, "control_egress_bytes_per_sec", "workload") if "control_egress_bytes_per_sec" in workload else 0.0
    return wl


class Resolver:
    def __init__(self, model: dict[str, Any], scenario: dict[str, Any]):
        self.model = model
        self.scenario = scenario
        self.assumptions = scenario.get("assumptions", {})
        if not isinstance(self.assumptions, dict):
            raise ModelError("scenario.assumptions must be an object")
        self.provenance: dict[str, Any] = {
            "measured": {},
            "assumed": {},
            "unknown": {},
            "not_applicable": {},
        }
        self.missing: list[dict[str, Any]] = []

    def record_missing(self, name: str, required_by: str, reason: str) -> None:
        if not any(item["name"] == name for item in self.missing):
            self.missing.append({"name": name, "required_by": required_by, "reason": reason})

    def coefficient(self, name: str, required_by: str) -> float | None:
        if name not in self.model["coefficients"]:
            raise ModelError(f"model missing coefficient {name}")
        base = self.model["coefficients"][name]
        if name in self.assumptions:
            if base["status"] != "unknown":
                raise ModelError(
                    f"scenario.assumptions cannot override {base['status']} coefficient {name}; publish a new model version"
                )
            value = self.assumptions[name]
            if not _is_number(value) or value <= 0:
                raise ModelError(f"assumption {name} must be a positive finite number")
            entry = {
                "name": name,
                "status": "assumed",
                "value": float(value),
                "unit": base["unit"],
                "source": "scenario_override_of_unknown",
                "base_status": "unknown",
                "resolved": True,
                "resolution": "scenario_assumption",
                "notes": base.get("notes", ""),
            }
            self.provenance["assumed"][name] = entry
            self.provenance["unknown"][name] = entry
            return float(value)
        if base["status"] in ("measured", "assumed"):
            value = float(base["value"])
            self.provenance[base["status"]][name] = {
                "name": name,
                "status": base["status"],
                "value": value,
                "unit": base["unit"],
                "source": base["source"],
                "notes": base.get("notes", ""),
            }
            return value
        self.provenance["unknown"][name] = {
            "name": name,
            "status": "unknown",
            "value": None,
            "unit": base["unit"],
            "source": base["source"],
            "notes": base.get("notes", ""),
            "required_by": required_by,
            "resolved": False,
            "resolution": "unresolved",
        }
        self.record_missing(name, required_by, base.get("notes", "unmeasured coefficient"))
        return None

    def not_applicable(self, name: str, reason: str) -> float:
        self.provenance["not_applicable"][name] = {
            "name": name,
            "status": "not_applicable",
            "value": 0.0,
            "reason": reason,
        }
        return 0.0


def _stat(required: float | None, raw_budget: float | None, usable_budget: float | None,
          pressure: float, shed: float) -> dict[str, Any]:
    if required is None or usable_budget is None or usable_budget <= 0:
        return {
            "required": required,
            "host_budget": raw_budget,
            "usable_budget": usable_budget,
            "utilization": None,
            "status": "UNKNOWN",
        }
    util = required / usable_budget
    if util > 1.0:
        status = "OVER_BUDGET"
    elif util > shed:
        status = "SHED"
    elif util > pressure:
        status = "PRESSURE"
    else:
        status = "OK"
    return {
        "required": required,
        "host_budget": raw_budget,
        "usable_budget": usable_budget,
        "utilization": util,
        "status": status,
    }


def evaluate(model: dict[str, Any], scenario: dict[str, Any]) -> dict[str, Any]:
    validate_model(model)
    if not isinstance(scenario, dict):
        raise ModelError("scenario must be a JSON object")
    cfg = model["configured_runtime_snapshot"]
    host = _normalize_host(scenario)
    wl = _normalize_workload(scenario, cfg)
    r = Resolver(model, scenario)

    reserve_fraction = r.coefficient("operating_reserve_fraction", "budget reserve")
    margin_fraction = r.coefficient("allocator_page_cache_margin_fraction", "RAM margin")
    durable_headroom = r.coefficient("durable_headroom_fraction", "disk headroom")
    assert reserve_fraction is not None and margin_fraction is not None and durable_headroom is not None
    cluster_nodes = wl["cluster_nodes"]
    cluster_factor = (cluster_nodes - 1) / cluster_nodes if cluster_nodes > 1 else 1.0
    usable_factor = (1.0 - reserve_fraction) * cluster_factor
    pressure = float(cfg["q0_overflow_pressure_pct"]) / 100.0
    shed = float(cfg["q0_overflow_shed_pct"]) / 100.0

    usable_ram = host["ram_bytes"] * usable_factor
    usable_cpu = host["cpu_cores"] * usable_factor
    usable_nic_in = host["nic_ingress_bytes_per_sec"] * usable_factor
    usable_nic_out = host["nic_egress_bytes_per_sec"] * usable_factor
    usable_disk_bytes = host["disk_bytes_per_sec"] * usable_factor
    usable_disk_iops = host["disk_iops"] * usable_factor
    usable_disk_service = host["disk_parallelism"] * usable_factor
    usable_fds = host["fd_limit"] * usable_factor

    wire_overhead = r.coefficient("wire_overhead_bytes_per_message", "NIC and queues")
    assert wire_overhead is not None
    q0_payload = wl["q0"]["payload_bytes"]
    q1_payload = wl["q1"]["payload_bytes"]
    q2_payload = wl["q2"]["payload_bytes"]
    q0_wire = q0_payload + wire_overhead
    q1_wire = q1_payload + wire_overhead
    q2_wire = q2_payload + wire_overhead

    # ---- RAM -------------------------------------------------------------
    base_rss = r.coefficient("base_process_rss_bytes", "RAM")
    user_conn = r.coefficient("connection_user_rss_bytes", "RAM")
    kernel_conn = r.coefficient("kernel_socket_bytes_per_connection", "RAM")
    if wl["tls_enabled"]:
        tls_mem = r.coefficient("tls_state_bytes_per_connection", "RAM")
    else:
        tls_mem = r.not_applicable("tls_state_bytes_per_connection", "plaintext scenario")
    sub_state_coeff = r.coefficient("subscription_state_bytes_per_subscription", "RAM")
    assert sub_state_coeff is not None
    per_conn = None
    if user_conn is not None and kernel_conn is not None and tls_mem is not None:
        per_conn = user_conn + kernel_conn + tls_mem
    subscription_state = wl["active_subscriptions"] * sub_state_coeff
    per_sub_outbound = min(
        float(cfg["subscription_default_credit_bytes"]),
        float(cfg["subscription_default_credit_messages"]) * q0_wire,
    )
    outbound_reserved = min(
        wl["active_subscriptions"] * per_sub_outbound,
        float(cfg["q0_global_outbound_bytes"]),
        float(cfg["q0_tenant_outbound_bytes"]),
        float(cfg["q0_topic_outbound_bytes"]) * wl["q0"]["partitions"],
    )
    inflight_reserved = min(
        float(cfg["q0_global_ingress_bytes"]),
        wl["q0"]["inflight_messages"] * q0_wire,
    )
    q1_shard_buffers = wl["q1"]["partitions"] * (
        float(cfg["q1_queue_bytes"]) + float(cfg["q1_wal_max_pending_bytes"])
    )
    q2_state_per_shard = None
    if wl["q2"]["history_entries"] is not None:
        state_per_entry = r.coefficient("q2_state_bytes_per_history_entry", "RAM/disk")
        assert state_per_entry is not None
        q2_state_per_shard = wl["q2"]["shards"] * wl["q2"]["history_entries"] * state_per_entry
        q2_shard_buffers = q2_state_per_shard
    else:
        if wl["q2"]["committed_rate"] > 0:
            r.record_missing(
                "workload.q2.history_entries",
                "RAM/disk Q2 state estimate",
                "Q2 state/write bound requires a declared bounded retained-history entry count",
            )
        q2_shard_buffers = None
    ram_components: dict[str, Any] = {
        "base_process_rss_bytes": {"status": "measured" if base_rss is not None else "unknown", "bytes": base_rss},
        "connection_user_rss_bytes": {
            "status": "measured" if user_conn is not None else "unknown",
            "bytes": (wl["connections"] * user_conn) if user_conn is not None else None,
            "coefficient_bytes_per_connection": user_conn,
        },
        "kernel_socket_bytes": {
            "status": "assumed" if kernel_conn is not None else "unknown",
            "bytes": (wl["connections"] * kernel_conn) if kernel_conn is not None else None,
            "coefficient_bytes_per_connection": kernel_conn,
        },
        "tls_state_bytes": {
            "status": "assumed" if (wl["tls_enabled"] and tls_mem is not None) else ("not_applicable" if not wl["tls_enabled"] else "unknown"),
            "bytes": (wl["connections"] * tls_mem) if (wl["tls_enabled"] and tls_mem is not None) else (0.0 if not wl["tls_enabled"] else None),
            "coefficient_bytes_per_connection": tls_mem if wl["tls_enabled"] else None,
        },
        "subscription_state_bytes": {"status": "assumed", "bytes": subscription_state},
        "outbound_reserved_bytes": {"status": "predicted", "bytes": outbound_reserved},
        "inflight_reserved_bytes": {"status": "predicted", "bytes": inflight_reserved},
        "q1_shard_buffers_bytes": {"status": "predicted", "bytes": q1_shard_buffers},
        "q2_shard_buffers_bytes": {"status": "predicted" if q2_shard_buffers is not None else "unknown", "bytes": q2_shard_buffers},
    }
    ram_known_without_margin = None
    ram_required = None
    if all(v["bytes"] is not None for v in ram_components.values()):
        pre_margin = sum(float(v["bytes"]) for v in ram_components.values())
        margin_bytes = pre_margin * margin_fraction
        ram_components["allocator_page_cache_margin_bytes"] = {
            "status": "assumed",
            "bytes": margin_bytes,
            "fraction": margin_fraction,
        }
        ram_required = pre_margin + margin_bytes
        ram_known_without_margin = pre_margin
    else:
        # Preserve a clearly-labelled partial subtotal, never a total prediction.
        partial_terms = [v["bytes"] for v in ram_components.values() if v["bytes"] is not None]
        ram_known_without_margin = sum(float(x) for x in partial_terms)
        ram_components["allocator_page_cache_margin_bytes"] = {
            "status": "unknown",
            "bytes": None,
            "fraction": margin_fraction,
            "reason": "cannot compute margin while a RAM component is unknown",
        }
    ram_stat = _stat(ram_required, host["ram_bytes"], usable_ram, pressure, shed)
    ram_stat["known_component_subtotal_bytes"] = ram_known_without_margin
    ram_stat["components"] = ram_components

    # ---- CPU -------------------------------------------------------------
    idle_conn_coeff = r.coefficient("idle_cpu_cores_per_connection", "CPU")
    q0_cpu_coeff = r.coefficient("q0_cpu_cores_per_delivered_copy", "CPU")
    assert idle_conn_coeff is not None and q0_cpu_coeff is not None
    idle_cpu = wl["idle_connections"] * idle_conn_coeff
    q0_copies_requested = wl["q0"]["offered_rate"] * wl["q0"]["recipients"]
    q0_cpu = q0_copies_requested * q0_cpu_coeff
    if wl["tls_enabled"]:
        tls_cpu_coeff = r.coefficient("tls_cpu_cores_per_connection", "CPU")
        tls_cpu = (wl["connections"] * tls_cpu_coeff) if tls_cpu_coeff is not None else None
    else:
        tls_cpu = r.not_applicable("tls_cpu_cores_per_connection", "plaintext scenario")
    q1_cpu_coeff = None
    if wl["q1"]["committed_rate"] > 0:
        q1_cpu_coeff = r.coefficient("q1_cpu_cores_per_commit", "CPU")
        q1_cpu = (wl["q1"]["committed_rate"] * q1_cpu_coeff) if q1_cpu_coeff is not None else None
    else:
        q1_cpu = r.not_applicable("q1_cpu_cores_per_commit", "no Q1 durable work")
    q2_cpu_coeff = None
    if wl["q2"]["committed_rate"] > 0:
        q2_cpu_coeff = r.coefficient("q2_cpu_cores_per_commit", "CPU")
        q2_cpu = (wl["q2"]["committed_rate"] * q2_cpu_coeff) if q2_cpu_coeff is not None else None
    else:
        q2_cpu = r.not_applicable("q2_cpu_cores_per_commit", "no Q2 durable work")
    cpu_parts = {
        "idle_connections": idle_cpu,
        "q0_fanout": q0_cpu,
        "tls": tls_cpu,
        "q1_durable": q1_cpu,
        "q2_durable": q2_cpu,
    }
    cpu_required = None
    cpu_known_subtotal = sum(v for v in cpu_parts.values() if v is not None)
    if all(v is not None for v in cpu_parts.values()):
        cpu_required = cpu_known_subtotal
    cpu_stat = _stat(cpu_required, host["cpu_cores"], usable_cpu, pressure, shed)
    cpu_stat["components_cores"] = cpu_parts
    cpu_stat["known_component_subtotal_cores"] = cpu_known_subtotal

    # ---- NIC -------------------------------------------------------------
    q0_ingress = wl["q0"]["offered_rate"] * q0_wire
    q1_ingress = wl["q1"]["committed_rate"] * q1_wire
    q2_ingress = wl["q2"]["committed_rate"] * q2_wire
    q2_follower_ingress = (
        q2_ingress if wl["q2"]["committed_rate"] > 0 and not wl["q2"]["leader"] and wl["q2"]["replication_factor"] > 1 else 0.0
    )
    nic_ingress = (
        q0_ingress + q1_ingress + q2_ingress + q2_follower_ingress
        + wl["control_ingress_bytes_per_sec"]
    )
    q0_egress = wl["q0"]["offered_rate"] * wl["q0"]["recipients"] * q0_wire
    q1_egress = wl["q1"]["consumer_delivery_copies_per_sec"] * q1_wire
    q2_egress = wl["q2"]["consumer_delivery_copies_per_sec"] * q2_wire
    q2_replication_egress = (
        wl["q2"]["committed_rate"] * max(0, wl["q2"]["replication_factor"] - 1) * q2_wire
        if wl["q2"]["leader"] else 0.0
    )
    nic_egress = q0_egress + q1_egress + q2_egress + q2_replication_egress + wl["control_egress_bytes_per_sec"]
    nic_in_stat = _stat(nic_ingress, host["nic_ingress_bytes_per_sec"], usable_nic_in, pressure, shed)
    nic_in_stat["components_bytes_per_sec"] = {
        "q0": q0_ingress,
        "q1": q1_ingress,
        "q2": q2_ingress,
        "q2_follower_replication": q2_follower_ingress,
        "control": wl["control_ingress_bytes_per_sec"],
    }
    nic_out_stat = _stat(nic_egress, host["nic_egress_bytes_per_sec"], usable_nic_out, pressure, shed)
    nic_out_stat["components_bytes_per_sec"] = {
        "q0_fanout": q0_egress,
        "q1_delivery": q1_egress,
        "q2_delivery": q2_egress,
        "q2_replication": q2_replication_egress,
        "control": wl["control_egress_bytes_per_sec"],
    }

    # ---- Disk / fsync / backlog -----------------------------------------
    q1_sync_p50 = r.coefficient("q1_wal_sync_p50_ms", "disk service")
    q1_sync_p99 = r.coefficient("q1_wal_sync_p99_ms", "fsync latency floor")
    q2_persist_p50 = r.coefficient("q2_state_persist_p50_ms", "disk service")
    q2_persist_p99 = r.coefficient("q2_state_persist_p99_ms", "fsync latency floor")
    q2_log_p50 = r.coefficient("q2_log_append_p50_ms", "disk service")
    q2_state_per_entry = r.coefficient("q2_state_bytes_per_history_entry", "disk bytes") if wl["q2"]["history_entries"] is not None else None
    q1_manifest = r.coefficient("q1_manifest_bytes_per_sync", "disk bytes")
    q2_record_overhead = r.coefficient("q2_wal_record_overhead_bytes", "disk bytes")
    q2_state_writes = r.coefficient("q2_state_writes_per_commit", "disk bytes")
    disk_ops_q1 = r.coefficient("disk_ops_per_q1_sync", "disk IOPS")
    disk_ops_q2 = r.coefficient("disk_ops_per_q2_commit", "disk IOPS")
    assert all(x is not None for x in (q1_sync_p50, q1_sync_p99, q2_persist_p50, q2_persist_p99,
                                       q2_log_p50, q1_manifest, q2_record_overhead, q2_state_writes,
                                       disk_ops_q1, disk_ops_q2))
    q1_syncs = 0.0
    if wl["q1"]["committed_rate"] > 0:
        q1_syncs += wl["q1"]["committed_rate"] / wl["q1"]["group_commit_batch"]
    q1_syncs += wl["q1"]["aux_durable_syncs_per_sec"]
    q2_commits = wl["q2"]["committed_rate"]
    q1_record_bytes = (
        wl["q1"]["payload_bytes"]
        + float(cfg["q1_wal_record_overhead_bytes"])
        + float(cfg["q1_outcome_payload_bytes"])
        + float(cfg["q1_wal_record_overhead_bytes"])
    )
    q1_write_bytes = 0.0
    if wl["q1"]["committed_rate"] > 0:
        q1_write_bytes += wl["q1"]["committed_rate"] * q1_record_bytes
    q1_write_bytes += q1_syncs * q1_manifest + wl["q1"]["aux_durable_bytes_per_sec"]
    q2_state_bytes_current = None
    if q2_state_per_entry is not None and wl["q2"]["history_entries"] is not None:
        q2_state_bytes_current = wl["q2"]["history_entries"] * q2_state_per_entry
    q2_write_bytes = 0.0
    if q2_commits > 0:
        if q2_state_bytes_current is None:
            q2_write_bytes = None
        else:
            q2_write_bytes = q2_commits * (
                wl["q2"]["payload_bytes"] + q2_record_overhead
                + q2_state_bytes_current * q2_state_writes
            )
    if q2_write_bytes is None:
        disk_write_required = None
    else:
        disk_write_required = (q1_write_bytes + q2_write_bytes) * (1.0 + durable_headroom)
    disk_service_seconds = (
        q1_syncs * q1_sync_p50 / 1000.0
        + q2_commits * (q2_persist_p50 + q2_log_p50) / 1000.0
    )
    disk_iops_required = q1_syncs * disk_ops_q1 + q2_commits * disk_ops_q2
    # Keep disk service dimensions explicit and unit-labelled.
    disk_service_stat = {
        "required_seconds_per_second": disk_service_seconds,
        "usable_seconds_per_second": usable_disk_service,
        "utilization": disk_service_seconds / usable_disk_service if usable_disk_service > 0 else None,
        "status": "UNKNOWN" if usable_disk_service <= 0 else (
            "OVER_BUDGET" if disk_service_seconds / usable_disk_service > 1.0
            else "SHED" if disk_service_seconds / usable_disk_service > shed
            else "PRESSURE" if disk_service_seconds / usable_disk_service > pressure
            else "OK"
        ),
    }
    disk_bytes_stat = _stat(disk_write_required, host["disk_bytes_per_sec"], usable_disk_bytes, pressure, shed)
    disk_iops_stat = _stat(disk_iops_required, host["disk_iops"], usable_disk_iops, pressure, shed)

    # Durable backlog / queue bounds.
    q1_backlog_bound = wl["q1"]["partitions"] * (
        float(cfg["q1_queue_bytes"]) + float(cfg["q1_wal_max_pending_bytes"])
    )
    if q2_shard_buffers is None:
        durable_backlog_bound = None
    else:
        durable_backlog_bound = q1_backlog_bound + q2_shard_buffers
    if "durable_backlog_budget_bytes" in host:
        backlog_stat = _stat(durable_backlog_bound, host["durable_backlog_budget_bytes"],
                             host["durable_backlog_budget_bytes"] * usable_factor, pressure, shed)
    else:
        backlog_stat = {
            "required": durable_backlog_bound,
            "host_budget": None,
            "usable_budget": None,
            "utilization": None,
            "status": "UNSPECIFIED" if durable_backlog_bound is not None else "UNKNOWN",
        }
    backlog_stat["q1_queue_and_wal_pending_bytes"] = q1_backlog_bound
    backlog_stat["q2_state_buffer_bytes"] = q2_shard_buffers

    # Q0 queue bounds and drain estimate.
    q0_ingress_bound = min(
        float(cfg["q0_global_ingress_bytes"]),
        float(cfg["q0_tenant_ingress_bytes"]),
        float(cfg["q0_partition_ingress_bytes"]) * wl["q0"]["partitions"],
    )
    q0_outbound_bound = min(
        wl["active_subscriptions"] * per_sub_outbound,
        float(cfg["q0_global_outbound_bytes"]),
        float(cfg["q0_tenant_outbound_bytes"]),
        float(cfg["q0_topic_outbound_bytes"]) * wl["q0"]["partitions"],
    )
    q0_outbound_bound_messages = min(
        int(cfg["q0_outbound_messages"]),
        wl["active_subscriptions"] * int(cfg["subscription_default_credit_messages"]),
    )
    q0_drain_seconds = (
        q0_outbound_bound / q0_egress if q0_egress > 0 and q0_outbound_bound > 0 else None
    )
    queues = {
        "q0_ingress_bound_bytes": q0_ingress_bound,
        "q0_ingress_bound_messages": int(cfg["q0_global_ingress_messages"]),
        "q0_outbound_bound_bytes": q0_outbound_bound,
        "q0_outbound_bound_messages": q0_outbound_bound_messages,
        "q0_outbound_drain_seconds_at_offered_egress": q0_drain_seconds,
        "q1_partition_queue_bytes": float(cfg["q1_queue_bytes"]),
        "q1_partition_wal_pending_bytes": float(cfg["q1_wal_max_pending_bytes"]),
        "durable_backlog_bound_bytes": durable_backlog_bound,
    }

    # FD and configured connection envelope.
    base_fds = r.coefficient("base_process_fds", "file descriptors")
    assert base_fds is not None
    required_fds = wl["connections"] + base_fds
    fd_stat = _stat(required_fds, host["fd_limit"], usable_fds, pressure, shed)
    envelope_required = wl["connections"] * float(cfg["connection_envelope_bytes"])
    envelope_budget = host.get("connection_budget_bytes")
    envelope_ok = envelope_budget is None or envelope_required <= envelope_budget

    # fsync latency floor from measured p99 service times (not a queueing model).
    fsync_floor_ms = 0.0
    if q1_syncs > 0:
        fsync_floor_ms = max(fsync_floor_ms, float(q1_sync_p99))
    if q2_commits > 0:
        fsync_floor_ms = max(fsync_floor_ms, float(q2_persist_p99) + float(q2_log_p50))
    fsync_budget = host.get("fsync_p99_budget_ms")
    fsync_ok = fsync_budget is None or fsync_floor_ms <= fsync_budget

    # ---- decision and overload state ------------------------------------
    resources = {
        "ram": ram_stat,
        "cpu": cpu_stat,
        "nic_ingress": nic_in_stat,
        "nic_egress": nic_out_stat,
        "disk_service": disk_service_stat,
        "disk_write_bytes": disk_bytes_stat,
        "disk_iops": disk_iops_stat,
        "file_descriptors": fd_stat,
        "durable_backlog": backlog_stat,
    }
    violations: list[dict[str, Any]] = []
    for name, stat in resources.items():
        if stat.get("utilization") is None:
            if stat.get("status") == "UNKNOWN":
                violations.append({"resource": name, "reason": "UNKNOWN_INPUT"})
        elif stat["utilization"] > 1.0:
            violations.append({"resource": name, "reason": "OVER_BUDGET", "utilization": stat["utilization"]})
        elif stat["utilization"] > shed:
            violations.append({"resource": name, "reason": "SHED", "utilization": stat["utilization"]})
    if not envelope_ok:
        violations.append({"resource": "connection_envelope", "reason": "OVER_BUDGET",
                           "required": envelope_required, "budget": envelope_budget})
    if not fsync_ok:
        violations.append({"resource": "fsync_p99_budget", "reason": "OVER_BUDGET",
                           "required_ms": fsync_floor_ms, "budget_ms": fsync_budget})
    missing_active = bool(r.missing)
    if missing_active:
        decision = "UNDECIDABLE_UNKNOWN_INPUT"
        permitted = False
        state = "UNKNOWN"
    elif any(v["reason"] in ("OVER_BUDGET",) for v in violations):
        decision = "REJECT_OVER_BUDGET"
        permitted = False
        state = "SHED"
    elif any(v["reason"] == "SHED" for v in violations):
        decision = "REJECT_SHED"
        permitted = False
        state = "SHED"
    else:
        pressure_hit = any(stat.get("status") == "PRESSURE" for stat in resources.values())
        decision = "ADMIT_PRESSURE" if pressure_hit else "ADMIT"
        permitted = True
        state = "PRESSURE" if pressure_hit else "NORMAL"

    # ---- final offered/admitted/committed/delivered rates ---------------
    if decision.startswith("ADMIT"):
        rates = {
            "q0_offered_per_sec": wl["q0"]["offered_rate"],
            "q0_admitted_per_sec": wl["q0"]["offered_rate"],
            "q0_delivered_copies_per_sec": q0_copies_requested,
            "q1_committed_per_sec": wl["q1"]["committed_rate"],
            "q1_delivered_copies_per_sec": wl["q1"]["consumer_delivery_copies_per_sec"],
            "q2_committed_per_sec": wl["q2"]["committed_rate"],
            "q2_delivered_copies_per_sec": wl["q2"]["consumer_delivery_copies_per_sec"],
        }
    elif decision == "UNDECIDABLE_UNKNOWN_INPUT":
        rates = {
            "q0_offered_per_sec": wl["q0"]["offered_rate"],
            "q0_admitted_per_sec": None,
            "q0_delivered_copies_per_sec": None,
            "q1_committed_per_sec": None,
            "q1_delivered_copies_per_sec": None,
            "q2_committed_per_sec": None,
            "q2_delivered_copies_per_sec": None,
        }
    else:
        rates = {
            "q0_offered_per_sec": wl["q0"]["offered_rate"],
            "q0_admitted_per_sec": 0.0,
            "q0_delivered_copies_per_sec": 0.0,
            "q1_committed_per_sec": 0.0,
            "q1_delivered_copies_per_sec": 0.0,
            "q2_committed_per_sec": 0.0,
            "q2_delivered_copies_per_sec": 0.0,
        }

    # ---- derived admission limits ---------------------------------------
    limits: dict[str, Any] = {}
    if base_rss is not None and per_conn is not None and q2_shard_buffers is not None:
        fixed_ram = base_rss + subscription_state + outbound_reserved + inflight_reserved + q1_shard_buffers + q2_shard_buffers
        max_conn_ram = max(0, int(math.floor((usable_ram / (1.0 + margin_fraction) - fixed_ram) / per_conn)))
    else:
        max_conn_ram = None
    active_cpu_nonconn = None
    if tls_cpu is not None and q1_cpu is not None and q2_cpu is not None:
        active_cpu_nonconn = q0_cpu + tls_cpu + q1_cpu + q2_cpu
    if active_cpu_nonconn is not None and idle_conn_coeff > 0:
        max_conn_cpu = max(0, int(math.floor(max(0.0, usable_cpu - active_cpu_nonconn) / idle_conn_coeff)))
    else:
        max_conn_cpu = None
    max_conn_fd = max(0, int(math.floor(usable_fds - base_fds)))
    conn_components = {"ram": max_conn_ram, "cpu": max_conn_cpu, "file_descriptors": max_conn_fd}
    if envelope_budget is not None:
        conn_components["configured_connection_envelope"] = int(
            math.floor(envelope_budget / float(cfg["connection_envelope_bytes"]))
        )
    max_connections = None if any(v is None for v in conn_components.values()) else min(conn_components.values())
    limits["max_connections"] = max_connections
    limits["max_connections_components"] = conn_components

    # Q0 offer-rate limit given non-Q0 demand and current connection baseline.
    q0_limit_components: dict[str, Any] = {}
    if wl["q0"]["recipients"] > 0:
        if active_cpu_nonconn is not None:
            q0_limit_components["cpu"] = max(
                0.0,
                (usable_cpu - idle_cpu - tls_cpu - q1_cpu - q2_cpu)
                / (wl["q0"]["recipients"] * q0_cpu_coeff),
            )
        else:
            q0_limit_components["cpu"] = None
        other_egress = q1_egress + q2_egress + q2_replication_egress + wl["control_egress_bytes_per_sec"]
        other_ingress = q1_ingress + q2_ingress + q2_follower_ingress + wl["control_ingress_bytes_per_sec"]
        q0_limit_components["nic_egress"] = max(
            0.0, (usable_nic_out - other_egress) / (wl["q0"]["recipients"] * q0_wire)
        )
        q0_limit_components["nic_ingress"] = max(0.0, (usable_nic_in - other_ingress) / q0_wire)
        q0_limit_components["configured_egress_bucket"] = min(
            float(cfg["q0_global_egress_bytes_per_sec"]) / (wl["q0"]["recipients"] * q0_wire),
            float(cfg["q0_global_egress_deliveries_per_sec"]) / wl["q0"]["recipients"],
        )
        if any(v is None for v in q0_limit_components.values()):
            limits["max_q0_offers_per_sec"] = None
        else:
            limits["max_q0_offers_per_sec"] = min(float(v) for v in q0_limit_components.values())
    else:
        limits["max_q0_offers_per_sec"] = None
    limits["max_q0_offers_components"] = q0_limit_components

    def durable_limit(kind: str) -> tuple[float | None, dict[str, Any]]:
        comps: dict[str, Any] = {}
        if kind == "q1":
            svc_per = (1.0 / wl["q1"]["group_commit_batch"]) * q1_sync_p50 / 1000.0
            bytes_per = q1_record_bytes * (1.0 + durable_headroom)
            ops_per = disk_ops_q1 / wl["q1"]["group_commit_batch"]
            cpu_coeff_val = q1_cpu_coeff
        else:
            svc_per = (q2_persist_p50 + q2_log_p50) / 1000.0
            if q2_state_bytes_current is None:
                bytes_per = None
            else:
                bytes_per = (wl["q2"]["payload_bytes"] + q2_record_overhead
                             + q2_state_bytes_current * q2_state_writes) * (1.0 + durable_headroom)
            ops_per = disk_ops_q2
            cpu_coeff_val = q2_cpu_coeff
        if svc_per > 0:
            comps["disk_service"] = usable_disk_service / svc_per
        else:
            comps["disk_service"] = None
        if bytes_per is not None and bytes_per > 0:
            comps["disk_write_bytes"] = usable_disk_bytes / bytes_per
        else:
            comps["disk_write_bytes"] = None
        if ops_per > 0:
            comps["disk_iops"] = usable_disk_iops / ops_per
        else:
            comps["disk_iops"] = None
        other_cpu_parts = [idle_cpu, q0_cpu, tls_cpu, q1_cpu if kind == "q2" else q2_cpu]
        if (cpu_coeff_val is not None and cpu_coeff_val > 0
                and all(v is not None for v in other_cpu_parts)):
            other_cpu = sum(other_cpu_parts)
            comps["cpu"] = max(0.0, (usable_cpu - other_cpu) / cpu_coeff_val)
        else:
            comps["cpu"] = None
        overall = None if any(v is None for v in comps.values()) else min(float(v) for v in comps.values())
        return overall, comps

    q1_limit, q1_comps = (None, {}) if wl["q1"]["committed_rate"] == 0 else durable_limit("q1")
    q2_limit, q2_comps = (None, {}) if wl["q2"]["committed_rate"] == 0 else durable_limit("q2")
    limits["max_q1_commits_per_sec"] = q1_limit
    limits["max_q1_commits_components"] = q1_comps
    limits["max_q2_commits_per_sec"] = q2_limit
    limits["max_q2_commits_components"] = q2_comps

    reserves = {
        "operating_reserve_fraction": reserve_fraction,
        "cluster_nodes": cluster_nodes,
        "failover_cluster_factor": cluster_factor,
        "usable_fraction": usable_factor,
        "ram_operating_reserve_bytes": host["ram_bytes"] * reserve_fraction,
        "ram_failover_reserve_bytes": host["ram_bytes"] * (1.0 - reserve_fraction) * (1.0 - cluster_factor),
        "cpu_operating_reserve_cores": host["cpu_cores"] * reserve_fraction,
        "nic_egress_operating_reserve_bytes_per_sec": host["nic_egress_bytes_per_sec"] * reserve_fraction,
        "disk_write_operating_reserve_bytes_per_sec": host["disk_bytes_per_sec"] * reserve_fraction,
        "durable_headroom_fraction": durable_headroom,
        "protected_control_ram_bytes": wl["connections"] * float(cfg["transport_control_bytes"]),
        "scheduler_control_reserve_messages": 1,
        "scheduler_capacity_messages": int(cfg["q0_global_ingress_messages"]),
    }

    thresholds = {
        "pressure_fraction": pressure,
        "shed_fraction": shed,
        "ram_pressure_bytes": usable_ram * pressure,
        "ram_shed_bytes": usable_ram * shed,
        "cpu_pressure_cores": usable_cpu * pressure,
        "cpu_shed_cores": usable_cpu * shed,
        "nic_ingress_pressure_bytes_per_sec": usable_nic_in * pressure,
        "nic_ingress_shed_bytes_per_sec": usable_nic_in * shed,
        "nic_egress_pressure_bytes_per_sec": usable_nic_out * pressure,
        "nic_egress_shed_bytes_per_sec": usable_nic_out * shed,
        "disk_service_pressure_fraction": usable_disk_service * pressure,
        "disk_service_shed_fraction": usable_disk_service * shed,
        "configured_overload_hysteresis": {
            "enter_pressure_pct": cfg["q0_overflow_pressure_pct"],
            "enter_shed_pct": cfg["q0_overflow_shed_pct"],
            "recover_pressure_to_normal_pct": cfg.get("q0_overflow_pressure_recover_pct"),
            "recover_shed_to_pressure_pct": cfg.get("q0_overflow_shed_recover_pct"),
            "minimum_dwell_ms": cfg.get("q0_overload_dwell_ms"),
        },
    }

    result = {
        "model_version": model["model_version"],
        "scenario_id": scenario.get("id", scenario.get("scenario_id", "unnamed")),
        "prediction_status": "PREDICTED",
        "reported_inputs": {
            "connections": wl["connections"],
            "idle_connections": wl["idle_connections"],
            "tls_enabled": wl["tls_enabled"],
            "cluster_nodes": cluster_nodes,
            "active_subscriptions": wl["active_subscriptions"],
            "q0": copy.deepcopy(wl["q0"]),
            "q1": copy.deepcopy(wl["q1"]),
            "q2": copy.deepcopy(wl["q2"]),
        },
        "rates": rates,
        "resources": resources,
        "queues": queues,
        "reserves": reserves,
        "thresholds": thresholds,
        "admission_limits": limits,
        "admission": {
            "decision": decision,
            "permitted": permitted,
            "overload_state": state,
            "violations": violations,
            "missing_inputs": r.missing,
            "connection_envelope_required_bytes": envelope_required,
            "connection_envelope_budget_bytes": envelope_budget,
            "fsync_p99_floor_ms": fsync_floor_ms,
            "fsync_p99_budget_ms": fsync_budget,
        },
        "provenance": r.provenance,
        "assumptions_used": copy.deepcopy(scenario.get("assumptions", {})),
    }
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", default=str(DEFAULT_MODEL_PATH), help="versioned model JSON")
    parser.add_argument("--scenario-id", default="worked_example",
                        help="worked_example or a frozen validation point id")
    parser.add_argument("--scenario", help="path to a standalone scenario JSON file")
    parser.add_argument("--output", help="optional output JSON path")
    args = parser.parse_args(argv)
    try:
        model = load_model(args.model)
        if args.scenario:
            with Path(args.scenario).open(encoding="utf-8") as handle:
                scenario = json.load(handle)
        elif args.scenario_id == "worked_example":
            scenario = model["worked_example"]
        else:
            matches = [p for p in model["validation_points"] if p["id"] == args.scenario_id]
            if not matches:
                raise ModelError(f"unknown scenario id {args.scenario_id!r}")
            scenario = matches[0]["scenario"]
        result = evaluate(model, scenario)
    except (ModelError, OSError, json.JSONDecodeError) as exc:
        print(f"capacity_model: {exc}", file=sys.stderr)
        return 2
    rendered = json.dumps(result, indent=2, sort_keys=True) + "\n"
    if args.output:
        Path(args.output).write_text(rendered, encoding="utf-8")
    else:
        sys.stdout.write(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
