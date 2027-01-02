#!/usr/bin/env python3
"""Independent M0.1d transport-journal oracle and evidence verifier.

Reconstructs workload plans, payload digests, session counts, staged timing and
resource/network reconciliation from raw JSONL journals. It never trusts
generator summaries. Signed negative E2E observations are preserved and
reported with clock ambiguity; unreliable QUIC DATAGRAM receipts are a separate
series and are never counted as reliable delivery.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
import m0_common_workload as m0  # noqa: E402

MAX_LINE_BYTES = 256 * 1024
OUTCOME_VALUES = {"admitted", "rejected", "unknown"}

EVENT_FIELDS: dict[str, set[str]] = {
    "run_start": {
        "event", "run", "role", "transport", "address_family", "mode", "profile",
        "data_class", "schema", "at_local_ns", "config",
    },
    "workload_start": {"event", "at_local_ns"},
    "scheduled": {
        "event", "id", "publisher", "recipients", "digest", "payload_bytes", "t0_ns",
    },
    "attempted": {"event", "id", "attempt", "t1_ns"},
    "send_invocation": {"event", "id", "attempt", "t2_invoke_ns"},
    "send_completion": {
        "event", "id", "attempt", "status", "t2_complete_ns", "error",
    },
    "outcome": {"event", "id", "attempt", "outcome", "ta_ns", "note"},
    "session": {
        "event", "session_id", "side", "transport", "address_family", "remote_addr",
        "local_port", "connect_start_ns", "handshake_start_ns",
        "handshake_complete_ns", "success", "tls_version", "alpn", "server_name",
        "peer_cert_sha256", "failure_kind", "attempt_index", "client_id",
        "recipient", "idle",
    },
    "subscribed": {"event", "recipient", "transport", "at_local_ns"},
    "admission": {
        "event", "id", "attempt", "outcome", "at_local_ns", "recipients", "note",
    },
    "received": {
        "event", "id", "publisher", "recipient", "tr_local_ns", "digest",
        "payload_bytes", "identity_ok", "complete",
    },
    "datagram_received": {
        "event", "id", "publisher", "recipient", "tr_local_ns", "digest",
        "payload_bytes", "identity_ok", "complete", "declared_length_ok",
    },
    "incomplete_frame": {"event", "recipient", "at_local_ns", "reason", "received_bytes"},
    "datagram_drop": {"event", "id", "attempt", "recipient", "at_local_ns", "reason"},
    "path_migration": {
        "event", "session_id", "old_remote_addr", "new_remote_addr", "at_local_ns",
    },
    "mobility_rebind": {
        "event", "id", "old_local_addr", "new_local_addr", "at_local_ns",
    },
    "clock_sync": {
        "event", "phase", "t_g_send_ns", "t_g_recv_ns", "t_r_recv_ns",
        "t_r_send_ns", "rtt_ns", "offset_ns", "max_error_ns",
    },
    "stream_limit_boundary": {"event", "observed", "stream_index", "at_local_ns", "note"},
    "error": {"event", "message", "at_local_ns"},
    "run_end": {
        "event", "at_local_ns", "frames_expected", "frames_received",
        "sessions_expected", "sessions_established", "note", "cpu_user_ticks",
        "cpu_system_ticks", "max_rss_kb", "process_starttime_ticks",
    },
}


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        raise ValueError(f"missing journal {path.name}")
    raw = path.read_bytes()
    if raw and not raw.endswith(b"\n"):
        raise ValueError(f"{path.name}: missing trailing newline")
    events: list[dict[str, Any]] = []
    for lineno, line in enumerate(raw.splitlines(), 1):
        if len(line) > MAX_LINE_BYTES:
            raise ValueError(f"{path.name}:{lineno}: line exceeds bound")
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"{path.name}:{lineno}: invalid JSON: {exc}") from exc
        if not isinstance(obj, dict):
            raise ValueError(f"{path.name}:{lineno}: event is not an object")
        tag = obj.get("event")
        if not isinstance(tag, str) or tag not in EVENT_FIELDS:
            raise ValueError(f"{path.name}:{lineno}: unknown event {tag!r}")
        keys = set(obj)
        if keys != EVENT_FIELDS[tag]:
            raise ValueError(
                f"{path.name}:{lineno}: {tag} fields mismatch "
                f"missing={sorted(EVENT_FIELDS[tag] - keys)} extra={sorted(keys - EVENT_FIELDS[tag])}"
            )
        events.append(obj)
    if not events:
        raise ValueError(f"{path.name}: empty journal")
    return events


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def validate_event_shape(event: dict[str, Any]) -> None:
    tag = event["event"]
    if tag == "run_start":
        if event["schema"] != 1:
            raise ValueError("unsupported schema")
        if event["data_class"] != "real":
            raise ValueError("run_start data_class must be real")
        for key in (
            "run", "role", "transport", "address_family", "mode", "profile",
        ):
            if not isinstance(event[key], str) or not event[key]:
                raise ValueError(f"run_start.{key} invalid")
        if not _is_int(event["at_local_ns"]) or event["at_local_ns"] < 0:
            raise ValueError("run_start.at_local_ns invalid")
        if not isinstance(event["config"], dict):
            raise ValueError("run_start.config invalid")
    elif tag == "session":
        if event["side"] not in ("client", "server"):
            raise ValueError("session.side invalid")
        if not _is_int(event["session_id"]) or event["session_id"] <= 0:
            raise ValueError("session.session_id invalid")
        if not _is_int(event["local_port"]) or not 0 <= event["local_port"] <= 65535:
            raise ValueError("session.local_port invalid")
        if not isinstance(event["success"], bool):
            raise ValueError("session.success invalid")
        for key in ("connect_start_ns", "handshake_start_ns"):
            if not _is_int(event[key]) or event[key] < 0:
                raise ValueError(f"session.{key} invalid")
        if event["handshake_complete_ns"] is not None and (
            not _is_int(event["handshake_complete_ns"])
            or event["handshake_complete_ns"] < 0
        ):
            raise ValueError("session.handshake_complete_ns invalid")
        if event["success"] and event["handshake_complete_ns"] is None:
            raise ValueError("successful session missing handshake_complete_ns")
        if not event["success"] and not event["failure_kind"]:
            raise ValueError("failed session missing failure_kind")
    elif tag == "workload_start":
        if not _is_int(event["at_local_ns"]) or event["at_local_ns"] < 0:
            raise ValueError("workload_start.at_local_ns invalid")
    elif tag in ("scheduled", "attempted", "send_invocation", "admission", "datagram_drop"):
        for key in ("id", "attempt") if tag in ("attempted", "send_invocation", "admission", "datagram_drop") else ("id",):
            if not _is_int(event[key]) or event[key] < 0:
                raise ValueError(f"{tag}.{key} invalid")
        if tag == "scheduled":
            if not _is_int(event["publisher"]) or event["publisher"] < 0:
                raise ValueError("scheduled.publisher invalid")
            if not isinstance(event["recipients"], list) or not all(
                _is_int(r) and r >= 0 for r in event["recipients"]
            ):
                raise ValueError("scheduled.recipients invalid")
            if not isinstance(event["digest"], str) or len(event["digest"]) != 64:
                raise ValueError("scheduled.digest invalid")
            if not _is_int(event["payload_bytes"]) or event["payload_bytes"] <= 0:
                raise ValueError("scheduled.payload_bytes invalid")
            if not _is_int(event["t0_ns"]) or event["t0_ns"] < 0:
                raise ValueError("scheduled.t0_ns invalid")
        elif tag == "attempted":
            if not _is_int(event["t1_ns"]) or event["t1_ns"] < 0:
                raise ValueError("attempted.t1_ns invalid")
        elif tag == "send_invocation":
            if not _is_int(event["t2_invoke_ns"]) or event["t2_invoke_ns"] < 0:
                raise ValueError("send_invocation.t2_invoke_ns invalid")
        elif tag == "admission":
            if event["outcome"] not in OUTCOME_VALUES:
                raise ValueError("admission.outcome invalid")
            if not _is_int(event["at_local_ns"]) or event["at_local_ns"] < 0:
                raise ValueError("admission.at_local_ns invalid")
            if not _is_int(event["recipients"]) or event["recipients"] < 0:
                raise ValueError("admission.recipients invalid")
    elif tag == "send_completion":
        if event["status"] not in ("completed", "failed", "unknown"):
            raise ValueError("send_completion.status invalid")
        if event["status"] == "completed":
            if not _is_int(event["t2_complete_ns"]) or event["t2_complete_ns"] < 0:
                raise ValueError("completed send missing t2_complete_ns")
        elif event["t2_complete_ns"] is not None:
            raise ValueError("non-completed send must not have t2_complete_ns")
    elif tag == "outcome":
        if event["outcome"] not in OUTCOME_VALUES:
            raise ValueError("outcome value invalid")
        if event["outcome"] == "unknown":
            if event["ta_ns"] is not None:
                raise ValueError("unknown outcome must not have ta_ns")
        elif not _is_int(event["ta_ns"]) or event["ta_ns"] < 0:
            raise ValueError("definite outcome requires ta_ns")
    elif tag == "received":
        if not _is_int(event["id"]) or not _is_int(event["recipient"]):
            raise ValueError("received ids invalid")
        if event["publisher"] is not None and not _is_int(event["publisher"]):
            raise ValueError("received.publisher invalid")
        if not _is_int(event["tr_local_ns"]) or event["tr_local_ns"] < 0:
            raise ValueError("received.tr_local_ns invalid")
        if not isinstance(event["digest"], str) or len(event["digest"]) != 64:
            raise ValueError("received.digest invalid")
        if not _is_int(event["payload_bytes"]) or event["payload_bytes"] <= 0:
            raise ValueError("received.payload_bytes invalid")
        if not isinstance(event["identity_ok"], bool) or not isinstance(event["complete"], bool):
            raise ValueError("received flags invalid")
    elif tag == "datagram_received":
        if not _is_int(event["id"]) or not _is_int(event["recipient"]):
            raise ValueError("datagram_received ids invalid")
        if event["publisher"] is not None and not _is_int(event["publisher"]):
            raise ValueError("datagram_received.publisher invalid")
        if not _is_int(event["tr_local_ns"]) or event["tr_local_ns"] < 0:
            raise ValueError("datagram_received.tr_local_ns invalid")
        if not isinstance(event["digest"], str) or len(event["digest"]) != 64:
            raise ValueError("datagram_received.digest invalid")
        if not _is_int(event["payload_bytes"]) or event["payload_bytes"] <= 0:
            raise ValueError("datagram_received.payload_bytes invalid")
        for key in ("identity_ok", "complete", "declared_length_ok"):
            if not isinstance(event[key], bool):
                raise ValueError(f"datagram_received.{key} invalid")
    elif tag in ("datagram_received", "incomplete_frame", "datagram_drop", "error"):
        pass
    elif tag in ("subscribed", "path_migration", "mobility_rebind", "clock_sync", "stream_limit_boundary"):
        if tag == "clock_sync":
            for key in ("t_g_send_ns", "t_g_recv_ns", "t_r_recv_ns", "t_r_send_ns",
                        "rtt_ns", "max_error_ns"):
                if not _is_int(event[key]) or event[key] < 0:
                    raise ValueError(f"clock_sync.{key} invalid")
            if not _is_int(event["offset_ns"]):
                raise ValueError("clock_sync.offset_ns invalid")
        elif tag == "stream_limit_boundary":
            if not isinstance(event["observed"], str) or not event["observed"]:
                raise ValueError("stream_limit_boundary.observed invalid")
            if not _is_int(event["stream_index"]) or event["stream_index"] < 0:
                raise ValueError("stream_limit_boundary.stream_index invalid")
        elif tag == "subscribed":
            if not _is_int(event["recipient"]) or event["recipient"] < 0:
                raise ValueError("subscribed.recipient invalid")
            if not _is_int(event["at_local_ns"]) or event["at_local_ns"] < 0:
                raise ValueError("subscribed.at_local_ns invalid")
        elif tag in ("path_migration", "mobility_rebind"):
            if not _is_int(event["at_local_ns"]) or event["at_local_ns"] < 0:
                raise ValueError(f"{tag}.at_local_ns invalid")
    elif tag == "incomplete_frame":
        if not _is_int(event["at_local_ns"]) or event["at_local_ns"] < 0:
            raise ValueError("incomplete_frame.at_local_ns invalid")
        if not _is_int(event["received_bytes"]) or event["received_bytes"] < 0:
            raise ValueError("incomplete_frame.received_bytes invalid")
        if event["recipient"] is not None and not _is_int(event["recipient"]):
            raise ValueError("incomplete_frame.recipient invalid")
    elif tag == "run_end":
        if not _is_int(event["at_local_ns"]) or event["at_local_ns"] < 0:
            raise ValueError("run_end.at_local_ns invalid")
        for key in ("frames_expected", "frames_received", "sessions_expected",
                    "sessions_established", "cpu_user_ticks", "cpu_system_ticks",
                    "max_rss_kb", "process_starttime_ticks"):
            if event[key] is not None and (not _is_int(event[key]) or event[key] < 0):
                raise ValueError(f"run_end.{key} invalid")
    elif tag == "datagram_drop":
        if not _is_int(event["at_local_ns"]) or event["at_local_ns"] < 0:
            raise ValueError("datagram_drop.at_local_ns invalid")
        if not _is_int(event["recipient"]) or event["recipient"] < 0:
            raise ValueError("datagram_drop.recipient invalid")


def clock_summary(gen_events: list[dict[str, Any]]) -> dict[str, Any]:
    syncs = []
    for event in gen_events:
        if event["event"] != "clock_sync":
            continue
        if event["phase"] not in ("before", "after"):
            raise ValueError("clock_sync phase invalid")
        rtt = event["t_g_recv_ns"] - event["t_g_send_ns"]
        if rtt < 0:
            raise ValueError("clock_sync negative generator RTT")
        if rtt != event["rtt_ns"]:
            raise ValueError("clock_sync rtt mismatch")
        left = event["t_r_recv_ns"] - event["t_g_send_ns"]
        right = event["t_r_send_ns"] - event["t_g_recv_ns"]
        offset = (left + right) // 2
        if offset != event["offset_ns"]:
            raise ValueError("clock_sync offset mismatch")
        error = rtt // 2 + rtt % 2
        if error != event["max_error_ns"]:
            raise ValueError("clock_sync max_error mismatch")
        syncs.append((event["phase"], event["offset_ns"], rtt))
    if not syncs:
        raise ValueError("real journal requires clock_sync evidence")
    phases = {phase for phase, _, _ in syncs}
    if phases != {"before", "after"}:
        raise ValueError("clock_sync requires before and after phases")
    lower = None
    upper = None
    max_rtt = 0
    offsets = []
    for _phase, offset, rtt in syncs:
        bound = (rtt + 1) // 2
        lo, hi = offset - bound, offset + bound
        lower = lo if lower is None else max(lower, lo)
        upper = hi if upper is None else min(upper, hi)
        max_rtt = max(max_rtt, rtt)
        offsets.append(offset)
    assert lower is not None and upper is not None
    if lower > upper:
        raise ValueError(f"clock_sync intervals do not intersect ({lower} > {upper})")
    offset = (lower + upper) // 2
    error = max(offset - lower, upper - offset)
    return {
        "syncs": len(syncs),
        "offset_ns": offset,
        "clock_error_ns": error,
        "max_sync_rtt_ns": max_rtt,
        "drift_ns": max(offsets) - min(offsets),
        "before_syncs": sum(1 for p, _, _ in syncs if p == "before"),
        "after_syncs": sum(1 for p, _, _ in syncs if p == "after"),
    }


def metric_summary(values: list[int]) -> dict[str, Any]:
    if not values:
        return {"n": 0}
    def q(num: int, den: int) -> int | None:
        return m0.nearest_rank(values, num, den)
    p50 = q(50, 100)
    p99 = q(99, 100)
    return {
        "n": len(values),
        "min": min(values),
        "max": max(values),
        "negative_count": sum(1 for v in values if v < 0),
        "p50": p50,
        "p95": q(95, 100),
        "p99": p99,
        "p99_9": q(999, 1000),
        "jitter_p99_minus_p50": None if p50 is None or p99 is None else p99 - p50,
    }


def session_metrics(sessions: list[dict[str, Any]]) -> dict[str, Any]:
    successes = [s for s in sessions if s["success"]]
    failures = [s for s in sessions if not s["success"]]
    secure = [
        s["handshake_complete_ns"] - s["connect_start_ns"]
        for s in successes
    ]
    handshake = [
        s["handshake_complete_ns"] - s["handshake_start_ns"]
        for s in successes
    ]
    return {
        "total": len(sessions),
        "success": len(successes),
        "failures": len(failures),
        "failure_kinds": sorted({s["failure_kind"] for s in failures if s["failure_kind"]}),
        "time_to_secure": metric_summary(secure),
        "tls_handshake": metric_summary(handshake),
        "tls_versions": sorted({s["tls_version"] for s in successes if s["tls_version"]}),
        "alpn": sorted({s["alpn"] for s in successes if s["alpn"]}),
    }


def load_workload_config(config: dict[str, Any]) -> dict[str, Any]:
    keys = (
        "seed", "messages", "recipients", "payload_bytes", "rate",
        "interval_ns", "first_t0_ns", "publishers",
        "max_generator_lateness_ns", "max_delivery_latency_ns",
    )
    return {key: config[key] for key in keys}


def parse_lo_dev(text: str) -> dict[str, int]:
    result: dict[str, int] = {}
    for line in text.splitlines():
        if ":" not in line:
            continue
        name, rest = line.split(":", 1)
        if name.strip() != "lo":
            continue
        parts = rest.split()
        if len(parts) < 16:
            continue
        labels = [
            "rx_bytes", "rx_packets", "rx_errs", "rx_drop", "rx_fifo", "rx_frame",
            "rx_compressed", "rx_multicast", "tx_bytes", "tx_packets", "tx_errs",
            "tx_drop", "tx_fifo", "tx_colls", "tx_carrier", "tx_compressed",
        ]
        for label, value in zip(labels, parts[:16]):
            result[label] = int(value)
    if not result:
        raise ValueError("lo counters missing")
    return result


def parse_sockstat(text: str) -> dict[str, dict[str, int]]:
    out: dict[str, dict[str, int]] = {}
    for line in text.splitlines():
        if ":" not in line:
            continue
        key, rest = line.split(":", 1)
        out[key.strip().lower()] = {}
        parts = rest.split()
        for i in range(0, len(parts) - 1, 2):
            try:
                out[key.strip().lower()][parts[i]] = int(parts[i + 1])
            except ValueError:
                continue
    return out


def parse_ss_skmem(text: str) -> dict[str, int]:
    match = re.search(r"skmem:\(([^)]*)\)", text)
    if not match:
        return {}
    fields: dict[str, int] = {}
    for key, value in re.findall(r"([a-z]+)(\d+)", match.group(1)):
        fields[key] = int(value)
    return fields


def parse_ss_sockets(text: str) -> list[dict[str, Any]]:
    sockets: list[dict[str, Any]] = []
    current: dict[str, Any] | None = None
    for raw in text.splitlines():
        if not raw.strip():
            continue
        if raw[0].isspace():
            if current is not None and not current.get("skmem"):
                fields = parse_ss_skmem(raw)
                if fields:
                    current["skmem"] = fields
            continue
        tokens = raw.split()
        if len(tokens) < 5 or tokens[0] == "State":
            continue
        state, recv_q, send_q, local, peer = tokens[:5]
        current = {
            "state": state,
            "recv_q": recv_q,
            "send_q": send_q,
            "local": local,
            "peer": peer,
            "pids": sorted({int(x) for x in re.findall(r"pid=(\d+)", raw)}),
            "skmem": parse_ss_skmem(raw),
        }
        sockets.append(current)
    return sockets


def _address_port(address: str) -> int | None:
    if address.startswith("["):
        marker = address.rfind("]:")
        if marker < 0:
            return None
        port = address[marker + 2:]
    else:
        if ":" not in address:
            return None
        port = address.rsplit(":", 1)[1]
    try:
        return int(port)
    except ValueError:
        return None


def _data_port_from_result(result_info: dict[str, Any]) -> int | None:
    ready = result_info.get("server_ready")
    if not isinstance(ready, dict):
        return None
    address = ready.get("addr")
    if not isinstance(address, str):
        return None
    return _address_port(address)


_SKMEM_REQUIRED = ("r", "rb", "f", "w", "o", "bl", "tb")


def attribute_live_socket_memory(
    config: dict[str, Any],
    result_info: dict[str, Any],
    network: dict[str, Any],
) -> tuple[dict[str, Any] | None, list[str]]:
    """Independently attribute live socket memory from raw ss snapshots.

    Allocated bytes = rmem_alloc (r) + wmem_queued (w) + fwd_alloc (f) +
    opt_mem (o) + backlog (bl). Configured buffer limits are reported
    separately as rb + tb; t (wmem_alloc refcount on this kernel) and d
    (drop counter) are retained in raw checkpoint output but not treated as
    bytes or cumulative memory.
    """
    lsm = network.get("live_socket_memory")
    if lsm is None:
        return None, []
    if not isinstance(lsm, dict):
        return None, ["live_socket_memory not object"]
    errors: list[str] = []
    if lsm.get("schema") != "m0d-live-socket-memory-v1":
        errors.append("live_socket_memory schema mismatch")
    availability = lsm.get("availability")
    if availability == "NOT_APPLICABLE":
        checkpoints = lsm.get("checkpoints")
        if checkpoints not in (None, []):
            errors.append("NOT_APPLICABLE live_socket_memory has checkpoints")
        return {
            "availability": "NOT_APPLICABLE",
            "note": lsm.get("note"),
            "errors": errors,
        }, errors
    if availability != "MEASURED":
        errors.append(f"live_socket_memory availability {availability!r} invalid")
        return None, errors
    checkpoints = lsm.get("checkpoints")
    if not isinstance(checkpoints, list) or not checkpoints:
        errors.append("live_socket_memory has no checkpoints")
        return None, errors
    selected = [cp for cp in checkpoints if isinstance(cp, dict) and cp.get("phase") == "live_before_stop"]
    if not selected:
        errors.append("live_socket_memory missing live_before_stop checkpoint")
        return None, errors
    cp = selected[-1]
    roles_raw = cp.get("roles")
    if not isinstance(roles_raw, dict) or not roles_raw:
        errors.append("live_socket_memory checkpoint missing role pids")
        return None, errors
    pid_roles: dict[int, str] = {}
    for role, pid in roles_raw.items():
        if not isinstance(role, str) or not isinstance(pid, int):
            errors.append("live_socket_memory invalid role pid mapping")
            return None, errors
        pid_roles[pid] = role
    data_port = cp.get("data_port")
    if not isinstance(data_port, int):
        data_port = _data_port_from_result(result_info)
    if not isinstance(data_port, int):
        errors.append("live_socket_memory missing data port")
        return None, errors
    expected_sessions = int(config.get("recipients", 0)) + int(config.get("idle_connections", 0))
    if expected_sessions <= 0:
        errors.append("live_socket_memory expected live sessions is not positive")
        return None, errors
    transport = config.get("transport")
    role_stats: dict[str, dict[str, Any]] = {}
    for role in sorted(set(pid_roles.values())):
        role_stats[role] = {
            "tcp_sockets": 0,
            "udp_sockets": 0,
            "allocated_bytes": 0,
            "buffer_limit_bytes": 0,
            "raw_skmem_totals": {},
        }
    for key, family in (("ss_tcp", "tcp"), ("ss_udp", "udp")):
        raw_obj = cp.get(key)
        if not isinstance(raw_obj, dict):
            errors.append(f"live_socket_memory missing {key}")
            continue
        if raw_obj.get("returncode") != 0:
            errors.append(f"live_socket_memory {key} returncode {raw_obj.get('returncode')!r}")
        stdout = raw_obj.get("stdout")
        if not isinstance(stdout, str):
            errors.append(f"live_socket_memory {key} stdout missing")
            continue
        for sock in parse_ss_sockets(stdout):
            socket_roles = sorted({pid_roles[p] for p in sock["pids"] if p in pid_roles})
            if not socket_roles:
                continue
            if len(socket_roles) > 1:
                errors.append(f"live_socket_memory socket owned by multiple roles {socket_roles}")
                continue
            local_port = _address_port(sock["local"])
            peer_port = _address_port(sock["peer"])
            if family == "tcp":
                if sock["state"] == "LISTEN":
                    continue
                if local_port != data_port and peer_port != data_port:
                    continue
            else:
                if "server" in socket_roles and local_port != data_port:
                    continue
            skmem = sock.get("skmem") or {}
            missing = [name for name in _SKMEM_REQUIRED if name not in skmem]
            if missing:
                errors.append(
                    f"live_socket_memory {family} socket missing skmem fields {missing}"
                )
                continue
            allocated = (
                int(skmem.get("r", 0))
                + int(skmem.get("w", 0))
                + int(skmem.get("f", 0))
                + int(skmem.get("o", 0))
                + int(skmem.get("bl", 0))
            )
            buffer_limit = int(skmem.get("rb", 0)) + int(skmem.get("tb", 0))
            for role in socket_roles:
                stats = role_stats[role]
                stats[f"{family}_sockets"] += 1
                stats["allocated_bytes"] += allocated
                stats["buffer_limit_bytes"] += buffer_limit
                totals = stats["raw_skmem_totals"]
                for field, value in skmem.items():
                    totals[field] = totals.get(field, 0) + int(value)
    server = role_stats.get("server")
    receiver = role_stats.get("receiver")
    if server is None or receiver is None:
        errors.append("live_socket_memory missing server or receiver role")
    else:
        if transport == "tcp_tls13":
            if server["tcp_sockets"] != expected_sessions:
                errors.append(
                    f"live_socket_memory server tcp sockets {server['tcp_sockets']} != {expected_sessions}"
                )
            if receiver["tcp_sockets"] != expected_sessions:
                errors.append(
                    f"live_socket_memory receiver tcp sockets {receiver['tcp_sockets']} != {expected_sessions}"
                )
            if server["udp_sockets"] or receiver["udp_sockets"]:
                errors.append("live_socket_memory unexpected udp sockets for tcp_tls13")
            scope = "per_accepted_tcp_socket"
        elif transport in ("quic_stream", "quic_datagram"):
            if server["udp_sockets"] != 1:
                errors.append(
                    f"live_socket_memory shared server udp sockets {server['udp_sockets']} != 1"
                )
            if receiver["udp_sockets"] != expected_sessions:
                errors.append(
                    f"live_socket_memory receiver udp sockets {receiver['udp_sockets']} != {expected_sessions}"
                )
            if server["tcp_sockets"] or receiver["tcp_sockets"]:
                errors.append("live_socket_memory unexpected tcp data sockets for quic transport")
            scope = "shared_udp_endpoint_aggregate"
        else:
            errors.append(f"live_socket_memory unsupported transport {transport!r}")
            scope = "unknown"
    server_alloc = None
    server_limit = None
    if server is not None:
        server_alloc = server["allocated_bytes"] / expected_sessions
        server_limit = server["buffer_limit_bytes"] / expected_sessions
        for stats in role_stats.values():
            stats["allocated_bytes_per_connection"] = stats["allocated_bytes"] / expected_sessions
            stats["buffer_limit_bytes_per_connection"] = stats["buffer_limit_bytes"] / expected_sessions
    result = {
        "availability": "MEASURED",
        "checkpoint_phase": cp.get("phase"),
        "expected_live_sessions": expected_sessions,
        "data_port": data_port,
        "transport": transport,
        "allocation_scope": scope,
        "roles": role_stats,
        "server_kernel_socket_allocated_bytes_per_connection": server_alloc,
        "server_kernel_socket_buffer_limit_bytes_per_connection": server_limit,
        "definition": (
            "allocated_bytes = ss skmem r+w+f+o+bl per attributed data socket; "
            "buffer_limit_bytes = configured rb+tb; excludes kernel struct sock "
            "overhead not exposed by socket diagnostics"
        ),
        "shared_endpoint_note": (
            "QUIC server uses one shared UDP socket; server per-connection values are "
            "aggregate shared-endpoint values divided by live sessions, not isolated "
            "per-connection kernel allocations"
            if transport in ("quic_stream", "quic_datagram") else None
        ),
        "legacy_sockstat_note": (
            "/proc/net/sockstat tcp/udp mem counters are host-global, not netns/role "
            "attributable, and are retained only as context"
        ),
        "errors": errors,
    }
    return result, errors


def resource_summary(
    run_dir: Path,
    role_journals: dict[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    samples: list[dict[str, Any]] = []
    path = run_dir / "resources.jsonl"
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            obj = json.loads(line)
            if not isinstance(obj, dict):
                raise ValueError("resource sample not object")
            for key in ("t_ns", "pid", "role", "cpu_user_ticks", "cpu_system_ticks", "rss_kb", "fd_count"):
                if key not in obj:
                    raise ValueError(f"resource sample missing {key}")
            samples.append(obj)
    runs = {}
    for role, events in role_journals.items():
        ends = [e for e in events if e["event"] == "run_end"]
        if len(ends) != 1:
            raise ValueError(f"{role}: expected one run_end, found {len(ends)}")
        end = ends[0]
        for key in ("cpu_user_ticks", "cpu_system_ticks", "max_rss_kb", "process_starttime_ticks"):
            if end[key] is None:
                raise ValueError(f"{role}: run_end missing {key}")
        role_samples = [s for s in samples if s["role"] == role]
        if not role_samples:
            raise ValueError(f"{role}: no resource samples")
        start_vals = {s.get("process_starttime_ticks") for s in role_samples}
        if end["process_starttime_ticks"] not in start_vals:
            raise ValueError(f"{role}: run_end starttime not observed by sampler")
        last = max(role_samples, key=lambda s: s["t_ns"])
        runs[role] = {
            "cpu_user_ticks": end["cpu_user_ticks"],
            "cpu_system_ticks": end["cpu_system_ticks"],
            "max_rss_kb": end["max_rss_kb"],
            "process_starttime_ticks": end["process_starttime_ticks"],
            "sampler_samples": len(role_samples),
            "sampler_max_rss_kb": max(s["rss_kb"] for s in role_samples),
            "sampler_last_cpu_ticks": last["cpu_user_ticks"] + last["cpu_system_ticks"],
            "sampler_last_fd_count": last["fd_count"],
        }
    return {"samples": len(samples), "roles": runs}


def reconcile_run(run_dir: str | Path) -> dict[str, Any]:
    run_dir = Path(run_dir)
    reasons: list[str] = []
    result: dict[str, Any] = {
        "run_dir": str(run_dir),
        "valid": False,
        "status": "FAIL",
        "reasons": reasons,
    }
    try:
        config = json.loads((run_dir / "config.json").read_text(encoding="utf-8"))
    except Exception as exc:
        reasons.append(f"config: {exc}")
        return result
    transport = config.get("transport")
    mode = config.get("mode")
    profile = config.get("profile")
    family = config.get("address_family")
    result.update({
        "run": config.get("run"),
        "profile": profile,
        "mode": mode,
        "transport": transport,
        "address_family": family,
    })
    process_info: dict[str, Any] = {}
    result_file = run_dir / "result.json"
    if result_file.is_file():
        try:
            process_info = json.loads(result_file.read_text(encoding="utf-8"))
        except Exception as exc:
            reasons.append(f"result.json: {exc}")
        if process_info:
            if process_info.get("orchestration_ok") is not True:
                reasons.append("orchestration not ok")
            for name, rc in (process_info.get("exit_codes") or {}).items():
                if rc != 0:
                    reasons.append(f"process {name} exit {rc}")
    else:
        reasons.append("missing result.json")
    journal_paths: dict[str, Path] = {
        "server": run_dir / "server.jsonl",
    }
    if mode == "reconnect":
        journal_paths["reconnect"] = run_dir / "reconnect.jsonl"
    elif mode == "boundary":
        journal_paths["boundary"] = run_dir / "boundary.jsonl"
    else:
        journal_paths["receiver"] = run_dir / "receiver.jsonl"
        if mode in ("workload", "mobility"):
            journal_paths["generator"] = run_dir / "generator.jsonl"
    journals: dict[str, list[dict[str, Any]]] = {}
    try:
        for role, path in journal_paths.items():
            events = load_jsonl(path)
            for lineno, event in enumerate(events, 1):
                try:
                    validate_event_shape(event)
                except ValueError as exc:
                    raise ValueError(f"{path.name}:{lineno}: {exc}") from exc
            if events[0]["event"] != "run_start":
                raise ValueError(f"{path.name}: first event is not run_start")
            starts = [e for e in events if e["event"] == "run_start"]
            if len(starts) != 1:
                raise ValueError(f"{path.name}: expected one run_start")
            start = starts[0]
            if start["config"] != config:
                raise ValueError(f"{path.name}: run_start config differs from config.json")
            expected_role = role if role in ("server", "receiver", "generator") else role
            if start["role"] != expected_role:
                raise ValueError(f"{path.name}: role mismatch")
            if start["transport"] != transport or start["mode"] != mode:
                raise ValueError(f"{path.name}: transport/mode mismatch")
            if start["profile"] != profile or start["address_family"] != family:
                raise ValueError(f"{path.name}: profile/family mismatch")
            if events[-1]["event"] != "run_end":
                raise ValueError(f"{path.name}: last event is not run_end")
            journals[role] = events
    except ValueError as exc:
        reasons.append(str(exc))
        return result
    result["journals"] = {role: len(events) for role, events in journals.items()}

    # Any explicit error or incomplete frame is a run failure.
    for role, events in journals.items():
        for e in events:
            if e["event"] == "error":
                reasons.append(f"{role}: error: {e['message']}")
            elif e["event"] == "incomplete_frame":
                reasons.append(f"{role}: incomplete frame: {e['reason']}")

    client_sessions = [
        e for role in journals for e in journals[role]
        if e["event"] == "session" and e["side"] == "client"
    ]
    server_sessions = [
        e for e in journals.get("server", []) if e["event"] == "session"
    ]
    server_success = [s for s in server_sessions if s["success"]]
    client_success = [s for s in client_sessions if s["success"]]
    result["sessions"] = {
        "client": session_metrics(client_sessions),
        "server": session_metrics(server_sessions),
    }
    if not client_sessions or len(client_sessions) != len(client_success):
        reasons.append("client session failure or missing sessions")
    if len(server_success) != len(client_success):
        reasons.append(
            f"server accepted sessions {len(server_success)} != client success {len(client_success)}"
        )
    for s in client_success + server_success:
        if s["tls_version"] != "TLSv1_3":
            reasons.append("session not TLSv1_3")
        if s["alpn"] != "rovqet-m0d/1":
            reasons.append("session ALPN mismatch")
        if s["side"] == "client" and transport == "tcp_tls13":
            if not s["peer_cert_sha256"]:
                reasons.append("TLS client missing verified peer certificate digest")

    # Process/resource/network raw evidence.
    try:
        result["resources"] = resource_summary(run_dir, journals)
    except Exception as exc:
        reasons.append(f"resources: {exc}")
    try:
        network = json.loads((run_dir / "network.json").read_text(encoding="utf-8"))
        clk_tck = int(network["clk_tck"])
        page_size = int(network["page_size"])
        before = network["lo_before"]
        after = network["lo_after"]
        delta = {k: int(after[k]) - int(before[k]) for k in before}
        if any(v < 0 for v in delta.values()):
            raise ValueError("negative interface delta")
        sock_before = parse_sockstat(network["sockstat_before"])
        sock_after = parse_sockstat(network["sockstat_after"])
        result["network"] = {
            "delta": delta,
            "qdisc_command": network.get("qdisc_command"),
            "qdisc_applied": network.get("qdisc_applied"),
            "qdisc_after": network.get("qdisc_after"),
            "sockstat_before": sock_before,
            "sockstat_after": sock_after,
            "clk_tck": clk_tck,
            "page_size": page_size,
        }
        if "resources" in result and "roles" in result["resources"]:
            total_cpu_ticks = 0
            total_rss_kb = 0
            for role, role_res in result["resources"]["roles"].items():
                total_cpu_ticks += role_res["cpu_user_ticks"] + role_res["cpu_system_ticks"]
                total_rss_kb += role_res["max_rss_kb"]
            conn_count = len(client_success)
            if conn_count > 0:
                cpu_ns = total_cpu_ticks * 1_000_000_000 / clk_tck
                result["resources"]["aggregate"] = {
                    "connections": conn_count,
                    "total_cpu_ticks": total_cpu_ticks,
                    "total_cpu_ns": cpu_ns,
                    "cpu_ns_per_1k_connections": cpu_ns / conn_count * 1000,
                    "total_process_max_rss_kb": total_rss_kb,
                    "process_rss_bytes_per_connection": total_rss_kb * 1024 / conn_count,
                    "tcp_sockstat_mem_pages": sock_after.get("tcp", {}).get("mem"),
                    "udp_sockstat_mem_pages": sock_after.get("udp", {}).get("mem"),
                    "kernel_socket_memory_approx_bytes": (
                        (sock_after.get("tcp", {}).get("mem", 0)
                         + sock_after.get("udp", {}).get("mem", 0)) * page_size
                    ),
                    "kernel_socket_memory_note": (
                        "aggregate host-netns socket memory approximation; per-connection "
                        "kernel attribution remains AMBIGUOUS"
                    ),
                }
        live_socket, live_errors = attribute_live_socket_memory(config, process_info, network)
        if live_socket is not None and "resources" in result:
            result["resources"]["live_socket_memory"] = live_socket
        if live_errors:
            reasons.extend(f"live_socket_memory: {error}" for error in live_errors)
        if live_socket is not None and "resources" in result:
            aggregate = result["resources"].get("aggregate")
            if isinstance(aggregate, dict):
                aggregate["kernel_socket_memory_note"] = (
                    "legacy /proc/net/sockstat mem counters are host-global and not role "
                    "attributable; see live_socket_memory for live per-role socket attribution"
                )
                if live_socket.get("availability") == "MEASURED":
                    aggregate["server_kernel_socket_allocated_bytes_per_connection"] = (
                        live_socket.get("server_kernel_socket_allocated_bytes_per_connection")
                    )
                    aggregate["server_kernel_socket_buffer_limit_bytes_per_connection"] = (
                        live_socket.get("server_kernel_socket_buffer_limit_bytes_per_connection")
                    )
                    aggregate["kernel_socket_memory_attribution_scope"] = live_socket.get(
                        "allocation_scope"
                    )
    except Exception as exc:
        reasons.append(f"network: {exc}")

    if mode == "idle":
        expected = config["idle_connections"]
        if len(client_sessions) != expected:
            reasons.append(f"idle client sessions {len(client_sessions)} != {expected}")
        receiver_end = [e for e in journals["receiver"] if e["event"] == "run_end"][0]
        if receiver_end["sessions_established"] != expected:
            reasons.append("idle receiver sessions_established mismatch")
        result["counts"] = {"expected_sessions": expected, "client_sessions": len(client_sessions)}
        phase = process_info.get("phase_cpu") if isinstance(process_info, dict) else None
        if isinstance(phase, dict) and "network" in result:
            clk_tck = result["network"]["clk_tck"]
            idle_phase = {}
            for role in ("server", "receiver"):
                entries = phase.get(role, [])
                ready = next((e for e in entries if e.get("phase") == "ready"), None)
                before = next((e for e in reversed(entries) if e.get("phase") == "before_stop"), None)
                if ready is None or before is None:
                    reasons.append(f"idle phase_cpu missing {role} markers")
                    continue
                if ready.get("process_starttime_ticks") != before.get("process_starttime_ticks"):
                    reasons.append(f"idle phase_cpu {role} pid/process changed")
                    continue
                delta = (
                    (before["cpu_user_ticks"] - ready["cpu_user_ticks"])
                    + (before["cpu_system_ticks"] - ready["cpu_system_ticks"])
                )
                if delta < 0:
                    reasons.append(f"idle phase_cpu negative delta {role}")
                    continue
                idle_phase[role] = {
                    "idle_cpu_ticks": delta,
                    "idle_cpu_ns": delta * 1_000_000_000 / clk_tck,
                    "idle_cpu_ns_per_session": (
                        delta * 1_000_000_000 / clk_tck / expected if expected else None
                    ),
                }
            if idle_phase:
                result["resources"]["idle_phase"] = idle_phase
        result["valid"] = not reasons
        result["status"] = "PASS" if not reasons else "FAIL"
        return result

    if mode == "reconnect":
        expected = config["clients"] * config["reconnect_attempts"]
        if len(client_sessions) != expected:
            reasons.append(f"reconnect attempts {len(client_sessions)} != {expected}")
        attempt_ids = sorted(
            (s["client_id"], s["attempt_index"]) for s in client_sessions
        )
        if len(set(attempt_ids)) != len(attempt_ids):
            reasons.append("duplicate reconnect attempt identity")
        result["counts"] = {
            "expected_attempts": expected,
            "client_attempts": len(client_sessions),
            "successes": len(client_success),
        }
        result["valid"] = not reasons
        result["status"] = "PASS" if not reasons else "FAIL"
        return result

    if mode == "boundary":
        boundary_events = journals["boundary"]
        limits = [e for e in boundary_events if e["event"] == "stream_limit_boundary"]
        if len(limits) != 1:
            reasons.append("boundary run requires one stream_limit_boundary event")
        else:
            obs = limits[0]["observed"]
            if config["quic_max_concurrent_bidi_streams"] != 1:
                reasons.append("boundary stream limit config is not 1")
            if obs != "blocked_until_timeout":
                reasons.append(f"stream limit boundary observed {obs}")
        if len(client_sessions) != 1:
            reasons.append("boundary session count != 1")
        result["counts"] = {"boundary_events": len(limits), "sessions": len(client_sessions)}
        result["valid"] = not reasons
        result["status"] = "PASS" if not reasons else "FAIL"
        return result

    # Workload / mobility (reliable or datagram).
    if transport not in ("tcp_tls13", "quic_stream", "quic_datagram"):
        reasons.append("unsupported transport")
    if mode == "mobility" and transport != "quic_stream":
        reasons.append("mobility comparison only defined for quic_stream")
    if config["messages"] == 0:
        reasons.append("workload mode with zero messages")
        result["valid"] = False
        result["status"] = "FAIL"
        return result
    try:
        plan = m0.build_plan(load_workload_config(config))
    except Exception as exc:
        reasons.append(f"plan: {exc}")
        return result
    messages = {m["id"]: m for m in plan["messages"]}
    generator = journals.get("generator", [])
    receiver = journals.get("receiver", [])
    server = journals.get("server", [])
    is_datagram = transport == "quic_datagram"
    workload_starts = [e for e in generator if e["event"] == "workload_start"]
    if len(workload_starts) != 1:
        reasons.append(f"generator workload_start count {len(workload_starts)} != 1")
        work_start_ns = 0
    else:
        work_start_ns = workload_starts[0]["at_local_ns"]

    # Stage events in generator journal.
    stage: dict[int, dict[str, list[dict[str, Any]]]] = {
        m["id"]: {"scheduled": [], "attempted": [], "send_invocation": [],
                  "send_completion": [], "outcome": []}
        for m in plan["messages"]
    }
    for e in generator:
        tag = e["event"]
        if tag in ("scheduled", "attempted", "send_invocation", "send_completion", "outcome"):
            if e["id"] not in stage:
                reasons.append(f"foreign generator message id {e['id']}")
                continue
            stage[e["id"]][tag].append(e)
    counts = {
        "scheduled": 0, "attempted": 0, "send_invoked": 0, "send_completed": 0,
        "send_failed": 0, "send_unknown": 0, "outcome_admitted": 0,
        "outcome_rejected": 0, "outcome_unknown": 0,
    }
    t2_by_id: dict[int, int] = {}
    t2i_by_id: dict[int, int] = {}
    outcome_by_id: dict[int, str] = {}
    schedule_lateness: list[int] = []
    send_duration: list[int] = []
    outcome_latency: list[int] = []
    for m in plan["messages"]:
        mid = m["id"]
        groups = stage[mid]
        for tag in ("scheduled", "attempted", "send_invocation", "send_completion", "outcome"):
            if len(groups[tag]) != 1:
                reasons.append(f"message {mid}: {tag} count {len(groups[tag])}")
        if any(len(groups[t]) != 1 for t in groups):
            continue
        sched = groups["scheduled"][0]
        for key in ("publisher", "recipients", "digest", "payload_bytes", "t0_ns"):
            if sched[key] != m[key]:
                reasons.append(f"message {mid}: scheduled {key} mismatch")
        att = groups["attempted"][0]
        inv = groups["send_invocation"][0]
        comp = groups["send_completion"][0]
        out = groups["outcome"][0]
        counts["scheduled"] += 1
        counts["attempted"] += 1
        counts["send_invoked"] += 1
        t1 = att["t1_ns"]
        t2i = inv["t2_invoke_ns"]
        t2c = comp["t2_complete_ns"]
        effective_t0 = work_start_ns + m["t0_ns"]
        if t1 < effective_t0:
            reasons.append(f"message {mid}: attempt precedes schedule")
        if t2i < t1:
            reasons.append(f"message {mid}: invocation precedes attempt")
        if comp["status"] == "completed":
            if t2c is None or t2c < t2i:
                reasons.append(f"message {mid}: completion precedes invocation")
            else:
                counts["send_completed"] += 1
                t2_by_id[mid] = t2c
                t2i_by_id[mid] = t2i
                send_duration.append(t2c - t2i)
        elif comp["status"] == "failed":
            counts["send_failed"] += 1
        else:
            counts["send_unknown"] += 1
        outcome = out["outcome"]
        outcome_by_id[mid] = outcome
        counts[f"outcome_{outcome}"] += 1
        if is_datagram and (outcome != "unknown" or out["ta_ns"] is not None):
            reasons.append(f"message {mid}: datagram outcome must be explicit unknown")
        if not is_datagram and outcome == "unknown":
            reasons.append(f"message {mid}: reliable outcome unknown")
        if not is_datagram and outcome in ("admitted", "rejected") and out["ta_ns"] is not None and mid in t2_by_id:
            outcome_latency.append(out["ta_ns"] - t2_by_id[mid])
        schedule_lateness.append(t1 - effective_t0)
        if t1 - effective_t0 > config["max_generator_lateness_ns"]:
            reasons.append(f"message {mid}: generator lateness exceeds bound")
        if not is_datagram and comp["status"] != "completed":
            reasons.append(f"message {mid}: reliable send not completed")
    if not is_datagram:
        if counts["outcome_admitted"] + counts["outcome_rejected"] != len(plan["messages"]):
            reasons.append("not every reliable message has a definite publication outcome")
        if counts["outcome_admitted"] + counts["outcome_rejected"] + counts["outcome_unknown"] != len(plan["messages"]):
            reasons.append("reliable outcome count mismatch")
    try:
        clock = clock_summary(generator)
        result["clock"] = clock
    except ValueError as exc:
        reasons.append(f"clock: {exc}")
        clock = {"offset_ns": 0, "clock_error_ns": 0}

    admissions = [e for e in server if e["event"] == "admission"]
    drops = [e for e in server if e["event"] == "datagram_drop"]
    if is_datagram:
        if admissions:
            reasons.append("datagram run must not have reliable admission events")
    else:
        admission_by_id: dict[int, dict[str, Any]] = {}
        for e in admissions:
            if e["id"] in admission_by_id:
                reasons.append(f"duplicate server admission {e['id']}")
            admission_by_id[e["id"]] = e
        if len(admission_by_id) != len(plan["messages"]):
            reasons.append(
                f"server admissions {len(admission_by_id)} != messages {len(plan['messages'])}"
            )
        for mid, expected in messages.items():
            e = admission_by_id.get(mid)
            if e is None:
                continue
            if e["outcome"] != outcome_by_id.get(mid):
                reasons.append(f"message {mid}: client/server outcome mismatch")
            if e["recipients"] != len(expected["recipients"]):
                reasons.append(f"message {mid}: admission recipient count mismatch")

    # Complete payload receipts.
    receipt_tag = "datagram_received" if is_datagram else "received"
    forbid_tag = "received" if is_datagram else "datagram_received"
    if any(e["event"] == forbid_tag for e in receiver):
        reasons.append(f"{forbid_tag} event present in wrong transport mode")
    receipts = [e for e in receiver if e["event"] == receipt_tag]
    seen_pairs: set[tuple[int, int]] = set()
    duplicate_pairs = 0
    foreign_receipts = 0
    corrupt_receipts = 0
    for e in receipts:
        mid = e["id"]
        pair = (mid, e["recipient"])
        if pair in seen_pairs:
            duplicate_pairs += 1
        seen_pairs.add(pair)
        expected = messages.get(mid)
        if expected is None:
            foreign_receipts += 1
            continue
        if e["recipient"] not in expected["recipients"]:
            foreign_receipts += 1
            continue
        if e["publisher"] != expected["publisher"]:
            corrupt_receipts += 1
        if e["digest"] != expected["digest"]:
            corrupt_receipts += 1
        if e["payload_bytes"] != expected["payload_bytes"]:
            corrupt_receipts += 1
        if not e["identity_ok"] or not e["complete"]:
            corrupt_receipts += 1
        if is_datagram and not e["declared_length_ok"]:
            corrupt_receipts += 1
    if duplicate_pairs:
        reasons.append(f"duplicate receipts: {duplicate_pairs}")
    if foreign_receipts:
        reasons.append(f"foreign receipts: {foreign_receipts}")
    if corrupt_receipts:
        reasons.append(f"corrupt receipts: {corrupt_receipts}")
    admitted_or_expected_pairs = sum(
        len(messages[mid]["recipients"])
        for mid in messages
        if outcome_by_id.get(mid) == "admitted"
    )
    missing_pairs = 0
    if not is_datagram:
        for mid, m in messages.items():
            if outcome_by_id.get(mid) != "admitted":
                continue
            for rid in m["recipients"]:
                if (mid, rid) not in seen_pairs:
                    missing_pairs += 1
        if missing_pairs:
            reasons.append(f"missing reliable delivery pairs: {missing_pairs}")

    # Timing: signed E2E from observable send completion to complete receipt.
    e2e_signed: list[int] = []
    invocation_to_receipt: list[int] = []
    negative_within_clock = 0
    negative_beyond_clock = 0
    causal_violations = 0
    for e in receipts:
        mid = e["id"]
        if mid not in t2_by_id:
            continue
        expected = messages.get(mid)
        if expected is None:
            continue
        tr_adj = e["tr_local_ns"] - clock["offset_ns"]
        delay = tr_adj - t2_by_id[mid]
        inv_delay = tr_adj - t2i_by_id[mid]
        e2e_signed.append(delay)
        invocation_to_receipt.append(inv_delay)
        if delay < 0:
            if -delay <= clock["clock_error_ns"]:
                negative_within_clock += 1
            else:
                negative_beyond_clock += 1
        if tr_adj < t2i_by_id[mid] - clock["clock_error_ns"]:
            causal_violations += 1
    if causal_violations:
        reasons.append(
            f"receipt before send invocation beyond clock error: {causal_violations}"
        )
    result["timing"] = {
        "e2e_send_completion_to_complete_receipt": metric_summary(e2e_signed),
        "invocation_to_complete_receipt": metric_summary(invocation_to_receipt),
        "send_completion_duration": metric_summary(send_duration),
        "publication_outcome_latency": metric_summary(outcome_latency),
        "schedule_lateness": metric_summary(schedule_lateness),
        "negative_e2e_within_clock_error": negative_within_clock,
        "negative_e2e_beyond_clock_error_observation": negative_beyond_clock,
        "causal_invocation_violations": causal_violations,
    }
    result["counts"] = {
        **counts,
        "admitted_expected_pairs": admitted_or_expected_pairs,
        "potential_pairs": len(plan["messages"]) * config["recipients"],
        "observed_receipts": len(receipts),
        "observed_pairs": len(seen_pairs),
        "missing_reliable_pairs": missing_pairs,
        "duplicate_pairs": duplicate_pairs,
        "foreign_receipts": foreign_receipts,
        "corrupt_receipts": corrupt_receipts,
        "server_admissions": len(admissions),
        "server_datagram_drops": len(drops),
    }
    if is_datagram:
        result["counts"]["observed_coverage"] = (
            len(seen_pairs) / (len(plan["messages"]) * config["recipients"])
            if plan["messages"] else None
        )
    # Mobility semantics.
    if mode == "mobility":
        rebinds = [e for e in generator if e["event"] == "mobility_rebind"]
        migrations = [e for e in server if e["event"] == "path_migration"]
        if len(rebinds) != 1:
            reasons.append(f"mobility rebind count {len(rebinds)} != 1")
        if not migrations:
            reasons.append("mobility server did not observe path migration")
        if len(receipts) != len(plan["messages"]) * config["recipients"]:
            reasons.append("mobility delivery incomplete")
        result["mobility"] = {
            "rebinds": len(rebinds),
            "server_path_migrations": len(migrations),
        }
    # Network per-message/app overhead (raw loopback counters, overhead inclusive).
    if "network" in result:
        delta = result["network"]["delta"]
        tx = delta.get("tx_bytes", 0)
        rx = delta.get("rx_bytes", 0)
        result["network"]["bytes_per_attempted_message_tx"] = (
            tx / len(plan["messages"]) if plan["messages"] else None
        )
        result["network"]["bytes_per_delivered_pair_tx"] = (
            tx / len(seen_pairs) if seen_pairs else None
        )
        result["network"]["app_frames_attempted"] = len(plan["messages"])
        result["network"]["app_frame_payload_bytes_attempted"] = (
            len(plan["messages"]) * config["payload_bytes"]
        )
        result["network"]["note"] = (
            "lo tx/rx include handshake, control sideband (separate loopback), "
            "transport overhead and retransmissions; not equivalent to application delivery bytes"
        )
    result["valid"] = not reasons
    result["status"] = "PASS" if not reasons else "FAIL"
    return result


def verify_evidence(evidence_dir: str | Path) -> tuple[bool, list[str]]:
    evidence_dir = Path(evidence_dir)
    errors: list[str] = []
    manifest_path = evidence_dir / "manifest.json"
    checksums_path = evidence_dir / "checksums.sha256"
    if not manifest_path.is_file() or not checksums_path.is_file():
        return False, ["manifest.json or checksums.sha256 missing"]
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    listed = {item["path"]: item["sha256"] for item in manifest.get("files", [])}
    actual_files = {
        str(p.relative_to(evidence_dir))
        for p in evidence_dir.rglob("*")
        if p.is_file() and p.name not in ("manifest.json", "checksums.sha256")
    }
    if set(listed) != actual_files:
        missing = sorted(set(listed) - actual_files)
        extra = sorted(actual_files - set(listed))
        errors.append(f"manifest file set mismatch missing={missing[:5]} extra={extra[:5]}")
    for rel, expected in listed.items():
        path = evidence_dir / rel
        if not path.is_file():
            errors.append(f"missing {rel}")
            continue
        actual = sha256_file(path)
        if actual != expected:
            errors.append(f"hash mismatch {rel}")
    checksum_lines = checksums_path.read_text(encoding="utf-8").splitlines()
    checksum_map = {}
    for line in checksum_lines:
        if not line.strip():
            continue
        digest, rel = line.split(None, 1)
        checksum_map[rel.strip()] = digest
    expected_checksums = dict(listed)
    expected_checksums["manifest.json"] = sha256_file(manifest_path)
    if checksum_map != expected_checksums:
        errors.append("checksums.sha256 does not match manifest.json")
    passport_path = evidence_dir / "campaign_passport.json"
    if passport_path.is_file():
        passport = json.loads(passport_path.read_text(encoding="utf-8"))
        if passport.get("state") != "FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS":
            errors.append("passport state not frozen")
    verdicts_path = evidence_dir / "verdicts.json"
    if verdicts_path.is_file():
        verdicts = json.loads(verdicts_path.read_text(encoding="utf-8"))
        runs = verdicts.get("runs", [])
        if not runs:
            errors.append("no run verdicts")
        for entry in runs:
            rel = entry.get("run_dir")
            if not rel:
                errors.append("verdict missing run_dir")
                continue
            run_dir = evidence_dir / rel
            recomputed = reconcile_run(run_dir)
            for key in ("status", "valid", "counts", "transport", "profile"):
                if recomputed.get(key) != entry.get(key):
                    errors.append(
                        f"{rel}: recompute mismatch {key}: {recomputed.get(key)!r} != {entry.get(key)!r}"
                    )
                    break
    return not errors, errors


def main() -> int:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    rec = sub.add_parser("reconcile")
    rec.add_argument("run_dir")
    ver = sub.add_parser("verify")
    ver.add_argument("--evidence-dir", required=True)
    args = parser.parse_args()
    if args.command == "reconcile":
        verdict = reconcile_run(args.run_dir)
        print(json.dumps(verdict, indent=1, sort_keys=True))
        return 0 if verdict["valid"] else 1
    ok, errors = verify_evidence(args.evidence_dir)
    print("verification PASS" if ok else "verification FAIL")
    for error in errors:
        print(" -", error)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
