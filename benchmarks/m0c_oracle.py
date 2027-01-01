#!/usr/bin/env python3
"""Independent M0.1c session/evidence oracle for matched broker pilots.

Recomputes M0.1b workload/verdicts and validates the independent session
journals (actual authenticated connections, recipient/idle/publisher counts,
per-backend identity rules and hold retention) from raw bytes only. No broker
summary counter is trusted as the oracle.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parent
import sys

if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
import m0_common_workload as m0  # noqa: E402

MAX_SESSION_LINE = 64 * 1024


def _load_jsonl(path: str | Path) -> list[dict[str, Any]]:
    data = Path(path).read_bytes()
    if not data:
        raise ValueError("empty session journal")
    if not data.endswith(b"\n"):
        raise ValueError("session journal lacks trailing newline")
    events = []
    for number, raw_line in enumerate(data.splitlines(), 1):
        if len(raw_line) + 1 > MAX_SESSION_LINE:
            raise ValueError(f"session line {number} exceeds bound")
        try:
            item = json.loads(raw_line)
        except ValueError as exc:
            raise ValueError(f"invalid session JSON line {number}: {exc}") from exc
        if not isinstance(item, dict) or not isinstance(item.get("event"), str):
            raise ValueError(f"session line {number} is not an event object")
        events.append(item)
    return events


def _sha256(path: str | Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def validate_session_journals(
    generator_path: str | Path,
    receiver_path: str | Path,
    config: dict[str, Any],
    plan_digest: str,
    backend: str,
    expected_idle: int,
    idle_allowed_for_generator: bool = False,
) -> dict[str, Any]:
    problems: list[str] = []
    summary: dict[str, Any] = {
        "schema": "m0c-session-validation-v1",
        "ok": False,
        "backend": backend,
        "problems": problems,
        "counts": {},
        "identities": {},
        "windows": {},
    }
    try:
        gen_events = _load_jsonl(generator_path)
        recv_events = _load_jsonl(receiver_path)
    except (OSError, ValueError) as exc:
        problems.append(str(exc))
        return summary

    expected_plan_digest = m0.build_plan(config)["plan_digest"]
    if expected_plan_digest != plan_digest:
        problems.append("supplied plan_digest differs from independently rebuilt plan")

    def validate_stream(events: list[dict[str, Any]], expected_role: str) -> dict[str, Any]:
        if not events or events[0].get("event") != "session_start":
            problems.append(f"{expected_role}: first event is not session_start")
            return {}
        start = events[0]
        if start.get("role") != expected_role:
            problems.append(f"{expected_role}: session_start role={start.get('role')!r}")
        if start.get("backend") != backend:
            problems.append(f"{expected_role}: backend mismatch")
        if start.get("data_class") != "real":
            problems.append(f"{expected_role}: data_class is not real")
        if start.get("plan_digest") != plan_digest:
            problems.append(f"{expected_role}: plan_digest mismatch")
        if start.get("config") != config:
            problems.append(f"{expected_role}: config mismatch")
        if not isinstance(start.get("origin_unix_ns"), int) or start["origin_unix_ns"] <= 0:
            problems.append(f"{expected_role}: invalid origin_unix_ns")
        if expected_role == "generator":
            if start.get("idle_connections") != 0 and not idle_allowed_for_generator:
                problems.append("generator should not report idle_connections")
        elif expected_role == "receiver":
            if start.get("idle_connections") != expected_idle:
                problems.append(
                    f"receiver idle_connections={start.get('idle_connections')!r} "
                    f"!= {expected_idle}"
                )
        connections: list[dict[str, Any]] = []
        hold: list[dict[str, Any]] = []
        measurement: list[dict[str, Any]] = []
        end = None
        errors = []
        for event in events[1:]:
            tag = event.get("event")
            if tag == "session_start":
                problems.append(f"{expected_role}: duplicate session_start")
            elif tag == "connection":
                connections.append(event)
                if event.get("backend") != backend:
                    problems.append(f"{expected_role}: connection backend mismatch")
                if event.get("connected") is not True:
                    problems.append(
                        f"{expected_role}: connection failure {event.get('client')}"
                    )
                if event.get("authenticated") is not True:
                    problems.append(
                        f"{expected_role}: unauthenticated {event.get('client')}"
                    )
                identity = event.get("identity")
                if not isinstance(identity, str) or not identity:
                    problems.append(f"{expected_role}: missing identity for {event.get('client')}")
                if backend == "nats":
                    if event.get("auth_required") is not True:
                        problems.append("nats connection did not observe auth_required=true")
                    if not isinstance(identity, str) or not identity.startswith("client_id:"):
                        problems.append("nats identity is not a server-issued client_id")
                elif backend == "rovqet":
                    if not isinstance(identity, str) or not identity.startswith("principal:"):
                        problems.append("rovqet identity is not a server-issued principal")
                elif backend == "mqtt":
                    if not isinstance(identity, str) or not identity.startswith("mqtt-client-id:"):
                        problems.append("mqtt identity does not identify the client connection")
            elif tag == "hold_sample":
                hold.append(event)
                if expected_role != "receiver":
                    problems.append("generator journal contains hold_sample")
                for key in ("requested", "established", "retained"):
                    if not isinstance(event.get(key), int):
                        problems.append(f"hold_sample invalid {key}")
            elif tag == "measurement_start":
                measurement.append(event)
                if expected_role != "generator":
                    problems.append("receiver journal contains measurement_start")
                if not isinstance(event.get("unix_ns"), int) or event["unix_ns"] <= 0:
                    problems.append("measurement_start invalid unix_ns")
            elif tag == "session_end":
                if end is not None:
                    problems.append(f"{expected_role}: duplicate session_end")
                end = event
                if event.get("errors") != 0:
                    problems.append(f"{expected_role}: reported errors={event.get('errors')}")
            elif tag == "error":
                errors.append(event)
            else:
                problems.append(f"{expected_role}: unknown session event {tag!r}")
        if end is None:
            problems.append(f"{expected_role}: missing session_end")
        counts = {"connection_events": len(connections)}
        by_role: dict[str, list[dict[str, Any]]] = {}
        for event in connections:
            by_role.setdefault(str(event.get("role")), []).append(event)
        for role, items in by_role.items():
            ids = [item.get("id") for item in items]
            if len(set(ids)) != len(ids):
                problems.append(f"{expected_role}: duplicate {role} ids")
            counts[role] = len(items)
            # Independently count actual connection events, not summary fields.
            if end is not None and role == "publisher":
                if end.get("established") != len(items):
                    problems.append("generator session_end established mismatch")
        if expected_role == "generator":
            if counts.get("publisher", 0) != config["publishers"]:
                problems.append(
                    f"generator publisher count {counts.get('publisher', 0)} "
                    f"!= {config['publishers']}"
                )
            if counts.get("idle", 0) != 0:
                problems.append("generator contains idle connections")
            if len(measurement) != 1:
                problems.append("generator must record exactly one measurement_start")
        else:
            if counts.get("subscriber", 0) != config["recipients"]:
                problems.append(
                    f"receiver subscriber count {counts.get('subscriber', 0)} "
                    f"!= {config['recipients']}"
                )
            if counts.get("idle", 0) != expected_idle:
                problems.append(
                    f"receiver idle count {counts.get('idle', 0)} != {expected_idle}"
                )
            if counts.get("publisher", 0) != 0:
                problems.append("receiver contains publisher connections")
            expected_established = config["recipients"] + expected_idle
            if end is not None and end.get("established") != expected_established:
                problems.append(
                    f"receiver session_end established {end.get('established')} "
                    f"!= {expected_established}"
                )
            phases = [item.get("phase") for item in hold]
            if "start" not in phases or "end" not in phases:
                problems.append("receiver missing hold start/end samples")
            retained_values = [
                item.get("retained") for item in hold
                if isinstance(item.get("retained"), int)
            ]
            if retained_values:
                min_retained = min(retained_values)
                if end is not None and end.get("retained_min") != min_retained:
                    problems.append("receiver retained_min differs from raw samples")
                if min_retained != expected_established:
                    problems.append(
                        f"session retention dropped to {min_retained} "
                        f"< {expected_established}"
                    )
            else:
                problems.append("receiver has no retained samples")
        if end is not None and isinstance(start.get("origin_unix_ns"), int):
            if not isinstance(end.get("at_local_ns"), int) or end["at_local_ns"] < 0:
                problems.append(f"{expected_role}: invalid session_end at_local_ns")
        return {
            "counts": counts,
            "connections": connections,
            "hold": hold,
            "measurement": measurement,
            "end": end,
            "start": start,
            "errors": errors,
        }

    gen = validate_stream(gen_events, "generator")
    recv = validate_stream(recv_events, "receiver")
    if not gen or not recv:
        return summary
    summary["counts"] = {
        "generator": gen["counts"],
        "receiver": recv["counts"],
        "total_sessions": gen["counts"].get("publisher", 0)
        + recv["counts"].get("subscriber", 0)
        + recv["counts"].get("idle", 0),
    }
    expected_total = config["publishers"] + config["recipients"] + expected_idle
    if summary["counts"]["total_sessions"] != expected_total:
        problems.append(
            f"total sessions {summary['counts']['total_sessions']} != {expected_total}"
        )
    identities = [
        item.get("identity") for item in gen["connections"] + recv["connections"]
        if isinstance(item.get("identity"), str)
    ]
    summary["identities"] = {
        "count": len(identities),
        "distinct": len(set(identities)),
        "sample": sorted(set(identities))[:3],
    }
    if backend == "nats":
        if len(set(identities)) != len(identities):
            problems.append("NATS server-issued identities are not distinct")
    elif backend == "mqtt":
        if len(set(identities)) != len(identities):
            problems.append("MQTT client identities are not distinct")
    elif backend == "rovqet":
        if not identities or any(not value.startswith("principal:") for value in identities):
            problems.append("Rovqet identities are not server principals")
        if len(set(identities)) != 1:
            problems.append("Rovqet development server reported multiple principals")
    # Cross-process retention: every declared session must appear on the wire.
    if summary["counts"]["total_sessions"] == expected_total and not problems:
        pass
    origin_g = gen["start"].get("origin_unix_ns")
    origin_r = recv["start"].get("origin_unix_ns")
    if isinstance(origin_g, int) and isinstance(origin_r, int):
        for label, stream in (("generator", gen), ("receiver", recv)):
            end = stream["end"]
            if isinstance(end, dict) and isinstance(end.get("at_local_ns"), int):
                origin = stream["start"].get("origin_unix_ns")
                if isinstance(origin, int):
                    summary["windows"][f"{label}_end_unix_ns"] = origin + end["at_local_ns"]
        measurements = gen["measurement"]
        if measurements and isinstance(measurements[0].get("unix_ns"), int):
            summary["windows"]["measurement_start_unix_ns"] = measurements[0]["unix_ns"]
        summary["windows"]["receiver_setup_secs"] = (
            (recv["end"] or {}).get("setup_secs")
            if isinstance((recv["end"] or {}).get("setup_secs"), (int, float))
            else None
        )
    summary["ok"] = not problems
    return summary


def verify_evidence(evidence_dir: str | Path) -> tuple[bool, list[str]]:
    directory = Path(evidence_dir)
    problems: list[str] = []
    checksums = directory / "checksums.sha256"
    if not checksums.is_file():
        return False, ["missing checksums.sha256"]
    listed: set[str] = set()
    for line in checksums.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        parts = line.split(None, 1)
        if len(parts) != 2:
            problems.append(f"bad checksum line: {line!r}")
            continue
        expected, rel = parts[0], parts[1].lstrip("*").strip()
        target = (directory / rel).resolve()
        listed.add(rel)
        if not target.is_relative_to(directory.resolve()) or not target.is_file():
            problems.append(f"checksum path missing/outside archive: {rel}")
            continue
        if _sha256(target) != expected:
            problems.append(f"checksum mismatch: {rel}")
    for path in sorted(directory.rglob("*")):
        if path.is_file() and path.name != "checksums.sha256":
            rel = path.relative_to(directory).as_posix()
            if rel not in listed:
                problems.append(f"unlisted evidence file: {rel}")
    verdicts_path = directory / "verdicts.json"
    if not verdicts_path.is_file():
        problems.append("missing verdicts.json")
        return False, problems
    verdicts = json.loads(verdicts_path.read_text(encoding="utf-8"))
    if verdicts.get("schema") != "m0.1c-verdicts-v1":
        problems.append("unexpected verdicts schema")
    for run in verdicts.get("runs", []):
        run_id = run.get("run_id", "?")
        run_dir = directory / "runs" / run_id
        if not run_dir.is_dir():
            problems.append(f"{run_id}: run directory missing")
            continue
        result_path = run_dir / "result.json"
        if not result_path.is_file():
            problems.append(f"{run_id}: missing result.json")
            continue
        result = json.loads(result_path.read_text(encoding="utf-8"))
        config = result.get("config")
        if not isinstance(config, dict):
            problems.append(f"{run_id}: missing config")
            continue
        gen_path = run_dir / "generator.jsonl"
        recv_path = run_dir / "receiver.jsonl"
        gen_sess = run_dir / "generator.sessions.jsonl"
        recv_sess = run_dir / "receiver.sessions.jsonl"
        if gen_path.is_file() and recv_path.is_file():
            recomputed = m0.reconcile_files(gen_path, recv_path)
            recorded = result.get("python_recompute")
            if not isinstance(recorded, dict):
                problems.append(f"{run_id}: missing recorded python_recompute")
            else:
                for key in ("verdict", "reasons", "counts", "metrics", "clock", "plan_digest"):
                    if recorded.get(key) != recomputed.get(key):
                        problems.append(f"{run_id}: python recompute {key} changed")
            rust_path = run_dir / "rust_recompute.json"
            if result.get("status") in ("COMPLETE", "FAILED", "INVALID"):
                if not rust_path.is_file():
                    problems.append(f"{run_id}: missing rust_recompute.json")
                else:
                    rust = json.loads(rust_path.read_text(encoding="utf-8"))
                    for key in ("verdict", "reasons", "counts", "metrics", "clock",
                                "plan_digest", "max_observed_lateness_ns",
                                "max_observed_e2e_ns"):
                        if rust.get(key) != recomputed.get(key):
                            problems.append(f"{run_id}: rust/python disagreement on {key}")
        if result.get("status") == "COMPLETE":
            if not (gen_sess.is_file() and recv_sess.is_file()):
                problems.append(f"{run_id}: complete run missing session journals")
            else:
                sessions = validate_session_journals(
                    gen_sess, recv_sess, config,
                    result.get("plan_digest", ""),
                    result.get("backend", ""),
                    int(result.get("profile_definition", {}).get("idle_connections", 0)),
                )
                recorded_sessions = result.get("sessions", {})
                if recorded_sessions.get("ok") is not True:
                    problems.append(f"{run_id}: recorded sessions not ok")
                if sessions.get("ok") is not True:
                    problems.append(f"{run_id}: session validation failed: {sessions.get('problems')}")
                if sessions.get("counts") != recorded_sessions.get("counts"):
                    problems.append(f"{run_id}: session counts changed")
                if result.get("verdict") != result.get("python_recompute", {}).get("verdict"):
                    problems.append(f"{run_id}: result verdict differs from recompute")
            recorded_recompute = result.get("python_recompute", {})
            if recorded_recompute.get("verdict") != result.get("verdict"):
                problems.append(f"{run_id}: verdict mismatch")
        elif result.get("status") == "INVALID":
            recorded_recompute = result.get("python_recompute", {})
            if recorded_recompute and gen_path.is_file() and recv_path.is_file():
                recomputed = m0.reconcile_files(gen_path, recv_path)
                if recorded_recompute.get("verdict") != recomputed.get("verdict"):
                    problems.append(f"{run_id}: invalid run verdict changed")
        # Preserve failed attempts: existence of result and logs is enough.
    manifest = directory / "manifest.json"
    if not manifest.is_file():
        problems.append("missing manifest.json")
    else:
        m = json.loads(manifest.read_text(encoding="utf-8"))
        passports = m.get("passport", {})
        expected_sha = passports.get("sha256")
        if expected_sha:
            passport_file = directory / "campaign_passport.json"
            if not passport_file.is_file():
                problems.append("missing frozen campaign_passport.json copy")
            elif _sha256(passport_file) != expected_sha:
                problems.append("campaign passport copy checksum mismatch")
    return (not problems), problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    verify = sub.add_parser("verify")
    verify.add_argument("--evidence-dir", required=True)
    args = parser.parse_args()
    if args.command == "verify":
        ok, problems = verify_evidence(args.evidence_dir)
        if not ok:
            print("evidence verification FAILED")
            for problem in problems:
                print(" -", problem)
            return 1
        print("evidence verification PASS")
        return 0
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
