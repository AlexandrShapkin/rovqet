#!/usr/bin/env python3
"""Focused deterministic tests for M0.1c profiles, session oracle and plots."""
from __future__ import annotations

import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BENCH = Path(__file__).resolve().parent
sys.path.insert(0, str(BENCH))
import m0_common_workload as m0  # noqa: E402
import m0c_oracle  # noqa: E402
import m0c_plot  # noqa: E402
import run_m0c_pilots as runner  # noqa: E402


def session_files(directory: Path, backend: str, config: dict, plan_digest: str,
                  idle: int) -> tuple[Path, Path]:
    total_receiver = config["recipients"] + idle
    gen = [{
        "event": "session_start", "run": "m0c", "role": "generator",
        "backend": backend, "endpoint": "127.0.0.1:1", "topic": "demo",
        "data_class": "real", "fault": "none", "plan_digest": plan_digest,
        "config": config, "idle_connections": 0,
        "origin_unix_ns": 1_000_000_000, "at_local_ns": 0,
    }]
    for i in range(config["publishers"]):
        if backend == "rovqet":
            identity = "principal:1"
        elif backend == "nats":
            identity = f"client_id:{i + 1}"
        else:
            identity = f"mqtt-client-id:pub-{i}"
        gen.append({
            "event": "connection", "client": f"pub-{i}", "role": "publisher",
            "id": i, "backend": backend, "connected": True, "authenticated": True,
            "identity": identity, "auth_required": True if backend == "nats" else None,
            "elapsed_ns": 1000 + i, "at_local_ns": 1000 + i, "error": None,
        })
    gen.append({"event": "measurement_start", "unix_ns": 1_000_000_100,
                "at_local_ns": 100})
    gen.append({
        "event": "session_end", "at_local_ns": 500,
        "established": config["publishers"], "retained_min": None,
        "retained_end": None, "setup_secs": None, "errors": 0,
    })
    recv = [{
        "event": "session_start", "run": "m0c", "role": "receiver",
        "backend": backend, "endpoint": "127.0.0.1:1", "topic": "demo",
        "data_class": "real", "fault": "none", "plan_digest": plan_digest,
        "config": config, "idle_connections": idle,
        "origin_unix_ns": 1_000_000_050, "at_local_ns": 0,
    }]
    next_identity = config["publishers"]
    for i in range(config["recipients"]):
        if backend == "rovqet":
            identity = "principal:1"
        elif backend == "nats":
            identity = f"client_id:{next_identity + 1}"
        else:
            identity = f"mqtt-client-id:sub-{i}"
        next_identity += 1
        recv.append({
            "event": "connection", "client": f"sub-{i}", "role": "subscriber",
            "id": i, "backend": backend, "connected": True, "authenticated": True,
            "identity": identity, "auth_required": True if backend == "nats" else None,
            "elapsed_ns": 500 + i, "at_local_ns": 500 + i, "error": None,
        })
    for i in range(idle):
        if backend == "rovqet":
            identity = "principal:1"
        elif backend == "nats":
            identity = f"client_id:{next_identity + 1}"
        else:
            identity = f"mqtt-client-id:idle-{i}"
        next_identity += 1
        recv.append({
            "event": "connection", "client": f"idle-{i}", "role": "idle",
            "id": i, "backend": backend, "connected": True, "authenticated": True,
            "identity": identity, "auth_required": True if backend == "nats" else None,
            "elapsed_ns": 600 + i, "at_local_ns": 600 + i, "error": None,
        })
    for phase in ("start", "sample", "end"):
        recv.append({
            "event": "hold_sample", "phase": phase, "requested": total_receiver,
            "established": total_receiver, "retained": total_receiver,
            "at_local_ns": 700,
        })
    recv.append({
        "event": "session_end", "at_local_ns": 900,
        "established": total_receiver, "retained_min": total_receiver,
        "retained_end": total_receiver, "setup_secs": 0.01, "errors": 0,
    })
    gen_path = directory / "gen.sessions.jsonl"
    recv_path = directory / "recv.sessions.jsonl"
    gen_path.write_text("".join(json.dumps(e) + "\n" for e in gen), encoding="utf-8")
    recv_path.write_text("".join(json.dumps(e) + "\n" for e in recv), encoding="utf-8")
    return gen_path, recv_path


class M0cPilotTests(unittest.TestCase):
    def test_committed_profiles_cover_five_families_and_bounds(self) -> None:
        profiles = runner.load_profiles(ROOT / "benchmarks/m0c-profiles.json")
        families = {p["family"] for p in profiles["profiles"].values()}
        self.assertEqual(families, {"density", "sparse", "active", "fan-out", "scaling"})
        for name, profile in profiles["profiles"].items():
            total = profile["publishers"] + profile["recipients"] + profile["idle_connections"]
            self.assertGreater(total, 0, name)
            self.assertLessEqual(total, 4096, name)
            copies = profile["messages"] * profile["recipients"]
            self.assertLessEqual(copies, 5_000_000, name)
            # Frozen held-out points are not matched by any declared profile.
            self.assertNotEqual(total, 6400, name)
            self.assertNotEqual(total, 3200, name)
            self.assertFalse(
                profile["recipients"] == 50
                and profile["publishers"] == 250
                and profile["idle_connections"] == 0,
                f"{name} must not equal held-out V3 fan-out",
            )
            self.assertFalse(
                profile["publishers"] == 1000 and profile["recipients"] == 30,
                f"{name} must not equal held-out V5",
            )

    def test_committed_passport_is_frozen_and_valid(self) -> None:
        profiles_path = ROOT / "benchmarks/m0c-profiles.json"
        profiles = runner.load_profiles(profiles_path)
        for passport_name in ("m0c-passport.json", "m0c-passport-v2.json"):
            passport_path = ROOT / "benchmarks" / passport_name
            if not passport_path.is_file():
                continue
            passport = runner.validate_passport(passport_path, profiles_path, profiles)
            self.assertEqual(passport["state"], "FROZEN_BEFORE_COMPARATIVE_MEASUREMENTS")
            self.assertEqual(len(passport["run_plan"]), 36)
            self.assertEqual(passport["mosquitto_eligibility"]["decision"], "MOSQUITTO_ELIGIBLE")
            # Mutating the profile file checksum must be rejected.
            with tempfile.TemporaryDirectory() as tmp:
                tmp_profiles = Path(tmp) / "profiles.json"
                changed = json.loads(profiles_path.read_text(encoding="utf-8"))
                changed["profiles"]["active"]["messages"] += 1
                tmp_profiles.write_text(json.dumps(changed), encoding="utf-8")
                with self.assertRaises(ValueError):
                    runner.validate_passport(passport_path, tmp_profiles, changed)

    def test_session_oracle_accepts_valid_and_rejects_tampering(self) -> None:
        config = runner.profile_config(
            {"messages": 3, "recipients": 2, "rate": 10, "payload_bytes": 256,
             "publishers": 2},
            seed=42,
        )
        plan_digest = m0.build_plan(config)["plan_digest"]
        for backend in ("rovqet", "nats", "mqtt"):
            with tempfile.TemporaryDirectory() as tmp:
                gen, recv = session_files(Path(tmp), backend, config, plan_digest, idle=2)
                result = m0c_oracle.validate_session_journals(
                    gen, recv, config, plan_digest, backend, 2
                )
                self.assertTrue(result["ok"], (backend, result["problems"]))
                self.assertEqual(result["counts"]["total_sessions"], 6)
                # Retention drop is detected from raw samples.
                lines = recv.read_text(encoding="utf-8").splitlines()
                events = [json.loads(line) for line in lines]
                for event in events:
                    if event["event"] == "hold_sample" and event["phase"] == "sample":
                        event["retained"] -= 1
                    if event["event"] == "session_end":
                        event["retained_min"] -= 1
                recv.write_text("".join(json.dumps(e) + "\n" for e in events),
                                encoding="utf-8")
                broken = m0c_oracle.validate_session_journals(
                    gen, recv, config, plan_digest, backend, 2
                )
                self.assertFalse(broken["ok"])
                self.assertTrue(any("retention" in item for item in broken["problems"]))
        # NATS duplicate server identity is rejected.
        with tempfile.TemporaryDirectory() as tmp:
            gen, recv = session_files(Path(tmp), "nats", config, plan_digest, idle=2)
            events = [json.loads(line) for line in recv.read_text().splitlines()]
            for event in events:
                if event["event"] == "connection":
                    event["identity"] = "client_id:duplicate"
            recv.write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")
            broken = m0c_oracle.validate_session_journals(
                gen, recv, config, plan_digest, "nats", 2
            )
            self.assertFalse(broken["ok"])
            self.assertTrue(any("distinct" in item for item in broken["problems"]))

    def test_plots_are_deterministic_and_include_six_graphs(self) -> None:
        result = {
            "run_id": "active-rovqet-s42", "profile": "active", "backend": "rovqet",
            "seed": 42, "status": "COMPLETE", "verdict": "PASS",
            "total_sessions": 20,
            "python_recompute": {"metrics": {
                "tr_minus_t2_ns": {"status": "AVAILABLE", "p99_ns": 400_000},
                "ta_minus_t2_ns": {"status": "AVAILABLE", "p99_ns": 200_000},
            }},
            "resources_measurement_window": {
                "broker": {"rss_max_bytes": 10 * 1048576, "fd_max": 40, "cpu_percent_mean": 3.0},
                "generator": {"cpu_percent_mean": 2.0},
                "receiver": {"cpu_percent_mean": 4.0},
            },
            "profile_definition": {"idle_connections": 0},
        }
        verdicts = {
            "runs": [result],
            "aggregates": {"active": {"rovqet": {"runs": []}}},
        }
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            m0c_plot.render(out, verdicts)
            first = {p.name: p.read_bytes() for p in sorted((out / "graphs").glob("*.svg"))}
            self.assertEqual(len(first), 6)
            self.assertTrue(all(name.endswith(".svg") for name in first))
            self.assertTrue(all(b"<svg" in data for data in first.values()))
            m0c_plot.render(out, verdicts)
            second = {p.name: p.read_bytes() for p in sorted((out / "graphs").glob("*.svg"))}
            self.assertEqual(first, second)

    def test_go_and_rust_payload_vectors_match(self) -> None:
        # The Go unit test asserts the same vector; this cross-checks Python here.
        body = m0.payload(42, 7, 2, 256)
        self.assertEqual(
            hashlib.sha256(body).hexdigest(),
            "5892fcc60ee01c9533f966f6a47edf09dab3cfc6c704145e0858ecf7b42370db",
        )
        config = m0.default_config(messages=3, recipients=2, rate=10, seed=42,
                                   payload_bytes=256, publishers=2)
        self.assertEqual(
            m0.build_plan(config)["plan_digest"],
            "14f9db5c44f9dd72939b5761eb378ddd91c07010bd1e9eecd19377599e609a96",
        )


if __name__ == "__main__":
    unittest.main()
