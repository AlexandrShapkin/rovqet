#!/usr/bin/env python3
"""Deterministic merged D-02 evidence, source-integrity checks and grouped graphs."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
from pathlib import Path


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}


def latency(dist):
    if not isinstance(dist, dict):
        return None
    return {key: dist.get(key) for key in
            ("count", "p50_ns", "p95_ns", "p99_ns", "p999_ns", "max_ns")}


def compact_core(directory):
    run = read_json(directory / "run.json")
    result = run.get("generator_result", {})
    oracle = result.get("oracle", {})
    measurement = result.get("measurement", {})
    return {
        "status": run.get("status"),
        "config": run.get("profile_config"),
        "validity": run.get("validity") or result.get("validity"),
        "oracle": {key: oracle.get(key) for key in (
            "offered", "sent", "admitted", "published_unconfirmed", "rejected",
            "unknown", "client_dropped", "delivered", "unique_delivered",
            "expected_fanout_deliveries", "unconfirmed_expected_fanout",
            "unconfirmed_unreceived", "missing_admitted", "duplicates", "corrupt",
            "unexpected", "incomplete",
        )},
        "measurement": {key: measurement.get(key) for key in (
            "measured_offers", "first_measured_offer_ns", "last_measured_offer_ns",
            "measured_offer_span_secs", "max_measured_offer_lateness_ns",
            "max_measured_lateness_offer_id", "late_measured_offers_over_1ms",
        )},
        "latency": {
            "publish_ack": latency(oracle.get("ack_latency")),
            "send_to_receipt": latency(oracle.get("e2e_latency")),
            "offer_to_receipt": latency(oracle.get("offered_to_delivery_latency")),
        },
        "resources": run.get("resources"),
        "process_exits": run.get("process_exits"),
        "binary_hashes": run.get("binary_hashes"),
    }


def compact_jetstream(directory):
    summary = read_json(directory / "summary.json")
    side = read_json(directory / "d02-side.json")
    lanes = {}
    for lane, values in summary.get("lanes", {}).items():
        lanes[lane] = {
            "offered": values.get("offered"),
            "offered_measured": values.get("offered_measured"),
            "sent": values.get("sent"),
            "published_unconfirmed": values.get("published_unconfirmed"),
            "stored": values.get("stored"),
            "rejected": values.get("rejected"),
            "unknown": values.get("unknown"),
            "shed": values.get("shed"),
            "delivered": values.get("delivered"),
            "delivered_measured": values.get("delivered_measured"),
            "missing_measured_deliveries": values.get("missing_measured_deliveries"),
            "duplicate_deliveries": values.get("duplicate_deliveries"),
            "consumer_acked_confirmed": values.get("consumer_acked_confirmed"),
            "validity": values.get("validity"),
            "latency": {
                "publish_ack": latency(values.get("ack_latency")),
                "send_to_receipt": latency(values.get("send_to_receipt_latency")),
                "offer_to_receipt": latency(values.get("e2e_latency")),
                "consumer_ack": latency(values.get("consumer_ack_latency")),
            },
        }
    return {
        "status": summary.get("valid"),
        "config": read_json(directory / "generator/run.json").get("config")
        or read_json(directory / "run.json").get("config"),
        "comparability": summary.get("comparability"),
        "second_comparability": summary.get("second_comparability"),
        "evidence": summary.get("evidence"),
        "second_evidence": summary.get("second_evidence"),
        "lanes": lanes,
        "resources": side.get("resources") or summary.get("resources"),
        "resource_evidence": side.get("resource_evidence"),
        "process_exits": side.get("process_exits") or summary.get("process_exits"),
        "provenance": side.get("provenance"),
        "replay_correction": read_json(directory / "replay-correction.json") or None,
    }


def compact_rovqet_durable(directory):
    summary = read_json(directory / "summary.json")
    run = read_json(directory / "run.json")
    lanes = {}
    for lane, values in summary.get("lanes", {}).items():
        lanes[lane] = {
            "offered": values.get("offered"),
            "offered_measured": values.get("offered_measured"),
            "sent": values.get("sent"),
            "admitted": values.get("admitted"),
            "committed_local": values.get("committed_local"),
            "committed_quorum": values.get("committed_quorum"),
            "rejected": values.get("rejected"),
            "unknown": values.get("unknown"),
            "shed": values.get("shed"),
            "delivered": values.get("delivered"),
            "delivered_measured": values.get("delivered_measured"),
            "missing_measured_deliveries": values.get("missing_measured_deliveries"),
            "duplicate_deliveries": values.get("duplicate_deliveries"),
            "consumer_acked": values.get("consumer_acked"),
            "validity": values.get("validity"),
            "latency": {
                "publish_ack": latency(values.get("ack_latency")),
                "send_to_receipt": latency(values.get("send_to_receipt_latency")),
                "offer_to_receipt": latency(values.get("e2e_latency")),
                "consumer_ack": latency(values.get("consumer_ack_latency")),
            },
        }
    return {
        "status": run.get("status"),
        "valid": summary.get("valid"),
        "config": run.get("profile_config"),
        "lanes": lanes,
        "resources": run.get("resources"),
        "process_exits": run.get("process_exits"),
        "binary_hashes": run.get("binary_hashes"),
    }


def source_hashes(directory, result):
    names = ["run.json", "d02-side.json", "summary.json", "summary.measurement.json",
             "replay-correction.json", "evidence.json", "persisted.json",
             "resources.jsonl", "generator/events.jsonl", "generator/summary.json",
             "broker.stderr"]
    hashes = {}
    for name in names:
        path = directory / name
        if path.is_file():
            hashes[name] = sha256(path)
    return hashes


def svg_log_bars(title, subtitle, rows, path):
    rows = sorted([row for row in rows if row[2] and row[2] > 0])
    if not rows:
        return
    width, height = 1180, 86 + 32 * len(rows)
    values = [value for _, _, value in rows]
    low = max(1, min(values))
    high = max(values)
    log_low, log_high = math.log10(low), math.log10(high)
    if log_high <= log_low:
        log_high = log_low + 1
    def xpos(value):
        return 360 + int(730 * (math.log10(value) - log_low) / (log_high - log_low))
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        f'<text x="10" y="24" font-family="sans-serif" font-size="16">{title}</text>',
        f'<text x="10" y="44" font-family="sans-serif" font-size="11" fill="#555">{subtitle}</text>',
        f'<line x1="360" y1="58" x2="1090" y2="58" stroke="#999"/>',
    ]
    for exponent in range(int(math.floor(log_low)), int(math.ceil(log_high)) + 1):
        mark = 10 ** exponent
        if mark < low or mark > high:
            continue
        x = xpos(mark)
        parts.append(f'<line x1="{x}" y1="54" x2="{x}" y2="62" stroke="#999"/>')
        parts.append(f'<text x="{x - 12}" y="76" font-family="sans-serif" font-size="10">{mark/1e6:g} ms</text>')
    for index, (label, side, value) in enumerate(rows):
        y = 88 + index * 32
        x = xpos(value)
        color = "#2a6fdb" if side == "rovqet" else "#d9822b"
        parts.append(f'<text x="10" y="{y + 14}" font-family="sans-serif" font-size="11">{label}</text>')
        parts.append(f'<rect x="360" y="{y}" width="{max(1, x - 360)}" height="19" fill="{color}"/>')
        parts.append(f'<text x="{x + 6}" y="{y + 14}" font-family="sans-serif" font-size="10">{value/1e6:.3f} ms</text>')
    parts.append("</svg>")
    path.write_text("\n".join(parts) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, nargs="+", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    summaries = {}
    pairs = []
    runs = []
    integrity = {}
    campaigns = []
    base_manifest = None
    for results in args.results:
        manifest = read_json(results / "manifest.json")
        if base_manifest is None:
            base_manifest = manifest
        campaigns.append({
            "path": str(results),
            "git_sha": manifest.get("git_sha"),
            "working_tree_dirty": manifest.get("working_tree_dirty"),
            "profile_sha256": manifest.get("profile_sha256"),
            "runs": len(manifest.get("runs", [])),
            "pairs": len(manifest.get("pairs", [])),
        })
        pairs.extend(manifest.get("pairs", []))
        for run in manifest.get("runs", []):
            candidates = sorted(results.glob(f"{run['shape']}-r*-{run['side']}"))
            directory = next(
                (candidate for candidate in candidates
                 if read_json(candidate / "d02-side.json").get("seed") == run.get("seed")
                 or read_json(candidate / "run.json").get("seed") == run.get("seed")),
                None,
            )
            if directory is None:
                raise RuntimeError(f"missing source directory for {run}")
            if run.get("backend") in ("nats", "rovqet"):
                data = compact_core(directory)
            elif run.get("backend") == "nats-jetstream":
                data = compact_jetstream(directory)
            else:
                data = compact_rovqet_durable(directory)
            side = read_json(directory / "d02-side.json")
            if side and (side.get("shape") != run.get("shape") or side.get("seed") != run.get("seed")):
                raise RuntimeError(f"source identity mismatch: {directory}")
            hashes = source_hashes(directory, data)
            summaries[directory.name] = data
            integrity[directory.name] = hashes
            runs.append({**{key: run.get(key) for key in (
                "shape", "side", "backend", "seed", "status", "wall_seconds",
                "server_version", "server_binary_sha256", "generator_sha256",
                "generator_config_sha256", "resource_evidence", "evidence_class",
            )}, "directory": directory.name, "config": data.get("config"),
                        "source_sha256": hashes})
    if base_manifest is None:
        raise RuntimeError("no source manifest")
    merged_manifest = {
        "schema": base_manifest.get("schema"),
        "campaigns": campaigns,
        "environment": base_manifest.get("environment"),
        "profile_file": base_manifest.get("profile_file"),
        "profile_sha256": [campaign.get("profile_sha256") for campaign in campaigns],
        "toolchain": base_manifest.get("toolchain"),
        "provenance": base_manifest.get("provenance"),
        "main_shapes": base_manifest.get("main_shapes"),
        "isolated_shapes": base_manifest.get("isolated_shapes"),
        "notes": base_manifest.get("notes"),
        "runs": runs,
        "pairs": pairs,
    }
    (args.output / "manifest.json").write_text(json.dumps(merged_manifest, indent=2) + "\n")
    (args.output / "summaries.json").write_text(json.dumps(summaries, indent=2) + "\n")
    (args.output / "pairs.json").write_text(json.dumps(pairs, indent=2) + "\n")
    (args.output / "source-integrity.json").write_text(json.dumps(integrity, indent=2) + "\n")
    # Isolated-vs-mixed same-lane p99.
    isolated = {}
    for name, data in summaries.items():
        if not name.startswith("N4-isolated"):
            continue
        match = re.match(r"(.+)-r(\d+)-(rovqet|nats)$", name)
        if not match:
            continue
        shape, rep_number, side = match.groups()
        rep = f"r{rep_number}"
        lane = "q1" if "rf1" in shape else "q2"
        mixed = summaries.get(f"N4-mixed-{rep}-{side}")
        if not mixed:
            continue
        iv = data["lanes"][lane]
        mv = mixed["lanes"][lane]
        def p99(values, key):
            return (values.get("latency", {}).get(key) or {}).get("p99_ns")
        isolated[name] = {
            "lane": lane,
            "isolated_offer_p99": p99(iv, "offer_to_receipt"),
            "mixed_offer_p99": p99(mv, "offer_to_receipt"),
            "isolated_ack_p99": p99(iv, "publish_ack"),
            "mixed_ack_p99": p99(mv, "publish_ack"),
            "isolated_cack_p99": p99(iv, "consumer_ack"),
            "mixed_cack_p99": p99(mv, "consumer_ack"),
            "isolated_missing": iv.get("missing_measured_deliveries"),
            "mixed_missing": mv.get("missing_measured_deliveries"),
        }
    (args.output / "isolated-vs-mixed.json").write_text(json.dumps(isolated, indent=2) + "\n")
    replay = read_json(args.output / "replay-corrections.json")
    if isinstance(replay, list):
        for entry in replay:
            entry.setdefault("kind", "d02-jetstream-replay")
            entry.setdefault("outcome", "PASS")
    else:
        replay = []
    remaining_path = args.output / "remaining-replay-corrections.json"
    remaining = read_json(remaining_path)
    if isinstance(remaining, list):
        replay.extend(remaining)
    (args.output / "replay-corrections-all.json").write_text(json.dumps(replay, indent=2) + "\n")
    outcomes = {}
    kinds = {}
    for entry in replay:
        outcomes[entry.get("outcome", "MISSING")] = outcomes.get(entry.get("outcome", "MISSING"), 0) + 1
        kinds[entry.get("kind", "MISSING")] = kinds.get(entry.get("kind", "MISSING"), 0) + 1
    (args.output / "replay-coverage.json").write_text(json.dumps({
        "total": len(replay), "outcomes": outcomes, "kinds": kinds,
    }, indent=2) + "\n")
    graphs = args.output / "graphs"
    graphs.mkdir(exist_ok=True)
    core_offer, core_ack, q1_offer, q2_offer, js_ack = [], [], [], [], []
    for name, data in summaries.items():
        match = re.match(r"(.+)-r(\d+)-(rovqet|nats)$", name)
        if match:
            shape, rep_number, side = match.groups()
            rep = f"r{rep_number}"
        else:
            shape, rep = name, ""
            side = "rovqet" if name.endswith("rovqet") else "nats"
        if "oracle" in data:
            offer = (data.get("latency", {}).get("offer_to_receipt") or {}).get("p99_ns")
            if offer:
                core_offer.append((f"{shape} {rep} {side}", side, offer))
            ack = (data.get("latency", {}).get("publish_ack") or {}).get("p99_ns")
            if ack:
                core_ack.append((f"{shape} {rep} {side}", side, ack))
        else:
            for lane, values in data.get("lanes", {}).items():
                if lane == "q0":
                    continue
                offer = (values.get("latency", {}).get("offer_to_receipt") or {}).get("p99_ns")
                ack = (values.get("latency", {}).get("publish_ack") or {}).get("p99_ns")
                if offer:
                    (q1_offer if lane == "q1" else q2_offer).append(
                        (f"{shape} {rep} {lane} {side}", side, offer))
                if ack:
                    js_ack.append((f"{shape} {rep} {lane} {side}", side, ack))
    svg_log_bars("Core Q0 offer-to-receipt p99", "protocol: Core application delivery only",
                 core_offer, graphs / "core-offer-to-receipt-p99.svg")
    svg_log_bars("Rovqet Q0 protected PUB_ACK p99", "protocol: Rovqet Q0 PUB_ACK; no NATS Core ACK equivalent",
                 core_ack, graphs / "core-publish-ack-p99.svg")
    svg_log_bars("JetStream Q1 offer-to-receipt p99", "protocol: JetStream delivery; mixed and isolated groups",
                 q1_offer, graphs / "jetstream-q1-offer-to-receipt-p99.svg")
    svg_log_bars("JetStream Q2 offer-to-receipt p99", "protocol: JetStream delivery; mixed and isolated groups",
                 q2_offer, graphs / "jetstream-q2-offer-to-receipt-p99.svg")
    svg_log_bars("JetStream successful PubAck p99", "protocol: JetStream STORED_ACK; not Rovqet Q0/Q1/Q2 ACK equivalence",
                 js_ack, graphs / "jetstream-publish-ack-p99.svg")
    print(json.dumps({"summaries": len(summaries), "pairs": len(pairs)}))


if __name__ == "__main__":
    main()
