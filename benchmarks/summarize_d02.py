#!/usr/bin/env python3
"""Compact D-02 summary and observation-derived SVG plots from raw run directories."""
from __future__ import annotations

import argparse
import json
from pathlib import Path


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


def compact_core(run_dir):
    run = read_json(Path(run_dir) / "run.json")
    result = run.get("generator_result", {})
    oracle = result.get("oracle", {})
    measurement = result.get("measurement", {})
    return {
        "status": run.get("status"),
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
    }


def compact_jetstream(run_dir):
    summary = read_json(Path(run_dir) / "summary.json")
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
    side = read_json(Path(run_dir) / "d02-side.json")
    return {
        "status": summary.get("valid") if summary else side.get("status"),
        "comparability": summary.get("comparability"),
        "second_comparability": summary.get("second_comparability"),
        "evidence": summary.get("evidence"),
        "second_evidence": summary.get("second_evidence"),
        "lanes": lanes,
        "resources": side.get("resources") or summary.get("resources"),
        "resource_evidence": side.get("resource_evidence"),
        "process_exits": side.get("process_exits") or summary.get("process_exits"),
        "provenance": side.get("provenance"),
    }


def compact_rovqet_durable(run_dir):
    summary = read_json(Path(run_dir) / "summary.json")
    run = read_json(Path(run_dir) / "run.json")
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
        "lanes": lanes,
        "resources": run.get("resources"),
        "process_exits": run.get("process_exits"),
        "binary_hashes": run.get("binary_hashes"),
    }


def svg_bars(title, rows, path):
    rows = [row for row in rows if row[2] is not None]
    if not rows:
        return
    width = 1100
    height = 40 + 34 * len(rows)
    maximum = max(value for _, _, value in rows) or 1
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        f'<text x="10" y="24" font-family="sans-serif" font-size="16">{title}</text>',
    ]
    for index, (label, side, value) in enumerate(rows):
        y = 42 + index * 34
        bar = int(760 * value / maximum)
        parts.append(f'<text x="10" y="{y + 14}" font-family="sans-serif" font-size="12">{label} {side}</text>')
        parts.append(f'<rect x="330" y="{y}" width="{bar}" height="20" fill="{"#2a6fdb" if side == "rovqet" else "#d9822b"}"/>')
        parts.append(f'<text x="{340 + bar}" y="{y + 14}" font-family="sans-serif" font-size="12">{value/1e6:.3f} ms</text>')
    parts.append("</svg>")
    path.write_text("\n".join(parts) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, nargs="+", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    summaries = {}
    ack_rows = []
    offer_rows = []
    all_pairs = []
    all_runs = []
    for results in args.results:
        manifest = read_json(results / "manifest.json")
        all_pairs.extend(manifest.get("pairs", []))
        all_runs.extend(manifest.get("runs", []))
        for run in manifest.get("runs", []):
            directory = results / f"{run['shape']}-r{run['profile'] if 'profile' in run else ''}"
        # Manifest directory names are shape-rN-side; derive from the recorded shape/run order.
            candidates = sorted(results.glob(f"{run['shape']}-r*-{run['side']}"))
            if not candidates:
                continue
            # The manifest order is deterministic; match by seed and side within the shape.
            directory = next((candidate for candidate in candidates
                              if read_json(candidate / "d02-side.json").get("seed") == run.get("seed")), candidates[0])
            if run.get("backend") in ("nats", "rovqet"):
                data = compact_core(directory)
            elif run.get("backend") == "nats-jetstream":
                data = compact_jetstream(directory)
            else:
                data = compact_rovqet_durable(directory)
            summaries[directory.name] = data
            seed = run.get("seed")
            for lane, values in data.get("lanes", {}).items():
                if lane == "q0":
                    continue
                p99 = (values.get("latency", {}).get("publish_ack") or {}).get("p99_ns")
                if p99:
                    ack_rows.append((f"{run['shape']} r{seed} {lane}", run["side"], p99))
                e2e = (values.get("latency", {}).get("offer_to_receipt") or {}).get("p99_ns")
                if e2e:
                    offer_rows.append((f"{run['shape']} r{seed} {lane}", run["side"], e2e))
            if run.get("backend") in ("nats", "rovqet"):
                ack = (data.get("latency", {}).get("publish_ack") or {}).get("p99_ns")
                if ack:
                    ack_rows.append((f"{run['shape']} r{seed}", run["side"], ack))
                e2e = (data.get("latency", {}).get("offer_to_receipt") or {}).get("p99_ns")
                if e2e:
                    offer_rows.append((f"{run['shape']} r{seed}", run["side"], e2e))
    (args.output / "summaries.json").write_text(json.dumps(summaries, indent=2) + "\n")
    (args.output / "pairs.json").write_text(json.dumps(all_pairs, indent=2) + "\n")
    graph = args.output / "graphs"
    graph.mkdir(exist_ok=True)
    svg_bars("D-02 successful publish ACK p99 (not a cross-backend equivalence claim)",
             ack_rows, graph / "publish-ack-p99.svg")
    svg_bars("D-02 offer-to-receipt p99", offer_rows, graph / "offer-to-receipt-p99.svg")
    print(json.dumps({"summaries": len(summaries), "pairs": len(all_pairs)}))


if __name__ == "__main__":
    main()
