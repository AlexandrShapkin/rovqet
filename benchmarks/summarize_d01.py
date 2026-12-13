#!/usr/bin/env python3
"""Emit per-run D-01 tables and JSON without averaging percentiles."""
from __future__ import annotations

import argparse
import json
from pathlib import Path


def load_runs(root: Path, prefix: str) -> list[tuple[str, dict]]:
    rows = []
    for source in sorted(root.glob(f"{prefix}*")):
        if not source.is_dir():
            continue
        for path in sorted(source.glob("*/run.json")):
            rows.append((path.parent.name, json.loads(path.read_text())))
    return rows


def number(value, digits=3):
    if value is None:
        return ""
    return f"{value:.{digits}f}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-root", type=Path, required=True)
    parser.add_argument("--prefix", action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    runs = []
    for prefix in args.prefix:
        runs.extend(load_runs(args.results_root, prefix))
    summary = []
    lines = [
        "# D-01 per-run observations",
        "",
        "Generated from raw run.json files. No percentile is averaged across runs.",
        "The last column is the run-time oracle safe-profile flag; it does not override the later unqualified latency/backlog analysis.",
        "",
        "| run | status | lane | offered measured | ack p99 ms | consumer ack p99 ms | delivered / expected | missing measured | missing warm-up | rejected | unknown | shed | oracle safe-profile |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for run_name, run in runs:
        for lane, values in (run.get("generator_result") or {}).get("lanes", {}).items():
            if not values.get("offered_measured"):
                continue
            ack = values.get("ack_latency") or {}
            cack = values.get("consumer_ack_latency") or {}
            row = {
                "run": run_name,
                "profile": run.get("profile"),
                "status": run.get("status"),
                "lane": lane,
                "offered_measured": values.get("offered_measured"),
                "ack_p99_ms": (ack.get("p99_ns") or 0) / 1e6 if ack.get("p99_ns") else None,
                "consumer_ack_p99_ms": (cack.get("p99_ns") or 0) / 1e6 if cack.get("p99_ns") else None,
                "delivered_measured": values.get("delivered_measured"),
                "expected_measured_deliveries": values.get("expected_measured_deliveries"),
                "missing_measured_deliveries": values.get("missing_measured_deliveries"),
                "missing_warmup_deliveries": values.get("missing_warmup_deliveries"),
                "rejected": values.get("rejected"),
                "unknown": values.get("unknown"),
                "shed": values.get("shed"),
                "sustainable": values.get("sustainable"),
            }
            summary.append(row)
            lines.append(
                "| {run} | {status} | {lane} | {offered} | {ack} | {cack} | {delivered} / {expected} | "
                "{missing} | {warm} | {rejected} | {unknown} | {shed} | {sustainable} |".format(
                    run=run_name,
                    status=run.get("status"),
                    lane=lane,
                    offered=row["offered_measured"],
                    ack=number(row["ack_p99_ms"]),
                    cack=number(row["consumer_ack_p99_ms"]),
                    delivered=row["delivered_measured"],
                    expected=row["expected_measured_deliveries"],
                    missing=row["missing_measured_deliveries"],
                    warm=row["missing_warmup_deliveries"],
                    rejected=row["rejected"],
                    unknown=row["unknown"],
                    shed=row["shed"],
                    sustainable=row["sustainable"],
                )
            )
        idle = run.get("idle_result") or {}
        if idle:
            oracle = idle.get("oracle") or {}
            broker = (run.get("resources") or {}).get("broker") or {}
            row = {
                "run": run_name,
                "profile": run.get("profile"),
                "status": run.get("status"),
                "lane": "idle",
                "idle_connected": oracle.get("connected"),
                "idle_authenticated": oracle.get("authenticated"),
                "idle_connection_failures": oracle.get("connection_failures"),
                "broker_rss_max_bytes": broker.get("rss_max_bytes"),
                "broker_cpu_percent_mean": broker.get("cpu_percent_mean"),
            }
            summary.append(row)
            lines.append(
                "| {run} | {status} | idle | — | — | — | {connected} connected / {auth} auth | "
                "fail {fail} | — | — | — | — | — |".format(
                    run=run_name,
                    status=run.get("status"),
                    connected=oracle.get("connected"),
                    auth=oracle.get("authenticated"),
                    fail=oracle.get("connection_failures"),
                )
            )
    (args.output / "run-table.md").write_text("\n".join(lines) + "\n")
    (args.output / "run-summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps({"runs": len(runs), "rows": len(summary), "output": str(args.output)}))


if __name__ == "__main__":
    main()
