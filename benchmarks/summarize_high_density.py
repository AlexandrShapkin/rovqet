#!/usr/bin/env python3
"""Summarize the predeclared high-density idle-session comparison.

Reads the raw run directories produced by run_q0.py; writes compact summary.json,
individual-observation tables and observation-derived SVG graphs. No percentile is
averaged across runs and no value is invented for an unavailable sample.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SIZES = (1000, 4096, 10000)
PROFILES = {size: f"H-idle-{size}" for size in SIZES}


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def load_run(path):
    run = json.loads(path.read_text())
    measurement = (run.get("generator_result") or {}).get("measurement") or {}
    phases = (run.get("phase_resources") or {}).get("phases") or {}
    kernel = (run.get("phase_resources") or {}).get("kernel") or {}
    resources = run.get("resources") or {}
    evidence = run.get("idle_evidence") or {}
    broker = resources.get("broker") or {}
    idle = phases.get("idle") or {}
    setup = phases.get("setup") or {}
    return {
        "directory": str(path.parent.relative_to(path.parents[2])),
        "backend": run.get("backend"),
        "profile": run.get("profile"),
        "repetition": path.parent.name.rsplit("-r", 1)[-1],
        "seed": run.get("seed"),
        "status": run.get("status"),
        "status_reason": run.get("summary_error") or run.get("idle_error") or run.get("error"),
        "source_git_sha": run.get("git_sha"),
        "working_tree_dirty": run.get("working_tree_dirty"),
        "peak_broker_rss_bytes": broker.get("rss_max_bytes"),
        "broker_fd_max": broker.get("fd_max"),
        "broker_cpu_seconds": broker.get("cpu_seconds_delta"),
        "sampler_max_gap_secs": (resources.get("sampler_timing") or {}).get("max_gap_secs"),
        "sampler_valid": (resources.get("sampler_timing") or {}).get("valid"),
        "setup_secs": measurement.get("connection_establishment_secs"),
        "hold_secs": measurement.get("hold_secs"),
        "drain_secs": measurement.get("disconnect_secs"),
        "established": measurement.get("established_connections"),
        "authenticated": evidence.get("authenticated", measurement.get("authenticated")),
        "identity_distinct": measurement.get("identity_distinct"),
        "auth_required": measurement.get("auth_required"),
        "min_retained": measurement.get("min_retained_connections"),
        "end_retained": measurement.get("end_retained_connections"),
        "hold_samples": measurement.get("retained_hold_samples"),
        "setup_phase": {
            "broker_status": (setup.get("broker") or {}).get("status"),
            "broker_valid": (setup.get("broker") or {}).get("valid_timing"),
            "broker_cpu_percent": (setup.get("broker") or {}).get("cpu_percent_mean"),
            "broker_rss_max": (setup.get("broker") or {}).get("rss_max_bytes"),
            "generator_status": (setup.get("generator") or {}).get("status"),
        },
        "idle_phase": {
            "broker_status": (idle.get("broker") or {}).get("status"),
            "broker_valid": (idle.get("broker") or {}).get("valid_timing"),
            "broker_cpu_percent": (idle.get("broker") or {}).get("cpu_percent_mean"),
            "broker_rss_max": (idle.get("broker") or {}).get("rss_max_bytes"),
            "generator_cpu_percent": (idle.get("generator") or {}).get("cpu_percent_mean"),
            "generator_rss_max": (idle.get("generator") or {}).get("rss_max_bytes"),
        },
        "kernel": {
            "broker_sockets_min": (kernel.get("broker_sockets") or {}).get("established_min"),
            "broker_sockets_status": (kernel.get("broker_sockets") or {}).get("status"),
            "connz_min": (kernel.get("nats_connz") or {}).get("connections_min"),
            "connz_status": (kernel.get("nats_connz") or {}).get("status"),
        },
        "idle_evidence": {
            "authenticated": evidence.get("authenticated"),
            "identities": evidence.get("identities"),
            "hold_samples": evidence.get("hold_samples"),
            "events": evidence.get("events"),
        },
    }


def valid(run):
    return (run["status"] == "COMPLETE"
            and run["established"] == run["min_retained"] == run["end_retained"]
            and run["authenticated"] == run["established"]
            and run["kernel"]["broker_sockets_min"] == run["established"]
            and run["idle_phase"]["broker_valid"] is True
            and run["idle_phase"]["broker_status"] == "AVAILABLE")


def group_runs(runs):
    grouped = {}
    for run in runs:
        size = int(run["profile"].rsplit("-", 1)[-1])
        grouped.setdefault((run["backend"], size), []).append(run)
    for value in grouped.values():
        value.sort(key=lambda run: int(run["repetition"]))
    return grouped


def svg_chart(title, filename, groups, series, unit):
    """Grouped bar chart; one bar per observation, never an average."""
    width, height = 900, 420
    left, top, bottom = 90, 50, 70
    plot_w, plot_h = width - left - 30, height - top - bottom
    values = [value for _, values in series for value in values if value is not None]
    maximum = max(values) if values else 1.0
    maximum = maximum * 1.15 or 1.0
    bar_total = len(series)
    group_w = plot_w / max(1, len(groups))
    bar_w = group_w * 0.8 / max(1, bar_total)
    colors = ["#4c78a8", "#f58518", "#54a24b", "#e45756", "#72b7b2", "#b279a2"]
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
             f'viewBox="0 0 {width} {height}" role="img" aria-label="{title}">',
             f'<rect width="{width}" height="{height}" fill="#ffffff"/>',
             f'<text x="{width/2}" y="26" text-anchor="middle" font-family="sans-serif" '
             f'font-size="16">{title}</text>']
    for tick in range(5):
        value = maximum * tick / 4
        y = top + plot_h - plot_h * tick / 4
        parts.append(f'<line x1="{left}" y1="{y:.1f}" x2="{left+plot_w}" y2="{y:.1f}" stroke="#dddddd"/>')
        parts.append(f'<text x="{left-8}" y="{y+4:.1f}" text-anchor="end" font-family="sans-serif" '
                     f'font-size="11">{value:.2f}</text>')
    for index, group in enumerate(groups):
        x0 = left + index * group_w + group_w * 0.1
        parts.append(f'<text x="{left + index * group_w + group_w/2:.1f}" y="{top+plot_h+24}" '
                     f'text-anchor="middle" font-family="sans-serif" font-size="12">{group}</text>')
        for series_index, (label, values) in enumerate(series):
            for offset, value in enumerate(values):
                if value is None:
                    continue
                bar_h = plot_h * value / maximum
                x = x0 + series_index * bar_w + offset * bar_w / max(1, len(values))
                y = top + plot_h - bar_h
                parts.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{bar_w/max(1,len(values))-2:.1f}" '
                             f'height="{bar_h:.1f}" fill="{colors[series_index % len(colors)]}"/>')
    legend_x = left
    for series_index, (label, _) in enumerate(series):
        parts.append(f'<rect x="{legend_x}" y="{height-28}" width="12" height="12" '
                     f'fill="{colors[series_index % len(colors)]}"/>')
        parts.append(f'<text x="{legend_x+18}" y="{height-18}" font-family="sans-serif" '
                     f'font-size="12">{label} ({unit})</text>')
        legend_x += 210
    parts.append("</svg>")
    Path(filename).write_text("\n".join(parts) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-root", type=Path,
                        default=ROOT / "benchmarks/results/high-density-nats-comparison")
    parser.add_argument("--output", type=Path,
                        default=ROOT / "benchmarks/evidence/high-density-nats-comparison")
    args = parser.parse_args()
    runs = [load_run(path) for path in sorted(args.results_root.glob("*/*/run.json"))]
    if not runs:
        raise SystemExit("no run.json files found")
    grouped = group_runs(runs)
    pairs = []
    for size in SIZES:
        rovqet = grouped.get(("rovqet", size), [])
        nats = grouped.get(("nats", size), [])
        for index in range(min(len(rovqet), len(nats))):
            pair = {"size": size, "repetition": index + 1,
                    "seed": rovqet[index]["seed"], "rovqet": rovqet[index],
                    "nats": nats[index], "valid": valid(rovqet[index]) and valid(nats[index])}
            if pair["valid"]:
                delta = pair["nats"]["peak_broker_rss_bytes"] - pair["rovqet"]["peak_broker_rss_bytes"]
                pair["rss_delta_bytes"] = delta
                pair["lower_rss"] = "rovqet" if delta > 0 else "nats" if delta < 0 else "equal"
            pairs.append(pair)
    primary_pairs = [pair for pair in pairs if pair["size"] == 10000]
    directions = {pair.get("lower_rss") for pair in primary_pairs if pair["valid"]}
    primary = {
        "size": 10000,
        "pairs": primary_pairs,
        "all_three_valid": len(primary_pairs) == 3 and all(pair["valid"] for pair in primary_pairs),
        "direction_consistent": len(directions) == 1 and None not in directions,
        "direction": directions.pop() if len(directions) == 1 else None,
        "retained_sessions": {
            backend: min((run["min_retained"] or 0) for run in grouped.get((backend, 10000), []))
            for backend in ("rovqet", "nats")
        },
    }
    summary = {
        "schema": "rovqet-high-density-idle-summary-v1",
        "generated_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "results_root": str(args.results_root),
        "source_git_sha": runs[0]["source_git_sha"],
        "working_tree_dirty": runs[0]["working_tree_dirty"],
        "runs": runs,
        "pairs": pairs,
        "primary": primary,
        "notes": [
            "Individual observations; no percentile or cross-run average.",
            "RSS is broker-process resident memory, not kernel socket memory.",
            "Kernel socket memory is namespace-wide and not attributed to the broker.",
            "All runs used zero application publications in the measured window.",
        ],
    }
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    graphs = args.output / "graphs"
    graphs.mkdir(exist_ok=True)
    for size in SIZES:
        for backend in ("rovqet", "nats"):
            for run in grouped.get((backend, size), []):
                if run["peak_broker_rss_bytes"] is None:
                    raise SystemExit(f"missing RSS for {run['directory']}")
    groups = [f"{size:,} sessions" for size in SIZES]
    # Six bars per size: the three independent seeds on each backend. No average.
    rss_series = []
    setup_series = []
    idle_series = []
    for backend, backend_label in (("rovqet", "Rovqet"), ("nats", "NATS")):
        for index in range(3):
            label = f"{backend_label} r{index + 1}"
            def value(size, getter):
                runs_for_size = grouped.get((backend, size), [])
                return getter(runs_for_size[index]) if index < len(runs_for_size) else 0
            rss_series.append((label, [value(size, lambda run: (run["peak_broker_rss_bytes"] or 0) / 2**20)
                                       for size in SIZES]))
            setup_series.append((label, [value(size, lambda run: run["setup_secs"] or 0)
                                         for size in SIZES]))
            idle_series.append((label, [value(size, lambda run: (run["idle_phase"] or {}).get("broker_cpu_percent") or 0)
                                        for size in SIZES]))
    svg_chart("Peak broker RSS by session count (individual seeds)",
              graphs / "peak-broker-rss.svg", groups, rss_series, "MiB")
    svg_chart("Connection setup wall time (individual seeds)",
              graphs / "setup-wall-time.svg", groups, setup_series, "s")
    svg_chart("Idle-hold broker CPU (individual seeds)",
              graphs / "idle-cpu.svg", groups, idle_series, "% one core")

    table = ["| Size | Seed | Backend | Status | Peak RSS MiB | FD max | Setup s | Drain s | Idle CPU % | Retained | Auth IDs | Sockets | Connz |",
             "| ---: | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for run in sorted(runs, key=lambda run: (int(run["profile"].rsplit("-", 1)[-1]), run["backend"], int(run["repetition"]))):
        size = int(run["profile"].rsplit("-", 1)[-1])
        table.append(
            f"| {size:,} | {run['seed']} | {run['backend']} | {run['status']} | "
            f"{(run['peak_broker_rss_bytes'] or 0)/2**20:.1f} | {run['broker_fd_max']} | "
            f"{run['setup_secs']:.2f} | {run['drain_secs']:.2f} | "
            f"{run['idle_phase']['broker_cpu_percent'] if run['idle_phase']['broker_cpu_percent'] is not None else 'UNAVAILABLE'} | "
            f"{run['min_retained']} | {run['identity_distinct']} | "
            f"{run['kernel']['broker_sockets_min']} | "
            f"{run['kernel']['connz_min'] if run['kernel']['connz_min'] is not None else 'n/a'} |")
    (args.output / "table.md").write_text("\n".join(table) + "\n")
    print(json.dumps({"runs": len(runs), "pairs": len(pairs),
                      "primary_all_three_valid": primary["all_three_valid"],
                      "primary_direction_consistent": primary["direction_consistent"],
                      "primary_direction": primary["direction"]}, indent=1))


if __name__ == "__main__":
    main()
