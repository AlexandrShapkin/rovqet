#!/usr/bin/env python3
"""Observation-derived SVG plots for the D-01 evidence bundle.

Every point comes from a specific run.json lane report or sampled resource summary.
Percentiles are plotted per run and never averaged across runs.
"""
from __future__ import annotations

import argparse
import html
import json
from pathlib import Path

COLORS = ["#1f77b4", "#d62728", "#2ca02c", "#9467bd", "#ff7f0e", "#17becf"]


def load_runs(root: Path) -> dict[str, dict]:
    runs = {}
    for path in sorted(root.glob("*/run.json")):
        runs[path.parent.name] = json.loads(path.read_text())
    return runs


def lane_metric(run: dict, lane: str, key: str):
    lanes = (run.get("generator_result") or {}).get("lanes", {})
    return lanes.get(lane, {}).get(key)


def fraction(run: dict, lane: str):
    value = lane_metric(run, lane, "expected_measured_deliveries")
    delivered = lane_metric(run, lane, "delivered_measured")
    if not value:
        return None
    return (delivered or 0) / value


def svg_scatter(path: Path, title: str, ylabel: str, categories: list[str],
                points: list[list[tuple[float, str]]], y_max: float | None = None,
                y_min: float = 0.0, note: str = ""):
    width, height = 900, 420
    left, right, top, bottom = 90, 40, 55, 90
    plot_w = width - left - right
    plot_h = height - top - bottom
    if y_max is None:
        y_max = max((value for group in points for value, _ in group), default=1.0) * 1.15
    y_max = max(y_max, y_min + 1e-9)
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}">',
        '<rect width="100%" height="100%" fill="#ffffff"/>',
        f'<text x="{width/2}" y="28" text-anchor="middle" font-family="sans-serif" font-size="18">{html.escape(title)}</text>',
        f'<text x="22" y="{top+plot_h/2}" transform="rotate(-90 22 {top+plot_h/2})" text-anchor="middle" font-family="sans-serif" font-size="13">{html.escape(ylabel)}</text>',
    ]
    for tick in range(5):
        value = y_min + (y_max - y_min) * tick / 4
        y = top + plot_h - (value - y_min) / (y_max - y_min) * plot_h
        parts.append(f'<line x1="{left}" y1="{y:.1f}" x2="{left+plot_w}" y2="{y:.1f}" stroke="#dddddd"/>')
        parts.append(f'<text x="{left-8}" y="{y+4:.1f}" text-anchor="end" font-family="sans-serif" font-size="11">{value:.3g}</text>')
    step = plot_w / max(1, len(categories))
    for index, (label, group) in enumerate(zip(categories, points)):
        centre = left + step * (index + 0.5)
        parts.append(f'<line x1="{centre:.1f}" y1="{top}" x2="{centre:.1f}" y2="{top+plot_h}" stroke="#f0f0f0"/>')
        parts.append(f'<text x="{centre:.1f}" y="{top+plot_h+28}" text-anchor="middle" font-family="sans-serif" font-size="12">{html.escape(label)}</text>')
        count = max(1, len(group))
        for slot, (value, tag) in enumerate(group):
            x = centre + (slot - (count - 1) / 2) * min(28, step / (count + 1))
            y = top + plot_h - (value - y_min) / (y_max - y_min) * plot_h
            parts.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="5" fill="{COLORS[slot % len(COLORS)]}"/>')
            parts.append(f'<text x="{x:.1f}" y="{y-9:.1f}" text-anchor="middle" font-family="sans-serif" font-size="9">{html.escape(tag)}</text>')
    parts.append(f'<line x1="{left}" y1="{top+plot_h}" x2="{left+plot_w}" y2="{top+plot_h}" stroke="#333333"/>')
    if note:
        parts.append(f'<text x="{left}" y="{height-12}" font-family="sans-serif" font-size="11" fill="#555555">{html.escape(note)}</text>')
    parts.append("</svg>")
    path.write_text("\n".join(parts) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = args.results_root
    args.output.mkdir(parents=True, exist_ok=False)
    core = load_runs(root / "d01-bffb133-core")
    q0 = load_runs(root / "d01-bffb133-q0")
    p5 = load_runs(root / "d01-bffb133-p5")
    p6 = load_runs(root / "d01-bffb133-p6")
    values = {"source": str(root.resolve()), "charts": {}}

    q0_profiles = [("Q0-low", "Q0 1k/s"), ("Q0-moderate", "Q0 2k/s"), ("Q0-overload", "Q0 20k/s pressure")]
    q0_p99, q0_frac = [], []
    for profile, _ in q0_profiles:
        p99, frac = [], []
        for repeat in (1, 2, 3):
            run = q0[f"{profile}-r{repeat}"]
            p99.append(((lane_metric(run, "q0", "ack_latency") or {}).get("p99_ns") or 0) / 1e6)
            frac.append(fraction(run, "q0") or 0.0)
        q0_p99.append([(v, f"r{i+1}") for i, v in enumerate(p99)])
        q0_frac.append([(v, f"r{i+1}") for i, v in enumerate(frac)])
    svg_scatter(args.output / "q0-ack-p99.svg", "Q0 PUB_ACK p99 by offered rate (per run)",
                "p99 (ms)", [label for _, label in q0_profiles], q0_p99,
                note="No percentile averaging. The 20k/s point is pressure evidence only.")
    svg_scatter(args.output / "q0-delivered-fraction.svg", "Q0 measured delivered / expected copies (per run)",
                "fraction", [label for _, label in q0_profiles], q0_frac, y_max=1.05,
                note="The 20k/s point uses q0_allow_pressure and is not a sustainable sample.")
    values["charts"]["q0_p99_ms"] = {profile: [v for v, _ in group] for (profile, _), group in zip(q0_profiles, q0_p99)}
    values["charts"]["q0_delivered_fraction"] = {profile: [v for v, _ in group] for (profile, _), group in zip(q0_profiles, q0_frac)}

    groups = ["Q0", "Q1", "Q2"]
    isolated_sources = [("P1", "q0"), ("P2", "q1"), ("P3", "q2")]
    isolated, mixed = [], []
    for (profile, lane), label in zip(isolated_sources, groups):
        vals = []
        for repeat in (1, 2, 3):
            run = core[f"{profile}-r{repeat}"]
            vals.append(((lane_metric(run, lane, "ack_latency") or {}).get("p99_ns") or 0) / 1e6)
        isolated.append([(v, f"r{i+1}") for i, v in enumerate(vals)])
        vals = []
        for repeat in (1, 2, 3):
            run = core[f"P4-r{repeat}"]
            vals.append(((lane_metric(run, lane, "ack_latency") or {}).get("p99_ns") or 0) / 1e6)
        mixed.append([(v, f"r{i+1}") for i, v in enumerate(vals)])
    svg_scatter(args.output / "isolated-vs-mixed-p99.svg",
                "Isolated lane vs mixed P4 PUB_ACK p99 (per run)",
                "p99 (ms)", [f"{g} isolated ({p})" for g, (p, _) in zip(groups, isolated_sources)] + ["P4 mixed Q0", "P4 mixed Q1", "P4 mixed Q2"],
                isolated + mixed,
                note="Three-broker topology, idle other lanes. Per-run points; no averaging.")
    values["charts"]["isolated_p99_ms"] = {g: [v for v, _ in group] for g, group in zip(groups, isolated)}
    values["charts"]["mixed_p99_ms"] = {g: [v for v, _ in group] for g, group in zip(groups, mixed)}

    p5_profiles = [("P5-baseline", "P5 500/s baseline"), ("P5-pressure-low", "P5 2.5k/s pressure"), ("P5-pressure-high", "P5 5k/s pressure")]
    p5_p99, p5_frac = [], []
    for profile, _ in p5_profiles:
        p99, frac = [], []
        for repeat in (1, 2, 3):
            run = p5[f"{profile}-r{repeat}"]
            p99.append(((lane_metric(run, "q0", "ack_latency") or {}).get("p99_ns") or 0) / 1e6)
            frac.append(fraction(run, "q0") or 0.0)
        p5_p99.append([(v, f"r{i+1}") for i, v in enumerate(p99)])
        p5_frac.append([(v, f"r{i+1}") for i, v in enumerate(frac)])
    svg_scatter(args.output / "p5-ack-p99.svg", "Protected wire PUB_ACK p99 under ordinary Q0 pressure",
                "p99 (ms)", [label for _, label in p5_profiles], p5_p99,
                note="Same 10 publishers, 1 subscriber and 256 B payload. Pressure points are not sustainable samples.")
    svg_scatter(args.output / "p5-delivered-fraction.svg", "Protected wire pressure: Q0 delivered / expected copies",
                "fraction", [label for _, label in p5_profiles], p5_frac, y_max=1.05,
                note="Pressure evidence only; full scheduler CONTROL/BULK isolation remains NOT_RUN.")
    values["charts"]["p5_p99_ms"] = {profile: [v for v, _ in group] for (profile, _), group in zip(p5_profiles, p5_p99)}
    values["charts"]["p5_delivered_fraction"] = {profile: [v for v, _ in group] for (profile, _), group in zip(p5_profiles, p5_frac)}

    p6_labels = ["P6-idle", "P6-active"]
    rss, cpu = [], []
    for profile in p6_labels:
        rvals, cvals = [], []
        for repeat in (1, 2, 3):
            run = p6[f"{profile}-r{repeat}"]
            broker = (run.get("resources") or {}).get("broker") or {}
            rvals.append((broker.get("rss_max_bytes") or 0) / (1024 * 1024))
            cvals.append(broker.get("cpu_percent_mean") or 0.0)
        rss.append([(v, f"r{i+1}") for i, v in enumerate(rvals)])
        cpu.append([(v, f"r{i+1}") for i, v in enumerate(cvals)])
    svg_scatter(args.output / "p6-idle-active-rss.svg", "P6 broker peak RSS: 2,000 idle vs same idle + active",
                "RSS (MiB)", p6_labels, rss,
                note="Same broker topology. No A07 10k idle rerun.")
    svg_scatter(args.output / "p6-idle-active-cpu.svg", "P6 broker mean CPU: 2,000 idle vs same idle + active",
                "CPU (%)", p6_labels, cpu,
                note="CPU includes sampled setup/hold/teardown; not a steady-state claim.")
    values["charts"]["p6_rss_mib"] = {profile: [v for v, _ in group] for profile, group in zip(p6_labels, rss)}
    values["charts"]["p6_cpu_percent"] = {profile: [v for v, _ in group] for profile, group in zip(p6_labels, cpu)}

    (args.output / "plotted-values.json").write_text(json.dumps(values, indent=2) + "\n")
    print(json.dumps({"output": str(args.output), "charts": len(values["charts"])}))


if __name__ == "__main__":
    main()
