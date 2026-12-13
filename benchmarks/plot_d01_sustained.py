#!/usr/bin/env python3
"""Observation-derived SVG plots for the focused D-01 longer confirmation."""
from __future__ import annotations

import argparse
import html
import json
from pathlib import Path

COLORS = ["#1f77b4", "#d62728", "#2ca02c", "#9467bd", "#ff7f0e", "#17becf"]


def line_chart(path: Path, title: str, ylabel: str, series: list[tuple[str, list[float]]],
               y_max: float | None = None, note: str = ""):
    width, height = 980, 430
    left, right, top, bottom = 95, 35, 55, 95
    plot_w = width - left - right
    plot_h = height - top - bottom
    max_len = max((len(values) for _, values in series), default=1)
    if y_max is None:
        y_max = max((max(values, default=0) for _, values in series), default=1) * 1.1
    y_max = max(y_max, 1e-9)
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}">',
        '<rect width="100%" height="100%" fill="#ffffff"/>',
        f'<text x="{width/2}" y="28" text-anchor="middle" font-family="sans-serif" font-size="18">{html.escape(title)}</text>',
        f'<text x="22" y="{top+plot_h/2}" transform="rotate(-90 22 {top+plot_h/2})" text-anchor="middle" font-family="sans-serif" font-size="13">{html.escape(ylabel)}</text>',
    ]
    for tick in range(5):
        value = y_max * tick / 4
        y = top + plot_h - value / y_max * plot_h
        parts.append(f'<line x1="{left}" y1="{y:.1f}" x2="{left+plot_w}" y2="{y:.1f}" stroke="#dddddd"/>')
        parts.append(f'<text x="{left-8}" y="{y+4:.1f}" text-anchor="end" font-family="sans-serif" font-size="11">{value:.3g}</text>')
    for tick in range(0, max_len, max(1, max_len // 10)):
        x = left + (tick / max(1, max_len - 1)) * plot_w if max_len > 1 else left
        parts.append(f'<text x="{x:.1f}" y="{top+plot_h+26}" text-anchor="middle" font-family="sans-serif" font-size="11">{tick}</text>')
    for slot, (label, values) in enumerate(series):
        if not values:
            continue
        points = []
        for index, value in enumerate(values):
            x = left + (index / max(1, max_len - 1)) * plot_w if max_len > 1 else left
            y = top + plot_h - (value / y_max) * plot_h
            points.append(f"{x:.1f},{y:.1f}")
        parts.append(f'<polyline points="{" ".join(points)}" fill="none" stroke="{COLORS[slot % len(COLORS)]}" stroke-width="2"/>')
        parts.append(f'<text x="{left + 8 + (slot % 3) * 250}" y="{height-45 + (slot // 3) * 16}" font-family="sans-serif" font-size="11" fill="{COLORS[slot % len(COLORS)]}">{html.escape(label)}</text>')
    parts.append(f'<line x1="{left}" y1="{top+plot_h}" x2="{left+plot_w}" y2="{top+plot_h}" stroke="#333333"/>')
    if note:
        parts.append(f'<text x="{left}" y="{height-10}" font-family="sans-serif" font-size="11" fill="#555555">{html.escape(note)}</text>')
    parts.append("</svg>")
    path.write_text("\n".join(parts) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--analysis", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    runs = json.loads(args.analysis.read_text())
    values = {"charts": {}}

    def series_for(predicate, lane_key, metric):
        result = []
        for run in runs:
            if not predicate(run["run"]):
                continue
            lane = run["lanes"].get(lane_key)
            if not lane:
                continue
            result.append((run["run"], [row[metric] if row[metric] is not None else 0.0
                                        for row in lane["bins"]]))
        return result

    q0_ack = series_for(lambda name: name.startswith("Q0-moderate-long"), "q0", "ack_p99_ms")
    q0_out = series_for(lambda name: name.startswith("Q0-moderate-long"), "q0", "outstanding")
    p4_q1_out = series_for(lambda name: name.startswith("P4-long-conservative"), "q1", "outstanding")
    p4_q2_out = series_for(lambda name: name.startswith("P4-long-conservative"), "q2", "outstanding")
    p4_q1_ack = series_for(lambda name: name.startswith("P4-long-conservative"), "q1", "ack_p99_ms")
    p4_q2_ack = series_for(lambda name: name.startswith("P4-long-conservative"), "q2", "ack_p99_ms")

    line_chart(args.output / "sustained-q0-moderate-ack.svg",
               "Q0-moderate-long: 1 s-bin PUB_ACK p99", "p99 (ms)", q0_ack,
               note="Three deterministic runs, 5 s warm-up + 25 s measured window. No averaging.")
    line_chart(args.output / "sustained-q0-moderate-outstanding.svg",
               "Q0-moderate-long: outstanding measured copies", "copies", q0_out,
               note="Cumulative admitted copies minus cumulative delivered copies, per 1 s bin.")
    line_chart(args.output / "sustained-p4-durable-outstanding.svg",
               "P4-long-conservative: durable outstanding records", "records",
               p4_q1_out + p4_q2_out,
               note="Cumulative committed minus cumulative consumer-ACKed, per 1 s bin.")
    line_chart(args.output / "sustained-p4-durable-ack.svg",
               "P4-long-conservative: durable PUB_ACK p99", "p99 (ms)",
               p4_q1_ack + p4_q2_ack, y_max=max(
                   [max(v, default=0) for _, v in p4_q1_ack + p4_q2_ack] + [1]) * 1.1,
               note="The r3 Q1/Q2 tail spike is visible; no stable-latency claim is made for that run.")
    values["charts"] = {
        "q0_moderate_ack_p99_ms": {label: vals for label, vals in q0_ack},
        "q0_moderate_outstanding": {label: vals for label, vals in q0_out},
        "p4_q1_outstanding": {label: vals for label, vals in p4_q1_out},
        "p4_q2_outstanding": {label: vals for label, vals in p4_q2_out},
        "p4_q1_ack_p99_ms": {label: vals for label, vals in p4_q1_ack},
        "p4_q2_ack_p99_ms": {label: vals for label, vals in p4_q2_ack},
    }
    (args.output / "sustained-plotted-values.json").write_text(json.dumps(values, indent=2) + "\n")
    print(json.dumps({"output": str(args.output), "charts": len(values["charts"])}))


if __name__ == "__main__":
    main()
