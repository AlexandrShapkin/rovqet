#!/usr/bin/env python3
"""Render observation-derived SVGs for the post-MVP diagnostic slice.

Only recorded observations are plotted. No value is synthesized; invalid runs are
annotated on the chart but never plotted as a valid point.
"""
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parent
EVIDENCE = ROOT / "evidence/post-mvp-performance"
OUT = EVIDENCE / "graphs"
COLORS = ["#1f77b4", "#d62728", "#2ca02c", "#9467bd", "#ff7f0e", "#8c564b"]


def canvas(title, subtitle, width=760, height=420):
    return [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        f'<text x="20" y="24" font-family="sans-serif" font-size="16">{title}</text>',
        f'<text x="20" y="44" font-family="sans-serif" font-size="11" fill="#555">{subtitle}</text>',
    ]


def line(points, color, width=2):
    return '<polyline fill="none" stroke="%s" stroke-width="%s" points="%s"/>' % (
        color,
        width,
        " ".join(f"{x:.1f},{y:.1f}" for x, y in points),
    )


def circle(x, y, color, r=3):
    return f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r}" fill="{color}"/>'


def text(x, y, value, size=10, anchor="start", color="#222"):
    return f'<text x="{x:.1f}" y="{y:.1f}" font-family="sans-serif" font-size="{size}" text-anchor="{anchor}" fill="{color}">{value}</text>'


def graph_q1_segment(data):
    width, height = 760, 420
    left, right, top, bottom = 70, 730, 70, 350
    max_y = 90.0
    def y(v): return bottom - min(v, max_y) / max_y * (bottom - top)
    svg = canvas("Q1 sync barrier vs populated segments (3 seeds)",
                 "Whole-log barrier: all segments + manifest temp/fsync/rename + dir sync; p50/p99 per run")
    for tick in range(0, 91, 15):
        yy = y(tick)
        svg.append(f'<line x1="{left}" y1="{yy:.1f}" x2="{right}" y2="{yy:.1f}" stroke="#eee"/>')
        svg.append(text(left - 8, yy + 3, f"{tick} ms", 9, "end"))
    xs = {1: 150, 8: 380, 64: 620}
    for seg, x in xs.items():
        svg.append(f'<line x1="{x}" y1="{top}" x2="{x}" y2="{bottom}" stroke="#ddd" stroke-dasharray="3,3"/>')
        svg.append(text(x, bottom + 18, f"{seg} seg", 10, "middle"))
    for i, seed in enumerate((42, 43, 44)):
        rows = [r for r in data if r["seed"] == seed]
        rows.sort(key=lambda r: r["segments_before"])
        color = COLORS[i]
        p50 = [(xs[r["segments_before"]], y(r["sync"]["p50_ns"] / 1e6)) for r in rows]
        p99 = [(xs[r["segments_before"]], y(r["sync"]["p99_ns"] / 1e6)) for r in rows]
        svg.append(line(p50, color))
        svg.append(line(p99, color, 1))
        for x, yy in p50:
            svg.append(circle(x, yy, color))
        for x, yy in p99:
            svg.append(circle(x, yy, color, 2))
        svg.append(text(560, 70 + i * 16, f"seed {seed}: solid=p50, thin=p99", 10, "start", color))
    svg.append(text(20, height - 15, "Source: benchmarks/evidence/post-mvp-performance/observations.json", 9, "start", "#666"))
    svg.append("</svg>")
    return "\n".join(svg)


def graph_e3(data):
    width, height = 760, 420
    left, right, top, bottom = 70, 730, 70, 350
    runs = [f"E3-A-r{i}" for i in (1, 2, 3)] + [f"E3-B-r{i}" for i in (1, 2, 3)]
    values = []
    for run in runs:
        item = data.get(run, {})
        q1 = (item.get("lanes") or {}).get("q1") or {}
        values.append(None if item.get("valid") is not True else q1.get("offer_sent", {}).get("p99"))
    finite = [v / 1e6 for v in values if v is not None]
    lo = 0.01
    hi = max([0.1] + finite) * 2
    def y(v): return bottom - (math.log10(max(v, lo)) - math.log10(lo)) / (math.log10(hi) - math.log10(lo)) * (bottom - top)
    svg = canvas("E3 publisher-count A/B: Q1 offer→send p99", "Same total rate/payload; invalid run annotated, not plotted; log ns→ms")
    for exp in range(int(math.floor(math.log10(lo))), int(math.ceil(math.log10(hi))) + 1):
        val = 10 ** exp
        if lo <= val <= hi:
            yy = y(val)
            svg.append(f'<line x1="{left}" y1="{yy:.1f}" x2="{right}" y2="{yy:.1f}" stroke="#eee"/>')
            svg.append(text(left - 8, yy + 3, f"{val:g} ms", 9, "end"))
    barw = (right - left) / len(runs) * 0.62
    for i, (run, value) in enumerate(zip(runs, values)):
        x = left + (i + 0.5) * (right - left) / len(runs)
        svg.append(text(x, bottom + 18, run.replace("E3-", ""), 9, "middle"))
        if value is None:
            svg.append(text(x, bottom - 20, "INVALID", 9, "middle", "#d62728"))
            continue
        yy = y(value / 1e6)
        svg.append(f'<rect x="{x - barw/2:.1f}" y="{yy:.1f}" width="{barw:.1f}" height="{bottom-yy:.1f}" fill="{COLORS[0 if "A" in run else 1]}"/>')
        svg.append(text(x, yy - 5, f"{value/1e6:.2f}", 9, "middle"))
    svg.append(text(20, height - 15, "Source: observations.json e3; E3-B-r3 generator fetch StaleGeneration, oracle invalid", 9, "start", "#666"))
    svg.append("</svg>")
    return "\n".join(svg)


def graph_e6(data):
    width, height = 760, 420
    left, right, top, bottom = 70, 730, 70, 350
    lo, hi = 1.0, 12000.0
    def y(v): return bottom - (math.log10(max(v, lo)) - math.log10(lo)) / (math.log10(hi) - math.log10(lo)) * (bottom - top)
    svg = canvas("E6 25 s: isolated/mixed publication ACK p99", "P2 Q1 isolated, P3 Q2 isolated, P4 mixed; per seed; log ms")
    for exp in range(0, 5):
        val = 10 ** exp
        if lo <= val <= hi:
            yy = y(val)
            svg.append(f'<line x1="{left}" y1="{yy:.1f}" x2="{right}" y2="{yy:.1f}" stroke="#eee"/>')
            svg.append(text(left - 8, yy + 3, f"{val:g} ms", 9, "end"))
    series = [
        ("P2 Q1 isolated", ["P2-r1", "P2-r2", "P2-r3"], "q1", COLORS[0]),
        ("P4 Q1 mixed", ["P4-long-conservative-r1", "P4-long-conservative-r2", "P4-long-conservative-r3"], "q1", COLORS[1]),
        ("P3 Q2 isolated", ["P3-r1", "P3-r2", "P3-r3"], "q2", COLORS[2]),
        ("P4 Q2 mixed", ["P4-long-conservative-r1", "P4-long-conservative-r2", "P4-long-conservative-r3"], "q2", COLORS[3]),
    ]
    for idx, (label, runs, lane, color) in enumerate(series):
        points = []
        for i, run in enumerate(runs):
            item = data.get(run, {})
            v = (((item.get("lanes") or {}).get(lane) or {}).get("offer_ack") or {}).get("p99")
            if v is None:
                continue
            x = left + (idx * 3 + i + 0.5) * (right - left) / 12
            points.append((x, y(v / 1e6)))
            svg.append(circle(x, y(v / 1e6), color, 3))
            svg.append(text(x, y(v / 1e6) - 5, f"{v/1e6:.1f}", 8, "middle"))
        if points:
            svg.append(line(points, color, 1))
        svg.append(text(530, 70 + idx * 16, label, 10, "start", color))
    for i in range(3):
        x = left + (i + 0.5) * (right - left) / 3
        svg.append(text(x, bottom + 18, f"seed {42+i}", 10, "middle"))
    svg.append(text(20, height - 15, "Source: observations.json e6; P4 r3 is a real observed tail, not averaged away", 9, "start", "#666"))
    svg.append("</svg>")
    return "\n".join(svg)


def graph_e5(data):
    width, height = 760, 420
    left, right, top, bottom = 70, 730, 70, 350
    lo, hi = 10.0, 150.0
    def y(v): return bottom - (math.log10(max(v, lo)) - math.log10(lo)) / (math.log10(hi) - math.log10(lo)) * (bottom - top)
    svg = canvas("E5 N1-fanout: offer→receipt p99", "60 measured offers, 1,000 subscribers; Rovqet ADMITTED vs NATS Core unconfirmed; log ms")
    for val in (10, 20, 50, 100):
        yy = y(val)
        svg.append(f'<line x1="{left}" y1="{yy:.1f}" x2="{right}" y2="{yy:.1f}" stroke="#eee"/>')
        svg.append(text(left - 8, yy + 3, f"{val} ms", 9, "end"))
    for i, seed in enumerate((42, 43, 44)):
        for j, side in enumerate(("rovqet", "nats")):
            run = f"N1-fanout-r{i+1}-{side}"
            item = data.get(run, {})
            e2e = (item.get("e2e") or {}).get("p99_ns")
            if e2e is None:
                continue
            x = left + ((i * 2 + j + 0.5) * (right - left) / 6)
            yy = y(e2e / 1e6)
            svg.append(circle(x, yy, COLORS[0 if side == "rovqet" else 1], 4))
            svg.append(text(x, yy - 6, f"{e2e/1e6:.1f}", 8, "middle"))
        svg.append(text(left + (i + 0.5) * (right - left) / 3, bottom + 18, f"seed {seed}", 10, "middle"))
    svg.append(text(540, 70, "Rovqet", 10, "start", COLORS[0]))
    svg.append(text(540, 86, "NATS Core", 10, "start", COLORS[1]))
    svg.append(text(20, height - 15, "Source: observations.json e5; delivery identities 60,000/60,000 both sides", 9, "start", "#666"))
    svg.append("</svg>")
    return "\n".join(svg)



def graph_q2_history(data):
    width, height = 760, 440
    left, right, top, bottom = 70, 730, 70, 370
    lo, hi = 0.01, 10000.0
    def y(v): return bottom - (math.log10(max(v, lo)) - math.log10(lo)) / (math.log10(hi) - math.log10(lo)) * (bottom - top)
    svg = canvas("Q2 retained-history scaling: component p99", "0/160/640 preloaded committed records; 3 seeds; log ms; proposal trend alone is not component proof")
    for exp in range(-2, 5):
        val = 10 ** exp
        if lo <= val <= hi:
            yy = y(val)
            svg.append(f'<line x1="{left}" y1="{yy:.1f}" x2="{right}" y2="{yy:.1f}" stroke="#eee"/>')
            svg.append(text(left - 8, yy + 3, f"{val:g} ms", 9, "end"))
    xs = {0: 160, 160: 390, 640: 620}
    components = [
        ("propose", "propose", COLORS[0]),
        ("q2_state_persist", "state persist", COLORS[1]),
        ("view_clone", "view clone", COLORS[2]),
        ("fetch", "FETCH", COLORS[3]),
        ("serialize", "serialize", COLORS[4]),
    ]
    runs = data["runs"]
    for idx, (key, label, color) in enumerate(components):
        for seed in (1, 2, 3):
            for preload in (0, 160, 640):
                name = f"Q2-H{preload}-r{seed}"
                item = runs.get(name, {})
                node = item.get("storage", {}).get(key) if key == "q2_state_persist" else item.get(key)
                value = (node or {}).get("p99")
                if value is None:
                    continue
                svg.append(circle(xs[preload], y(value / 1e6), color, 2.5))
        svg.append(text(540, 70 + idx * 16, label, 10, "start", color))
    for preload, x in xs.items():
        svg.append(text(x, bottom + 18, f"{preload} preload", 9, "middle"))
    svg.append(text(20, height - 15, "Source: q2-observations.json; all 3 voters had equal message sets and cursors", 9, "start", "#666"))
    svg.append("</svg>")
    return "\n".join(svg)


def graph_e5_final(data):
    width, height = 760, 420
    left, right, top, bottom = 70, 730, 70, 350
    lo, hi = 10.0, 150.0
    def y(v): return bottom - (math.log10(max(v, lo)) - math.log10(lo)) / (math.log10(hi) - math.log10(lo)) * (bottom - top)
    svg = canvas("Final N1-fanout 25 s: offer→receipt p50/p99", "500 measured offers, 1,000 subscribers; r3 Rovqet INVALID (1 rejected) and not plotted as a valid point")
    for val in (10, 20, 50, 100):
        yy = y(val)
        svg.append(f'<line x1="{left}" y1="{yy:.1f}" x2="{right}" y2="{yy:.1f}" stroke="#eee"/>')
        svg.append(text(left - 8, yy + 3, f"{val} ms", 9, "end"))
    runs = data["runs"]
    for i, seed in enumerate((42, 43, 44)):
        for side, color in (("rovqet", COLORS[0]), ("nats", COLORS[1])):
            item = runs.get(f"N1-fanout-r{i+1}-{side}", {})
            if item.get("valid") is not True:
                x = left + ((i * 2 + (1 if side == "nats" else 0) + 0.5) * (right - left) / 6)
                svg.append(text(x, bottom - 20, "INVALID", 8, "middle", "#d62728"))
                continue
            for j, key in enumerate(("p50_ns", "p99_ns")):
                v = (item.get("e2e") or {}).get(key)
                if v is None:
                    continue
                x = left + ((i * 2 + (1 if side == "nats" else 0) + 0.5) * (right - left) / 6) + (j - 0.5) * 12
                yy = y(v / 1e6)
                svg.append(circle(x, yy, color, 3 if key == "p99_ns" else 2))
                svg.append(text(x, yy - 5, f"{v/1e6:.1f}", 8, "middle"))
        svg.append(text(left + (i + 0.5) * (right - left) / 3, bottom + 18, f"seed {seed}", 10, "middle"))
    svg.append(text(530, 70, "Rovqet", 10, "start", COLORS[0]))
    svg.append(text(530, 86, "NATS Core", 10, "start", COLORS[1]))
    svg.append(text(20, height - 15, "Source: e5-final-observations.json; semantics differ, no ACK equivalence", 9, "start", "#666"))
    svg.append("</svg>")
    return "\n".join(svg)

def main():
    data = json.loads((EVIDENCE / "observations.json").read_text())
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "q1-segment-sync.svg").write_text(graph_q1_segment(data["e4_segment"]))
    (OUT / "e3-publisher-ab.svg").write_text(graph_e3(data["e3"]))
    (OUT / "e6-isolated-mixed.svg").write_text(graph_e6(data["e6"]))
    (OUT / "e5-nats-fanout.svg").write_text(graph_e5(data["e5"]))
    q2 = json.loads((EVIDENCE / "q2-observations.json").read_text())
    (OUT / "q2-history-components.svg").write_text(graph_q2_history(q2))
    final = json.loads((EVIDENCE / "e5-final-observations.json").read_text())
    (OUT / "e5-final-25s.svg").write_text(graph_e5_final(final))
    print("wrote", sorted(p.name for p in OUT.iterdir()))


if __name__ == "__main__":
    main()
