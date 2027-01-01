#!/usr/bin/env python3
"""Dependency-free SVG graphs for the M0.1c matched pilots.

Every point is one independent run (profile/backend/seed); invalid or missing
points are annotated instead of interpolated. No cross-seed percentile or mean
of percentiles is drawn. The only means shown are explicitly process CPU means
from the sampled measurement window.
"""
from __future__ import annotations

import math
from pathlib import Path
from typing import Any

COLORS = {"rovqet": "#1f77b4", "nats": "#d62728", "mqtt": "#2ca02c"}
MARKERS = {"rovqet": "circle", "nats": "square", "mqtt": "triangle"}
BACKENDS = ("rovqet", "nats", "mqtt")


def esc(text: Any) -> str:
    return (
        str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def canvas(title: str, subtitle: str, width: int = 960, height: int = 460) -> list[str]:
    return [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        f'<text x="24" y="26" font-family="sans-serif" font-size="17" fill="#111">{esc(title)}</text>',
        f'<text x="24" y="47" font-family="sans-serif" font-size="11" fill="#555">{esc(subtitle)}</text>',
    ]


def text(x: float, y: float, value: Any, size: int = 10, anchor: str = "start",
         color: str = "#222", weight: str = "normal") -> str:
    return (
        f'<text x="{x:.1f}" y="{y:.1f}" font-family="sans-serif" font-size="{size}" '
        f'text-anchor="{anchor}" fill="{color}" font-weight="{weight}">{esc(value)}</text>'
    )


def marker(x: float, y: float, backend: str, size: float = 4.0) -> str:
    color = COLORS.get(backend, "#555")
    shape = MARKERS.get(backend, "circle")
    if shape == "square":
        return f'<rect x="{x - size:.1f}" y="{y - size:.1f}" width="{2 * size:.1f}" height="{2 * size:.1f}" fill="{color}"/>'
    if shape == "triangle":
        return (
            f'<polygon points="{x:.1f},{y - size:.1f} {x - size:.1f},{y + size:.1f} '
            f'{x + size:.1f},{y + size:.1f}" fill="{color}"/>'
        )
    return f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{size:.1f}" fill="{color}"/>'


def run_metric(result: dict[str, Any], key: str) -> float | None:
    metrics = (result.get("python_recompute") or {}).get("metrics", {})
    item = metrics.get(key) or {}
    if item.get("status") != "AVAILABLE" or item.get("p99_ns") is None:
        return None
    return float(item["p99_ns"])


def run_resource(result: dict[str, Any], process: str, key: str) -> float | None:
    window = result.get("resources_measurement_window", {})
    if not isinstance(window.get(process), dict):
        window = result.get("resources", {})
    value = (window.get(process) or {}).get(key)
    return float(value) if isinstance(value, (int, float)) else None


def run_points(verdicts: dict[str, Any], metric_fn) -> list[dict[str, Any]]:
    points = []
    for result in verdicts.get("runs", []):
        value = metric_fn(result)
        points.append({
            "profile": result.get("profile"),
            "backend": result.get("backend"),
            "seed": result.get("seed"),
            "status": result.get("status"),
            "verdict": result.get("verdict"),
            "run_id": result.get("run_id"),
            "value": value,
        })
    return points


def grouped_scatter_svg(
    verdicts: dict[str, Any],
    title: str,
    subtitle: str,
    value_fn,
    y_label: str,
    scale: float = 1.0,
    log_y: bool = False,
    reference_line: tuple[float, str] | None = None,
) -> str:
    points = run_points(verdicts, value_fn)
    profiles = list(verdicts.get("aggregates", {}).keys())
    width, height = 980, 480
    left, right, top, bottom = 78, 950, 78, 390
    svg = canvas(title, subtitle, width, height)
    values = [p["value"] / scale for p in points if p["value"] is not None]
    if log_y:
        finite = [max(v, 1e-6) for v in values]
        lo = 10 ** math.floor(math.log10(min(finite))) if finite else 0.001
        hi = 10 ** math.ceil(math.log10(max(finite))) if finite else 10.0
        if hi <= lo:
            hi = lo * 10
        def ypos(v: float) -> float:
            vv = max(v, lo)
            return bottom - (math.log10(vv) - math.log10(lo)) / (math.log10(hi) - math.log10(lo)) * (bottom - top)
        ticks = []
        exp = int(round(math.log10(lo)))
        while 10 ** exp <= hi + 1e-15:
            if 10 ** exp >= lo:
                ticks.append(10 ** exp)
            exp += 1
    else:
        max_v = max(values + ([reference_line[0]] if reference_line else [0.0])) if values else 1.0
        hi = max(max_v * 1.15, 1e-9)
        lo = 0.0
        def ypos(v: float) -> float:
            return bottom - (max(v, 0.0) - lo) / (hi - lo) * (bottom - top)
        ticks = [hi * i / 4 for i in range(5)]
    for tick in ticks:
        yy = ypos(tick)
        svg.append(f'<line x1="{left}" y1="{yy:.1f}" x2="{right}" y2="{yy:.1f}" stroke="#e6e6e6"/>')
        label = f"{tick:.3f}" if tick < 10 else f"{tick:.1f}"
        svg.append(text(left - 8, yy + 3, label, 9, "end", "#555"))
    if reference_line is not None:
        yy = ypos(reference_line[0])
        svg.append(f'<line x1="{left}" y1="{yy:.1f}" x2="{right}" y2="{yy:.1f}" stroke="#888" stroke-dasharray="5,4"/>')
        svg.append(text(right - 4, yy - 4, reference_line[1], 9, "end", "#555"))
    svg.append(f'<line x1="{left}" y1="{top}" x2="{left}" y2="{bottom}" stroke="#333"/>')
    svg.append(f'<line x1="{left}" y1="{bottom}" x2="{right}" y2="{bottom}" stroke="#333"/>')
    svg.append(text(18, (top + bottom) / 2, y_label, 10, "middle", "#333"))
    svg[-1] = svg[-1].replace('x="18.0" y=', 'x="18.0" y=')  # keep deterministic
    # Rotated y label is easier to read.
    svg[-1] = (
        f'<text x="18" y="{(top + bottom) / 2:.1f}" font-family="sans-serif" font-size="10" '
        f'fill="#333" text-anchor="middle" transform="rotate(-90 18 {(top + bottom) / 2:.1f})">{esc(y_label)}</text>'
    )
    group_width = (right - left) / max(len(profiles), 1)
    seed_values = sorted({p["seed"] for p in points})
    offsets = [-10, 0, 10]
    for gi, profile in enumerate(profiles):
        gx = left + gi * group_width
        svg.append(f'<line x1="{gx:.1f}" y1="{top}" x2="{gx:.1f}" y2="{bottom}" stroke="#f2f2f2"/>')
        svg.append(text(gx + group_width / 2, bottom + 22, profile, 10, "middle", "#222"))
        for bi, backend in enumerate(BACKENDS):
            bx = gx + group_width * (bi + 1) / (len(BACKENDS) + 1)
            bp = [p for p in points if p["profile"] == profile and p["backend"] == backend]
            for si, seed in enumerate(seed_values):
                matches = [p for p in bp if p["seed"] == seed]
                if not matches:
                    continue
                point = matches[0]
                x = bx + offsets[(si + bi) % len(offsets)] * 0.55
                if point["value"] is None or point["status"] != "COMPLETE":
                    svg.append(marker(x, bottom - 8, backend, 3.5))
                    svg.append(text(x, bottom - 15, "N/A", 8, "middle", COLORS[backend]))
                    continue
                yy = ypos(point["value"] / scale)
                svg.append(marker(x, yy, backend, 4.2))
                if point.get("verdict") != "PASS":
                    svg.append(text(x, yy - 8, str(point.get("verdict")), 7, "middle", COLORS[backend]))
    # Legend.
    lx = left
    ly = 66
    for backend in BACKENDS:
        svg.append(marker(lx, ly, backend, 4))
        svg.append(text(lx + 10, ly + 3, backend, 10))
        lx += 95
    svg.append(text(right, ly + 3, "each symbol = one independent seed run", 9, "end", "#666"))
    svg.append(text(24, height - 12,
                    "Source: benchmarks/evidence/m0.1c-matched-pilots; no averaging of percentiles; failed/invalid points annotated.",
                    9, "start", "#666"))
    svg.append("</svg>")
    return "\n".join(svg)


def density_scaling_svg(verdicts: dict[str, Any]) -> str:
    runs = [
        r for r in verdicts.get("runs", [])
        if r.get("profile") in ("density-1000", "density-4096")
    ]
    width, height = 960, 560
    left, right = 82, 930
    svg = canvas(
        "Density resource scaling: broker RSS and FDs vs retained sessions",
        "Profile density-1000 (1,000 sessions) → density-4096 (4,096 sessions); each point is one run; active trace identical",
        width, height,
    )
    panels = [
        (70, 280, "broker_rss_max_bytes", "Broker RSS max (MiB)", 1048576.0),
        (330, 520, "fd_max", "Broker FDs max", 1.0),
    ]
    for top, bottom, key, label, scale in panels:
        values = []
        for run in runs:
            value = run_resource(run, "broker", key)
            if value is not None:
                values.append((run["total_sessions"], run, value / scale))
        max_v = max([v for _, _, v in values] + [1.0]) * 1.18
        def xpos(sessions: float) -> float:
            # Log2-friendly but linear 0..5000 is clearer for two levels.
            return left + sessions / 5000.0 * (right - left)
        def ypos(value: float) -> float:
            return bottom - value / max_v * (bottom - top)
        svg.append(text(left, top - 10, label, 11, "start", "#333", "bold"))
        for i in range(5):
            tick = max_v * i / 4
            yy = ypos(tick)
            svg.append(f'<line x1="{left}" y1="{yy:.1f}" x2="{right}" y2="{yy:.1f}" stroke="#eaeaea"/>')
            svg.append(text(left - 8, yy + 3, f"{tick:.1f}", 9, "end", "#555"))
        svg.append(f'<line x1="{left}" y1="{top}" x2="{left}" y2="{bottom}" stroke="#333"/>')
        svg.append(f'<line x1="{left}" y1="{bottom}" x2="{right}" y2="{bottom}" stroke="#333"/>')
        for sessions in (1000, 4096):
            xx = xpos(sessions)
            svg.append(f'<line x1="{xx:.1f}" y1="{top}" x2="{xx:.1f}" y2="{bottom}" stroke="#f3f3f3" stroke-dasharray="3,3"/>')
            svg.append(text(xx, bottom + 18, f"{sessions:,} sessions", 9, "middle"))
        for sessions, run, value in values:
            xx = xpos(sessions)
            yy = ypos(value)
            seed = run.get("seed", 0)
            offset = (-12, 0, 12)[int(seed) % 3]
            backend = run["backend"]
            svg.append(marker(xx + offset, yy, backend, 4.5))
            svg.append(text(xx + offset, yy - 8, f"s{seed}", 8, "middle", COLORS[backend]))
    lx = left
    for backend in BACKENDS:
        svg.append(marker(lx, 535, backend, 4))
        svg.append(text(lx + 10, 538, backend, 10))
        lx += 95
    svg.append(text(24, height - 8,
                    "Source: runs/<id>/result.json resources_measurement_window or whole-run fallback; UNKNOWN NIC attribution not plotted.",
                    9, "start", "#666"))
    svg.append("</svg>")
    return "\n".join(svg)


def client_headroom_svg(verdicts: dict[str, Any]) -> str:
    points = []
    for result in verdicts.get("runs", []):
        gen = run_resource(result, "generator", "cpu_percent_mean")
        recv = run_resource(result, "receiver", "cpu_percent_mean")
        points.append((result, gen, recv))
    profiles = list(verdicts.get("aggregates", {}).keys())
    width, height = 980, 480
    left, right, top, bottom = 78, 950, 78, 390
    svg = canvas(
        "Generator and receiver headroom (% of one logical core)",
        "Circles = generator mean CPU; triangles = receiver mean CPU; 60% reference line; each symbol = one run",
        width, height,
    )
    max_v = max([v for _, g, r in points for v in (g, r) if v is not None] + [60.0]) * 1.15
    def ypos(value: float) -> float:
        return bottom - min(max(value, 0.0), max_v) / max_v * (bottom - top)
    for i in range(5):
        tick = max_v * i / 4
        yy = ypos(tick)
        svg.append(f'<line x1="{left}" y1="{yy:.1f}" x2="{right}" y2="{yy:.1f}" stroke="#eaeaea"/>')
        svg.append(text(left - 8, yy + 3, f"{tick:.1f}%", 9, "end", "#555"))
    yy = ypos(60.0)
    svg.append(f'<line x1="{left}" y1="{yy:.1f}" x2="{right}" y2="{yy:.1f}" stroke="#555" stroke-dasharray="5,4"/>')
    svg.append(text(right - 4, yy - 4, "60% headroom target", 9, "end", "#555"))
    svg.append(f'<line x1="{left}" y1="{top}" x2="{left}" y2="{bottom}" stroke="#333"/>')
    svg.append(f'<line x1="{left}" y1="{bottom}" x2="{right}" y2="{bottom}" stroke="#333"/>')
    group_width = (right - left) / max(len(profiles), 1)
    for gi, profile in enumerate(profiles):
        gx = left + gi * group_width
        svg.append(text(gx + group_width / 2, bottom + 22, profile, 10, "middle"))
        for bi, backend in enumerate(BACKENDS):
            bx = gx + group_width * (bi + 1) / (len(BACKENDS) + 1)
            rows = [item for item in points if item[0]["profile"] == profile
                    and item[0]["backend"] == backend]
            for idx, (result, gen, recv) in enumerate(rows):
                seed_offset = (-9, 0, 9)[int(result.get("seed", 0)) % 3]
                if gen is not None:
                    x = bx + seed_offset + bi * 12 - 12
                    svg.append(f'<circle cx="{x:.1f}" cy="{ypos(gen):.1f}" r="3.5" fill="{COLORS[backend]}"/>')
                if recv is not None:
                    x = bx + seed_offset + bi * 12 - 12
                    yv = ypos(recv)
                    svg.append(
                        f'<polygon points="{x:.1f},{yv - 4:.1f} {x - 4:.1f},{yv + 4:.1f} '
                        f'{x + 4:.1f},{yv + 4:.1f}" fill="none" stroke="{COLORS[backend]}" stroke-width="1.5"/>'
                    )
    lx = left
    for backend in BACKENDS:
        svg.append(marker(lx, 66, backend, 4))
        svg.append(text(lx + 10, 69, backend, 10))
        lx += 90
    svg.append(text(24, height - 12,
                    "Source: per-run process /proc CPU samples in measurement window (or whole-run fallback); one core = 100%.",
                    9, "start", "#666"))
    svg.append("</svg>")
    return "\n".join(svg)


def render(output: Path, verdicts: dict[str, Any]) -> None:
    graphs = output / "graphs"
    graphs.mkdir(parents=True, exist_ok=True)
    files = {
        "delivery_p99.svg": grouped_scatter_svg(
            verdicts,
            "Per-run delivery latency p99 (tr − t2)",
            "Full payload receipt after logical send; nearest-rank per run; log scale milliseconds; lower is better; semantics differ by broker",
            lambda r: run_metric(r, "tr_minus_t2_ns"),
            "delivery p99 (ms, log)",
            scale=1e6,
            log_y=True,
        ),
        "publication_outcome_p99.svg": grouped_scatter_svg(
            verdicts,
            "Per-run publication outcome p99 (ta − t2)",
            "Rovqet = server ADMITTED; NATS/Mosquitto QoS0 = local PublishedUnconfirmed client completion; NOT broker ACK comparable",
            lambda r: run_metric(r, "ta_minus_t2_ns"),
            "outcome p99 (ms, log)",
            scale=1e6,
            log_y=True,
        ),
        "broker_rss.svg": grouped_scatter_svg(
            verdicts,
            "Per-run broker RSS max",
            "Measurement-window max (whole-run fallback annotated by source); one point per run; lower is better",
            lambda r: run_resource(r, "broker", "rss_max_bytes"),
            "broker RSS max (MiB)",
            scale=1048576.0,
            log_y=False,
        ),
        "broker_cpu.svg": grouped_scatter_svg(
            verdicts,
            "Per-run broker CPU mean",
            "Measurement-window mean percent of one logical core; host has 8 logical CPUs",
            lambda r: run_resource(r, "broker", "cpu_percent_mean"),
            "broker CPU mean (% one core)",
            scale=1.0,
            log_y=False,
        ),
        "client_headroom.svg": client_headroom_svg(verdicts),
        "density_scaling.svg": density_scaling_svg(verdicts),
    }
    for name, content in files.items():
        (graphs / name).write_text(content + "\n", encoding="utf-8")
