#!/usr/bin/env python3
"""Dependency-free SVG graphs for M0.1d transport evidence.

Every plotted point is a per-run raw nearest-rank value; no percentiles are
pooled or averaged. Datagram coverage is shown separately and labelled
unreliable.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

COLORS = {
    "tcp_tls13": "#1f77b4",
    "quic_stream": "#d62728",
    "quic_datagram": "#2ca02c",
}
BG = "#ffffff"
INK = "#111111"
GRID = "#d0d0d0"


def _esc(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def bar_chart(
    path: Path,
    title: str,
    ylabel: str,
    entries: list[dict[str, Any]],
    note: str = "",
) -> None:
    if not entries:
        path.write_text(
            f"<svg xmlns='http://www.w3.org/2000/svg' width='400' height='80'>"
            f"<text x='10' y='30'>{_esc(title)}: no data</text></svg>\n",
            encoding="utf-8",
        )
        return
    values = [float(e["value"]) for e in entries if e["value"] is not None]
    max_val = max(values) if values else 1.0
    if max_val <= 0:
        max_val = 1.0
    groups: dict[str, list[dict[str, Any]]] = {}
    for entry in entries:
        groups.setdefault(entry["group"], []).append(entry)
    group_width = 150
    left = 80
    top = 70
    plot_h = 260
    width = max(600, left + group_width * len(groups) + 40)
    height = top + plot_h + 120
    parts = [
        f"<svg xmlns='http://www.w3.org/2000/svg' width='{width}' height='{height}' "
        f"viewBox='0 0 {width} {height}' role='img' aria-label='{_esc(title)}'>",
        f"<rect width='{width}' height='{height}' fill='{BG}'/>",
        f"<text x='{left}' y='28' font-family='sans-serif' font-size='18' font-weight='bold' fill='{INK}'>{_esc(title)}</text>",
    ]
    if note:
        parts.append(
            f"<text x='{left}' y='48' font-family='sans-serif' font-size='11' fill='{INK}'>{_esc(note)}</text>"
        )
    # Y grid and ticks
    for t in range(6):
        frac = t / 5
        y = top + plot_h - frac * plot_h
        val = max_val * frac
        parts.append(
            f"<line x1='{left}' y1='{y:.1f}' x2='{width - 20}' y2='{y:.1f}' stroke='{GRID}' stroke-width='1'/>"
        )
        parts.append(
            f"<text x='{left - 8}' y='{y + 4:.1f}' text-anchor='end' font-family='sans-serif' "
            f"font-size='10' fill='{INK}'>{val:.3g}</text>"
        )
    parts.append(
        f"<text x='14' y='{top + plot_h / 2:.1f}' transform='rotate(-90 14 {top + plot_h / 2:.1f})' "
        f"text-anchor='middle' font-family='sans-serif' font-size='12' fill='{INK}'>{_esc(ylabel)}</text>"
    )
    parts.append(
        f"<line x1='{left}' y1='{top + plot_h}' x2='{width - 20}' y2='{top + plot_h}' stroke='{INK}' stroke-width='1.5'/>"
    )
    x0 = left + 8
    for g_index, (group_name, group_entries) in enumerate(groups.items()):
        gx = x0 + g_index * group_width
        parts.append(
            f"<text x='{gx + group_width / 2}' y='{top + plot_h + 18}' text-anchor='middle' "
            f"font-family='sans-serif' font-size='10' fill='{INK}'>{_esc(group_name)}</text>"
        )
        # Order entries by series then block
        series_order = []
        for e in group_entries:
            if e["series"] not in series_order:
                series_order.append(e["series"])
        slot_w = (group_width - 16) / max(1, len(group_entries))
        for i, entry in enumerate(
            sorted(group_entries, key=lambda e: (series_order.index(e["series"]), e["block"]))
        ):
            value = entry["value"]
            if value is None:
                continue
            v = float(value)
            h = 0.0 if max_val == 0 else max(0.0, min(1.0, v / max_val)) * plot_h
            bx = gx + 8 + i * slot_w
            by = top + plot_h - h
            color = COLORS.get(entry["series"], "#444444")
            parts.append(
                f"<rect x='{bx:.1f}' y='{by:.1f}' width='{max(2.0, slot_w - 2):.1f}' height='{h:.1f}' "
                f"fill='{color}'><title>{_esc(entry['series'])} b{entry['block']}: {value}</title></rect>"
            )
            label = f"b{entry['block']}"
            parts.append(
                f"<text x='{bx + slot_w / 2:.1f}' y='{top + plot_h + 32}' text-anchor='middle' "
                f"font-family='sans-serif' font-size='7' fill='{INK}'>{label}</text>"
            )
    # Legend
    lx = left
    ly = height - 42
    for series, color in COLORS.items():
        if any(e["series"] == series for e in entries):
            parts.append(f"<rect x='{lx}' y='{ly}' width='14' height='14' fill='{color}'/>")
            parts.append(
                f"<text x='{lx + 20}' y='{ly + 11}' font-family='sans-serif' font-size='11' fill='{INK}'>{_esc(series)}</text>"
            )
            lx += 150
    parts.append("</svg>\n")
    path.write_text("\n".join(parts), encoding="utf-8")


def _blocks(summary: dict[str, Any], profile: str, transport: str) -> list[dict[str, Any]]:
    return (
        summary.get("profiles", {})
        .get(profile, {})
        .get("transports", {})
        .get(transport, {})
        .get("blocks", [])
    )


def write_all_graphs(evidence_dir: Path, summary: dict[str, Any], graphs_dir: Path) -> None:
    graphs_dir.mkdir(parents=True, exist_ok=True)
    reliable_profiles = [
        p for p, data in summary["profiles"].items()
        if "tcp_tls13" in data["transports"] or "quic_stream" in data["transports"]
    ]
    # 1. E2E p99 per block
    entries = []
    for profile in reliable_profiles:
        for transport in ("tcp_tls13", "quic_stream"):
            for block in _blocks(summary, profile, transport):
                timing = block.get("timing") or {}
                e2e = timing.get("e2e_send_completion_to_complete_receipt") or {}
                entries.append({
                    "group": profile, "series": transport, "block": block["block"],
                    "value": e2e.get("p99"),
                })
    bar_chart(
        graphs_dir / "e2e_p99_blocks.svg",
        "M0.1d signed E2E p99 (send completion -> complete payload receipt) by blocks",
        "ns (nearest-rank per run)",
        entries,
        "All plotted points are per-run raw values; no percentile pooling. Negative observations retained.",
    )
    # 2. E2E p99.9
    entries = []
    for profile in reliable_profiles:
        for transport in ("tcp_tls13", "quic_stream"):
            for block in _blocks(summary, profile, transport):
                timing = block.get("timing") or {}
                e2e = timing.get("e2e_send_completion_to_complete_receipt") or {}
                entries.append({
                    "group": profile, "series": transport, "block": block["block"],
                    "value": e2e.get("p99_9"),
                })
    bar_chart(
        graphs_dir / "e2e_p99_9_blocks.svg",
        "M0.1d signed E2E p99.9 by blocks",
        "ns (nearest-rank per run)",
        entries,
        "Raw per-run blocks only.",
    )
    # 3. Loss curve p99
    entries = []
    for profile in ("loss-0", "loss-0.1", "loss-1", "loss-3"):
        for transport in ("tcp_tls13", "quic_stream"):
            for block in _blocks(summary, profile, transport):
                timing = block.get("timing") or {}
                e2e = timing.get("e2e_send_completion_to_complete_receipt") or {}
                entries.append({
                    "group": profile, "series": transport, "block": block["block"],
                    "value": e2e.get("p99"),
                })
    bar_chart(
        graphs_dir / "loss_e2e_p99_blocks.svg",
        "M0.1d loss profiles: signed E2E p99 (netem in isolated netns)",
        "ns",
        entries,
        "Impairment applied only to isolated loopback qdisc; raw per-run blocks.",
    )
    # 4. Handshake time-to-secure p99
    entries = []
    for profile in ("idle", "sparse-90", "concurrent", "reconnect", "wan-rtt-bw", "ipv6"):
        for transport in ("tcp_tls13", "quic_stream"):
            for block in _blocks(summary, profile, transport):
                sessions = block.get("sessions") or {}
                client = sessions.get("client") or {}
                tts = client.get("time_to_secure") or {}
                entries.append({
                    "group": profile, "series": transport, "block": block["block"],
                    "value": tts.get("p99"),
                })
    bar_chart(
        graphs_dir / "handshake_p99_blocks.svg",
        "M0.1d client time-to-secure p99 (TCP connect+TLS or QUIC handshake)",
        "ns",
        entries,
        "Raw per-run nearest-rank values.",
    )
    # 5. Jitter p99-p50
    entries = []
    for profile in reliable_profiles:
        for transport in ("tcp_tls13", "quic_stream"):
            for block in _blocks(summary, profile, transport):
                timing = block.get("timing") or {}
                e2e = timing.get("e2e_send_completion_to_complete_receipt") or {}
                entries.append({
                    "group": profile, "series": transport, "block": block["block"],
                    "value": e2e.get("jitter_p99_minus_p50"),
                })
    bar_chart(
        graphs_dir / "jitter_p99_minus_p50_blocks.svg",
        "M0.1d E2E tail spread p99 - p50 by blocks",
        "ns",
        entries,
        "Per-run tail-spread metric; negative signed values possible; raw blocks.",
    )
    # 6. Resource CPU per 1k sessions
    entries = []
    for profile in ("idle", "sparse-90", "fanout", "concurrent", "reconnect"):
        for transport in ("tcp_tls13", "quic_stream"):
            for block in _blocks(summary, profile, transport):
                agg = (block.get("resources") or {}).get("aggregate") or {}
                entries.append({
                    "group": profile, "series": transport, "block": block["block"],
                    "value": agg.get("cpu_ns_per_1k_connections"),
                })
    bar_chart(
        graphs_dir / "cpu_per_1k_sessions.svg",
        "M0.1d process CPU ns per 1k authenticated sessions (includes handshake)",
        "ns CPU / 1k sessions",
        entries,
        "Process user+system CPU ticks from RunEnd; includes handshake/setup work.",
    )
    # 7. Process RSS per connection
    entries = []
    for profile in ("idle", "sparse-90", "fanout", "concurrent", "reconnect"):
        for transport in ("tcp_tls13", "quic_stream"):
            for block in _blocks(summary, profile, transport):
                agg = (block.get("resources") or {}).get("aggregate") or {}
                entries.append({
                    "group": profile, "series": transport, "block": block["block"],
                    "value": agg.get("process_rss_bytes_per_connection"),
                })
    bar_chart(
        graphs_dir / "rss_per_connection.svg",
        "M0.1d aggregate process peak RSS bytes per authenticated session",
        "bytes / session (user process memory)",
        entries,
        "Kernel socket memory is aggregate and AMBIGUOUS per connection; see summary.json.",
    )
    # 8. Datagram coverage separate
    entries = []
    for profile in ("datagram-0", "datagram-loss-1"):
        for block in _blocks(summary, profile, "quic_datagram"):
            counts = block.get("counts") or {}
            entries.append({
                "group": profile, "series": "quic_datagram", "block": block["block"],
                "value": counts.get("observed_coverage"),
            })
    bar_chart(
        graphs_dir / "datagram_observed_coverage.svg",
        "M0.1d QUIC unreliable DATAGRAM observed coverage (SEPARATE series)",
        "observed complete pairs / potential pairs",
        entries,
        "Unreliable: missing datagrams are unobserved, never reliable delivery; publication outcome explicit UNKNOWN.",
    )


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("evidence_dir")
    args = parser.parse_args()
    ev = Path(args.evidence_dir)
    summary = json.loads((ev / "summary.json").read_text(encoding="utf-8"))
    write_all_graphs(ev, summary, ev / "graphs")
