#!/usr/bin/env python3
"""Run the unmodified C-07 fault gate against the fresh SQLite state backend.

The retained C-07 capture provenance pins the exact bytes of
``scripts/test_cluster_fault_gate.py``. That file is therefore not modified. This
wrapper reuses it verbatim and only replaces the two read-only state observers that
would otherwise parse the legacy ``state.json`` document. The broker is selected by
``ROVQET_Q2_STATE_BACKEND=fresh-sqlite`` through the C-04 launch helper.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import test_cluster_fault_gate as gate  # noqa: E402


def _state(campaign, number: int) -> dict:
    state = campaign.nodes[number].read_full_state()
    if state is None:
        raise AssertionError(f"voter {number} has no readable applied state")
    return state


def group_cursor(campaign, group: int) -> dict[int, object]:
    cursors = {}
    for number in campaign.live():
        state = _state(campaign, number)
        groups = state["partitions"][gate.PARTITION_KEY].get("groups", {})
        cursors[number] = groups.get(str(group), {}).get("cursor")
    return cursors


def group_progress(campaign, group: int) -> dict[int, dict]:
    progress = {}
    for number in campaign.live():
        state = _state(campaign, number)
        entry = state["partitions"][gate.PARTITION_KEY].get("groups", {}).get(
            str(group), {}
        )
        progress[number] = {
            "cursor": entry.get("cursor"),
            "outcomes": dict(entry.get("outcomes", {})),
        }
    return progress


gate.group_cursor = group_cursor
gate.group_progress = group_progress

if __name__ == "__main__":
    sys.exit(gate.main())
