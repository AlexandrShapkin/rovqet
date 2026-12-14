#!/usr/bin/env python3
"""Deterministic snapshot-install kill points against the fresh Q2 backend.

A real lagging follower is stopped, the leader commits enough entries to publish a
snapshot and purge the covered log, and the follower is restarted with a store barrier
armed at `install_before_commit` or `install_after_commit`. The parent kills it at the
reached marker, restarts it without the barrier, and checks the full installed LogId,
membership, image provenance, persisted message identities, group cursor/ACK outcomes,
and retention across the actual purge.

This is a live process test. It is not power-loss evidence and does not claim that a
SIGKILL on intact disk is a torn-write test.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import q1_oracle as oracle  # noqa: E402
import test_q2_publish as harness  # noqa: E402
from test_q2_raft import inspect_raft_log  # noqa: E402

ROOT = harness.ROOT
EVIDENCE = Path(
    os.environ.get(
        "Q2_SNAPSHOT_KILL_EVIDENCE_DIR",
        ROOT / "benchmarks/evidence/q2-incremental-persistence/rev4/q2-snapshot-kill",
    )
)
Q2_CONSUMER = ROOT / "target/debug/examples/q2_consumer"
GROUP = 77
PRODUCER = 301


def fetch(port: int, group: int = GROUP, generation: int = 0) -> dict:
    result = subprocess.run(
        [str(Q2_CONSUMER), "fetch", str(group), str(generation)],
        env=dict(os.environ, ROVQET_ADDR=f"127.0.0.1:{port}"),
        capture_output=True,
        text=True,
        timeout=30,
    )
    lines = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    assert result.returncode == 0 and lines, (result.stdout, result.stderr)
    return lines[-1]


def ack(port: int, token: dict) -> dict:
    result = subprocess.run(
        [
            str(Q2_CONSUMER),
            "ack",
            str(token["group_id"]),
            str(token["generation"]),
            str(token["lease_id"]),
            str(token["metadata_epoch"]),
            str(token["incarnation"]),
            str(token["offset"]),
            str(token["attempt"]),
            str(token["message_id"]),
            "snapshot-kill",
        ],
        env=dict(os.environ, ROVQET_ADDR=f"127.0.0.1:{port}"),
        capture_output=True,
        text=True,
        timeout=30,
    )
    lines = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    assert result.returncode == 0 and lines, (result.stdout, result.stderr)
    return lines[-1]


def wait_marker(directory: Path, stage: str, node=None, timeout: float = 45.0) -> None:
    marker = directory / f"reached-{stage}"
    deadline = time.monotonic() + timeout
    while not marker.exists():
        if node is not None:
            assert node.process is not None and node.process.poll() is None, (
                f"node 3 exited before barrier {stage}",
                node.lines[-20:],
            )
        assert time.monotonic() < deadline, (
            f"barrier {stage} not reached",
            sorted(str(path.name) for path in directory.iterdir()),
            (node.lines[-20:] if node is not None else None),
        )
        time.sleep(0.02)


def wait_applied(campaign: harness.Campaign, node: int, messages: int,
                 timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = campaign.nodes[node].read_state()
        if state is not None and len(state.get("messages", [])) == messages:
            return
        time.sleep(0.05)
    raise AssertionError(
        "follower did not reach the leader's applied message count",
        node,
        messages,
        campaign.nodes[node].read_state(),
        campaign.nodes[node].lines[-30:],
    )


def provenance(directory: Path) -> dict:
    connection = sqlite3.connect(f"file:{directory / 'state/state.db'}?mode=ro", uri=True)
    try:
        row = connection.execute(
            "SELECT document, image FROM provenance WHERE id = 1"
        ).fetchone()
        assert row is not None, "install provenance is missing"
        document, image = bytes(row[0]), bytes(row[1])
        record = json.loads(document)
        assert record["image_size"] == len(image)
        assert record["image_sha256"] == list(hashlib.sha256(image).digest())
        return record
    finally:
        connection.close()


def run_stage(journal: oracle.Journal, stage: str, *, drop_pending: bool = False) -> str:
    directory = Path(tempfile.mkdtemp(prefix=f"rovqet-q2-snapshot-{stage}-"))
    try:
        return run_stage_in(journal, stage, directory, drop_pending=drop_pending)
    finally:
        if not os.environ.get("Q2_SNAPSHOT_KILL_KEEP"):
            import shutil

            shutil.rmtree(directory, ignore_errors=True)


def run_stage_in(
    journal: oracle.Journal, stage: str, directory: Path, *, drop_pending: bool = False
) -> str:
    if True:
        (directory / "q2").mkdir()
        barrier_dir = directory / "barrier"
        barrier_dir.mkdir()
        os.environ["ROVQET_Q2_STORE_BARRIER_DIR"] = str(barrier_dir)
        os.environ["ROVQET_Q2_STORE_BARRIER_NODE"] = "3"
        campaign = harness.Campaign(journal, directory / "q2")
        campaign.start([1, 2, 3], bootstrap_only_node=1)
        port = campaign.nodes[1].client_port
        try:
            for sequence in range(1):
                observed = campaign.publish_until_certain(
                    PRODUCER, 0, sequence, 900 + sequence, f"snapshot-{sequence}"
                )
                assert observed.get("outcome") == "committed_quorum", observed
            batch = fetch(port)
            assert batch.get("outcome") == "batch" and len(batch["messages"]) == 1, batch
            campaign.await_message(0, 900, timeout=45)
            first = batch["messages"][0]
            ack_result = ack(port, first)
            assert ack_result.get("outcome") == "ack_committed", ack_result
            baseline = campaign.nodes[3].read_state()
            assert baseline is not None and len(baseline["messages"]) == 1, baseline
            baseline_messages = baseline["messages"]
            baseline_groups = campaign.nodes[3].read_full_state()["partitions"][
                harness.PARTITION_KEY
            ]["groups"]
            assert baseline_groups[str(GROUP)]["cursor"] == 1, baseline_groups

            campaign.nodes[3].stop()
            leader = campaign.observe_leader()
            leader_dir = campaign.nodes[leader].directory
            log_path = leader_dir / "raft" / "raft-log.bin"
            purged_path = leader_dir / "raft" / "purged.json"
            snapshot_path = leader_dir / "state" / "snapshot.json"
            compacted = None
            for sequence in range(1, 40):
                observed = campaign.publish_until_certain(
                    PRODUCER, 0, sequence, 900 + sequence, f"snapshot-{sequence}"
                )
                assert observed.get("outcome") == "committed_quorum", observed
                info = inspect_raft_log(log_path)
                if (
                    snapshot_path.exists()
                    and purged_path.exists()
                    and info["first_index"] is not None
                    and info["first_index"] > baseline["applied_index"] + 1
                ):
                    compacted = info
                    break
            if compacted is None:
                deadline = time.monotonic() + 20.0
                while time.monotonic() < deadline:
                    leader = campaign.observe_leader()
                    leader_dir = campaign.nodes[leader].directory
                    log_path = leader_dir / "raft" / "raft-log.bin"
                    purged_path = leader_dir / "raft" / "purged.json"
                    snapshot_path = leader_dir / "state" / "snapshot.json"
                    info = inspect_raft_log(log_path)
                    if (
                        snapshot_path.exists()
                        and purged_path.exists()
                        and info["first_index"] is not None
                        and info["first_index"] > baseline["applied_index"] + 1
                    ):
                        compacted = info
                        break
                    time.sleep(0.25)
            assert compacted is not None, (
                "leader never published a snapshot and purged past the follower",
                inspect_raft_log(log_path),
                purged_path.exists(),
                snapshot_path.exists(),
            )
            leader_state = campaign.nodes[leader].read_state()
            leader_full = campaign.nodes[leader].read_full_state()
            leader_groups = leader_full["partitions"][harness.PARTITION_KEY]["groups"]
            journal.append(
                "snapshot_compacted",
                stage=stage,
                leader=leader,
                baseline_index=baseline["applied_index"],
                leader_applied=leader_state["applied_index"],
                leader_messages=len(leader_state["messages"]),
                log_first_index=compacted["first_index"],
                purge_file=str(purged_path),
            )

            (barrier_dir / "stage").write_text(f"{stage}\n", encoding="utf-8")
            campaign.nodes[3].start(bootstrap=False)
            wait_marker(barrier_dir, stage, campaign.nodes[3])
            barrier_seen = time.monotonic()
            campaign.nodes[3].kill()
            (barrier_dir / "stage").unlink(missing_ok=True)
            journal.append("snapshot_barrier_killed", stage=stage, node=3)

            if drop_pending:
                # Simulate the residual OpenRaft window where the durable purge is
                # written before the state-machine receives/persists the image.
                for name in ("install-pending.image", "install-pending.meta.json"):
                    (campaign.nodes[3].directory / "state" / name).unlink(
                        missing_ok=True
                    )
                campaign.nodes[3].start(bootstrap=False)
                campaign.nodes[3].wait_ready()
                deadline = time.monotonic() + 20.0
                while time.monotonic() < deadline:
                    if any("Q2 route unavailable" in line for line in campaign.nodes[3].lines):
                        break
                    time.sleep(0.02)
                assert any(
                    "Q2 route unavailable" in line for line in campaign.nodes[3].lines
                ), campaign.nodes[3].lines[-20:]
                assert not any(
                    "Q2 route: topic=" in line for line in campaign.nodes[3].lines
                ), campaign.nodes[3].lines[-20:]
                assert not any(
                    "Q2 authority:" in line for line in campaign.nodes[3].lines
                ), campaign.nodes[3].lines[-20:]
                journal.append(
                    "no_pending_fail_closed",
                    stage=stage,
                    lines=campaign.nodes[3].lines[-20:],
                )
                return (
                    f"{stage} with no pending image: Q2 route failed closed before "
                    "consensus; no Q2 authority"
                )

            recovery_start = time.monotonic()
            campaign.nodes[3].start(bootstrap=False)
            campaign.nodes[3].wait_ready()
            wait_applied(campaign, 3, len(leader_state["messages"]))
            recovery_seconds = time.monotonic() - recovery_start
            recovered = campaign.nodes[3].read_state()
            recovered_state = campaign.nodes[3].read_full_state()
            recovered_full = recovered_state["partitions"][harness.PARTITION_KEY]
            assert recovered["messages"] == leader_state["messages"], (
                recovered["messages"],
                leader_state["messages"],
            )
            assert recovered_full["groups"] == leader_groups, (
                recovered_full["groups"],
                leader_groups,
            )
            assert recovered["messages"][: len(baseline_messages)] == baseline_messages, (
                "baseline retained identities changed across the purge"
            )

            follower_meta = json.loads(
                (campaign.nodes[3].directory / "state" / "snapshot-meta.json").read_text()
            )
            leader_meta = json.loads(
                (leader_dir / "state" / "snapshot-meta.json").read_text()
            )
            assert follower_meta["last_log_id"] == leader_meta["last_log_id"], (
                follower_meta,
                leader_meta,
            )
            assert follower_meta["last_membership"] == leader_meta["last_membership"], (
                follower_meta,
                leader_meta,
            )
            provenance_record = provenance(campaign.nodes[3].directory)
            image_bytes = (campaign.nodes[3].directory / "state" / "snapshot.json").read_bytes()
            assert provenance_record["image_sha256"] == list(
                hashlib.sha256(image_bytes).digest()
            ), "installed image does not match its committed provenance"
            assert provenance_record["target"] == follower_meta["last_log_id"], (
                provenance_record,
                follower_meta,
            )
            assert recovered_state["last_applied"] == leader_full["last_applied"], (
                recovered_state["last_applied"],
                leader_full["last_applied"],
            )
            journal.append(
                "snapshot_install_recovered",
                stage=stage,
                follower_meta=follower_meta,
                leader_meta=leader_meta,
                provenance=provenance_record,
                count=recovered["count"],
                group_cursor=recovered_full["groups"][str(GROUP)]["cursor"],
                baseline_messages=len(baseline_messages),
                retained_messages=len(recovered_full["messages"]),
                log_first_index=compacted["first_index"],
                recovery_seconds=recovery_seconds,
                barrier_to_recovery_seconds=time.monotonic() - barrier_seen,
            )

            # Repeat the restart from the recovered directory. The target image,
            # membership and cursor must survive a second independent restart.
            campaign.nodes[3].stop()
            campaign.nodes[3].start(bootstrap=False)
            campaign.nodes[3].wait_ready()
            wait_applied(campaign, 3, len(leader_state["messages"]))
            repeated = campaign.nodes[3].read_full_state()
            assert repeated["last_applied"] == recovered_state["last_applied"], (
                repeated["last_applied"],
                recovered_state["last_applied"],
            )
            assert repeated["partitions"][harness.PARTITION_KEY]["groups"] == leader_groups
            journal.append(
                "snapshot_restart_repeated",
                stage=stage,
                last_applied=repeated["last_applied"],
                group_cursor=repeated["partitions"][harness.PARTITION_KEY]["groups"][
                    str(GROUP)
                ]["cursor"],
            )
            return (
                f"{stage}: killed at install barrier; follower recovered the full "
                f"LogId/membership/image, {recovered['count']} messages, cursor "
                f"{recovered_full['groups'][str(GROUP)]['cursor']}, purge "
                f"{compacted['first_index']}"
            )
        finally:
            for node in campaign.nodes.values():
                if node.process is not None and node.process.poll() is None:
                    node.kill()
            os.environ.pop("ROVQET_Q2_STORE_BARRIER_DIR", None)
            os.environ.pop("ROVQET_Q2_STORE_BARRIER_NODE", None)


def main() -> int:
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("ROVQET_Q2_STATE_BACKEND", "fresh-sqlite")
    journal = oracle.Journal(EVIDENCE / "snapshot-kill.jsonl", "q2-snapshot-kill")
    failure = None
    try:
        print("PASS " + run_stage(journal, "install_before_commit"), flush=True)
        print("PASS " + run_stage(journal, "install_after_commit"), flush=True)
        print(
            "PASS "
            + run_stage(journal, "install_before_commit", drop_pending=True),
            flush=True,
        )
    except Exception as error:
        import traceback

        failure = traceback.format_exc()
        journal.append("snapshot_kill_failure", detail=failure)
        print(f"FAIL: {error}", file=sys.stderr)
    finally:
        journal.conclusion(oracle.FAIL if failure else oracle.PASS, failure)
        journal.close()
    return 1 if failure else 0


if __name__ == "__main__":
    sys.exit(main())
