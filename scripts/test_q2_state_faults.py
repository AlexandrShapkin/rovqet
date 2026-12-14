#!/usr/bin/env python3
"""Live isolated Q2 state-fault and Q0/Q1-continuity checks.

Two real broker layouts are exercised:

1. a configured Q2 route that is unavailable at startup (fresh backend refusing a
   legacy state directory), and
2. a healthy fresh Q2 group whose next apply transaction fails before/after commit.

After each Q2 fault the same broker must still publish and deliver Q0 and Q1 traffic,
while Q2 returns an explicit error and a FETCH never serves old committed data. The
transaction fault is armed only in the `fault-injection` build; the default build has
no active seam.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import q1_oracle as oracle  # noqa: E402
import q1_smoke  # noqa: E402
import test_q2_publish as harness  # noqa: E402

ROOT = harness.ROOT
EVIDENCE = Path(
    os.environ.get(
        "Q2_STATE_FAULT_EVIDENCE_DIR",
        ROOT / "benchmarks/evidence/q2-incremental-persistence/rev4/q2-state-faults",
    )
)
Q2_CONSUMER = ROOT / "target/debug/examples/q2_consumer"
Q0 = q1_smoke.Q0
READ = q1_smoke.READ
Q1_TOPIC = "durable"
Q1_TENANT, Q1_TOPIC_ID, Q1_PARTITION = 1, 3, 0


def q0_roundtrip(broker: q1_smoke.Broker, label: str) -> str:
    env = broker.environment()
    subscriber = None
    try:
        subscriber = subprocess.Popen(
            [str(Q0), "sub", "demo"],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        ready = subscriber.stdout.readline().strip()
        assert ready.startswith("SUBSCRIBED "), (ready, subscriber.stderr.read())
        published = subprocess.run(
            [str(Q0), "pub", "demo", label],
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert published.returncode == 0 and published.stdout.strip() == "Admitted", (
            published.stdout,
            published.stderr,
        )
        output, error = subscriber.communicate(timeout=15)
        assert subscriber.returncode == 0 and output.strip() == f"demo: {label}", (
            output,
            error,
        )
        return "admitted-and-delivered"
    finally:
        if subscriber is not None and subscriber.poll() is None:
            subscriber.kill()
            subscriber.communicate()


def q1_roundtrip(broker: q1_smoke.Broker, label: str) -> int:
    published = broker.publish(0, message=800, payload=label)
    assert published.returncode == 0, (published.stdout, published.stderr)
    line = published.stdout.strip()
    assert line == "COMMITTED_LOCAL 42 0", line
    read = subprocess.run(
        [
            str(READ),
            Q1_TOPIC,
            str(Q1_TENANT),
            str(Q1_TOPIC_ID),
            str(Q1_PARTITION),
            "42",
            "0",
            "64",
            "65536",
            "0",
        ],
        env=broker.environment(),
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert read.returncode == 0, (read.stdout, read.stderr)
    records = [
        line.split()
        for line in read.stdout.splitlines()
        if line.startswith("READ_RECORD ")
    ]
    assert records, read.stdout
    expected = label.encode()
    assert any(bytes.fromhex(record[4]) == expected for record in records), (
        records,
        expected,
    )
    return 0


def q2_attempt(campaign: harness.Campaign, port: int, producer: int, sequence: int,
               message_id: int, payload: str) -> dict:
    result = subprocess.run(
        campaign._arguments(
            producer, 0, sequence, message_id, payload, harness.INCARNATION,
            harness.OWNER_EPOCH,
        ),
        env=dict(os.environ, ROVQET_ADDR=f"127.0.0.1:{port}"),
        capture_output=True,
        text=True,
        timeout=30,
    )
    lines = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert lines, (result.stdout, result.stderr)
    return lines[-1]


def q2_fetch(port: int, group: int, generation: int = 0) -> dict:
    result = subprocess.run(
        [str(Q2_CONSUMER), "fetch", str(group), str(generation)],
        env=dict(os.environ, ROVQET_ADDR=f"127.0.0.1:{port}"),
        capture_output=True,
        text=True,
        timeout=30,
    )
    lines = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert lines, (result.stdout, result.stderr)
    return lines[-1]


def add_q1_placement(campaign: harness.Campaign) -> None:
    for node in campaign.nodes.values():
        metadata = json.loads(node.metadata.read_text(encoding="utf-8"))
        metadata["topics"].append(
            {"topic_id": Q1_TOPIC_ID, "durable_class": 1, "policy_revision": 1}
        )
        metadata["partitions"].append(
            {
                "tenant_id": Q1_TENANT,
                "topic_id": Q1_TOPIC_ID,
                "partition_id": Q1_PARTITION,
                "owner": 1,
                "ownership_epoch": 7,
                "lease_valid_for_ms": 600_000,
                "desired_replicas": 1,
                "shard_id": 8,
                "required_policy_revision": 1,
            }
        )
        node.metadata.write_text(json.dumps(metadata), encoding="utf-8")


def start_hybrid(campaign: harness.Campaign, *, corrupt_start: bool = False):
    local = campaign.directory / "q1"
    local.mkdir(exist_ok=True)
    add_q1_placement(campaign)
    primary = campaign.nodes[1]
    if corrupt_start:
        primary.directory.mkdir(parents=True, exist_ok=True)
        state = primary.directory / "state"
        state.mkdir(parents=True, exist_ok=True)
        (state / "state.json").write_text(
            '{"version":1,"state":{},"checksum":[]}\n', encoding="utf-8"
        )
    previous = os.environ.get("ROVQET_Q2_STORE_NODE")
    os.environ["ROVQET_Q2_STORE_NODE"] = "1"
    try:
        broker = q1_smoke.Broker(local, extra=primary.arguments(True)[3:])
    finally:
        if previous is None:
            os.environ.pop("ROVQET_Q2_STORE_NODE", None)
        else:
            os.environ["ROVQET_Q2_STORE_NODE"] = previous
    primary.process = broker.process
    primary.lines = broker.lines
    for number in (2, 3):
        campaign.nodes[number].start(bootstrap=False)
    broker.start()
    primary.client_port = int(broker.endpoint.rsplit(":", 1)[1])
    for node in campaign.nodes.values():
        node.wait_ready()
    return broker, primary.client_port


def live_messages(campaign: harness.Campaign) -> dict[int, list[dict]]:
    result = {}
    for number, node in campaign.nodes.items():
        state = node.read_state()
        result[number] = [] if state is None else state["messages"]
    return result


def fault_path(stage: str) -> Path:
    directory = Path(os.environ["ROVQET_Q2_STORE_FAULT_DIR"])
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "fault-1"
    path.write_text(f"{stage}\n", encoding="utf-8")
    return path


def scenario_startup(journal: oracle.Journal) -> str:
    with tempfile.TemporaryDirectory(prefix="rovqet-q2-startup-down-") as temporary:
        directory = Path(temporary)
        (directory / "q2").mkdir()
        campaign = harness.Campaign(journal, directory / "q2")
        broker, port = start_hybrid(campaign, corrupt_start=True)
        try:
            q0 = q0_roundtrip(broker, "q0-after-q2-startup-down")
            q1 = q1_roundtrip(broker, "q1-after-q2-startup-down")
            attempt = q2_attempt(campaign, port, 901, 0, 9101, "q2-startup-down")
            assert attempt.get("outcome") != "committed_quorum", attempt
            assert attempt.get("outcome") in ("unknown", "rejected"), attempt
            assert any(
                marker in str(attempt.get("detail", ""))
                for marker in ("StorageUnavailable", "OutcomeUnknown")
            ), attempt
            fetched = q2_fetch(port, 41)
            assert fetched.get("outcome") == "error", fetched
            assert "StorageUnavailable" in str(fetched.get("detail", "")), fetched
            journal.append(
                "q2_startup_down",
                q0=q0,
                q1=q1,
                q2_publish=attempt,
                q2_fetch=fetched,
                q2_files=sorted(
                    str(path.relative_to(campaign.nodes[1].directory))
                    for path in campaign.nodes[1].directory.rglob("*")
                    if path.is_file()
                ),
            )
            return "Q0/Q1 published and delivered; Q2 refused with explicit errors"
        finally:
            broker.close()
            for node in campaign.nodes.values():
                if node.process is not None and node.process.poll() is None:
                    node.kill()


def scenario_runtime(journal: oracle.Journal, stage: str) -> str:
    with tempfile.TemporaryDirectory(prefix=f"rovqet-q2-runtime-{stage}-") as temporary:
        directory = Path(temporary)
        (directory / "q2").mkdir()
        campaign = harness.Campaign(journal, directory / "q2")
        broker, port = start_hybrid(campaign)
        try:
            for sequence in range(3):
                observed = campaign.publish_until_certain(
                    201, 0, sequence, 700 + sequence, f"baseline-{sequence}"
                )
                assert observed.get("outcome") == "committed_quorum", observed
            baseline = q2_fetch(port, 10)
            assert baseline.get("outcome") == "batch", baseline
            assert len(baseline.get("messages", [])) == 3, baseline
            generation = baseline["generation"]
            before = live_messages(campaign)
            assert all(
                any(message["message_id"] == 700 for message in messages)
                for messages in before.values()
            ), before

            fault_path(stage)
            attempt = q2_attempt(campaign, port, 201, 3, 703, "faulted-3")
            assert attempt.get("outcome") != "committed_quorum", attempt
            assert attempt.get("outcome") in ("unknown", "rejected"), attempt
            assert any(
                marker in str(attempt.get("detail", ""))
                for marker in ("StorageUnavailable", "OutcomeUnknown")
            ), attempt

            stale = q2_fetch(port, 10, generation)
            assert stale.get("outcome") == "error", stale
            assert "StorageUnavailable" in str(stale.get("detail", "")), stale

            q0 = q0_roundtrip(broker, f"q0-after-{stage}")
            q1 = q1_roundtrip(broker, f"q1-after-{stage}")
            after = live_messages(campaign)
            if stage == "apply_before_commit":
                assert not any(
                    message["message_id"] == 703 for message in after[1]
                ), after[1]
            else:
                assert any(
                    any(message["message_id"] == 703 for message in messages)
                    for messages in after.values()
                ), after
            journal.append(
                "q2_runtime_fault",
                stage=stage,
                q0=q0,
                q1=q1,
                q2_publish=attempt,
                q2_fetch=stale,
                before=before,
                after=after,
            )

            broker.stop()
            for number in (2, 3):
                campaign.nodes[number].stop()
            campaign.start([1, 2, 3], bootstrap_only_node=1)
            campaign.await_message(0, 700, timeout=45)
            after_restart = live_messages(campaign)
            if any(
                any(message["message_id"] == 703 for message in messages)
                for messages in after_restart.values()
            ):
                campaign.await_message(3, 703, timeout=45)
            recovered = live_messages(campaign)
            assert all(
                any(message["message_id"] == 700 for message in messages)
                for messages in recovered.values()
            ), recovered
            count_703 = {
                number: sum(
                    message["message_id"] == 703 for message in messages
                )
                for number, messages in recovered.items()
            }
            assert all(value <= 1 for value in count_703.values()), count_703
            if stage == "apply_after_commit":
                assert all(value == 1 for value in count_703.values()), count_703
            else:
                # The failed leader may have lost its local apply while the
                # majority committed the entry. Recovery must converge without a
                # duplicate; absence is acceptable only if no voter retains it.
                if any(value > 0 for value in count_703.values()):
                    assert all(value == 1 for value in count_703.values()), count_703
            journal.append(
                "q2_restart_recovery",
                stage=stage,
                recovered=recovered,
                message_703_count=count_703,
            )
        finally:
            broker.close()
            for node in campaign.nodes.values():
                if node.process is not None and node.process.poll() is None:
                    node.kill()
        return f"{stage}: Q2 uncertain/refused, no stale FETCH, Q0/Q1 continued"


def scenario_kill(journal: oracle.Journal, stage: str) -> str:
    with tempfile.TemporaryDirectory(prefix=f"rovqet-q2-kill-{stage}-") as temporary:
        directory = Path(temporary)
        barrier_dir = directory / "barrier"
        barrier_dir.mkdir()
        previous_dir = os.environ.get("ROVQET_Q2_STORE_BARRIER_DIR")
        previous_node = os.environ.get("ROVQET_Q2_STORE_BARRIER_NODE")
        os.environ["ROVQET_Q2_STORE_BARRIER_DIR"] = str(barrier_dir)
        os.environ["ROVQET_Q2_STORE_BARRIER_NODE"] = "1"
        (directory / "q2").mkdir()
        campaign = harness.Campaign(journal, directory / "q2")
        broker, port = start_hybrid(campaign)
        publisher = None
        try:
            for sequence in range(3):
                observed = campaign.publish_until_certain(
                    202, 0, sequence, 720 + sequence, f"kill-baseline-{sequence}"
                )
                assert observed.get("outcome") == "committed_quorum", observed
            # No GroupClaim is needed for this kill test; the next commit is the
            # armed publication itself.
            (barrier_dir / "stage").write_text(f"{stage}\n", encoding="utf-8")
            publisher = campaign.publish_start(
                202, 0, 3, 723, f"kill-faulted-{stage}"
            )
            marker = barrier_dir / f"reached-{stage}"
            deadline = time.monotonic() + 30.0
            while not marker.exists():
                assert publisher.poll() is None, "publisher exited before the barrier"
                assert time.monotonic() < deadline, (
                    f"barrier {stage} not reached",
                    list(barrier_dir.iterdir()),
                )
                time.sleep(0.02)
            broker.kill()
            try:
                stdout, stderr = publisher.communicate(timeout=15)
            except subprocess.TimeoutExpired:
                publisher.kill()
                stdout, stderr = publisher.communicate()
            assert "committed_quorum" not in stdout, (stdout, stderr)
            journal.append(
                "q2_kill_point",
                stage=stage,
                publisher_stdout=stdout,
                publisher_stderr=stderr,
            )
            for number in (2, 3):
                campaign.nodes[number].stop()
            (barrier_dir / "stage").unlink(missing_ok=True)
            campaign.start([1, 2, 3], bootstrap_only_node=1)
            campaign.await_message(0, 720, timeout=45)
            if stage == "apply_after_commit":
                campaign.await_message(3, 723, timeout=45)
            recovered = live_messages(campaign)
            assert all(
                any(message["message_id"] == 720 for message in messages)
                for messages in recovered.values()
            ), recovered
            count_723 = {
                number: sum(
                    message["message_id"] == 723 for message in messages
                )
                for number, messages in recovered.items()
            }
            assert all(value <= 1 for value in count_723.values()), count_723
            if stage == "apply_after_commit":
                assert all(value == 1 for value in count_723.values()), count_723
            journal.append(
                "q2_kill_recovery",
                stage=stage,
                recovered=recovered,
                message_723_count=count_723,
            )
            return f"{stage}: killed at the marker; no false client commit; recovered"
        finally:
            if publisher is not None and publisher.poll() is None:
                publisher.kill()
                publisher.communicate()
            broker.close()
            for node in campaign.nodes.values():
                if node.process is not None and node.process.poll() is None:
                    node.kill()
            if previous_dir is None:
                os.environ.pop("ROVQET_Q2_STORE_BARRIER_DIR", None)
            else:
                os.environ["ROVQET_Q2_STORE_BARRIER_DIR"] = previous_dir
            if previous_node is None:
                os.environ.pop("ROVQET_Q2_STORE_BARRIER_NODE", None)
            else:
                os.environ["ROVQET_Q2_STORE_BARRIER_NODE"] = previous_node

def main() -> int:
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("ROVQET_Q2_STATE_BACKEND", "fresh-sqlite")
    os.environ["ROVQET_Q2_STORE_FAULT_DIR"] = str(EVIDENCE / "fault-control")
    journal = oracle.Journal(EVIDENCE / "faults.jsonl", "q2-state-faults")
    failure = None
    try:
        reason = scenario_startup(journal)
        print(f"PASS startup-down: {reason}", flush=True)
        reason = scenario_runtime(journal, "apply_before_commit")
        print(f"PASS runtime-before: {reason}", flush=True)
        reason = scenario_runtime(journal, "apply_after_commit")
        print(f"PASS runtime-after: {reason}", flush=True)
        reason = scenario_kill(journal, "apply_before_commit")
        print(f"PASS kill-before: {reason}", flush=True)
        reason = scenario_kill(journal, "apply_after_commit")
        print(f"PASS kill-after: {reason}", flush=True)
    except Exception as error:
        import traceback

        failure = traceback.format_exc()
        journal.append("q2_state_fault_failure", detail=failure)
        print(f"FAIL: {error}", file=sys.stderr)
    finally:
        journal.conclusion(oracle.FAIL if failure else oracle.PASS, failure)
        journal.close()
    return 1 if failure else 0


if __name__ == "__main__":
    sys.exit(main())
