"""Offline cross-checks for two pinned research artifacts. No product verdict."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path

import q1_oracle

ROOT = Path(__file__).resolve().parents[1] / "benchmarks/evidence"
D02 = ROOT / "d02-nats-comparison"
C04 = ROOT / "c04-q2-publish/q2-publish.jsonl"


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def verify(path, expected):
    check(sha256(path.read_bytes()).hexdigest() == expected, f"hash mismatch {path}")


def replay():
    verify(C04, "3087064055581a38de8b5c9fb8758c7029080dad3d91b8aa60594149e8aef22a")
    events = q1_oracle.load(C04, require_conclusion=False)
    archived = events.pop()
    check(archived["event"] == "oracle_verdict", "missing archived result")
    check(events[-1]["event"] == "conclusion", "missing conclusion")
    result = q1_oracle.reconcile_q2_publish(events)
    check(result["verdict"] == archived["verdict"] == "PASS", result)
    check(result["counts"] == archived["counts"], "changed counts")
    print("C04 replay:", result)
    for field, value, reason in [
        ("digest", "00" * 32, "never attempted"),
        ("offset", 99, "two logical offsets"),
        ("outcome", "committed_local", "must be committed_quorum"),
    ]:
        altered = deepcopy(events)
        record = next(e for e in altered if e["event"] == "publication_committed")
        record[field] = value
        decision = q1_oracle.reconcile_q2_publish(altered)
        check(decision["verdict"] == "FAIL" and
              any(reason in r for r in decision["reasons"]), decision)
        print("C04 injected", field, "=> FAIL:", decision["reasons"][0])
    truncated = q1_oracle.reconcile_q2_publish(events[:-1])
    check(truncated["verdict"] == "INVALID", truncated)
    print("C04 missing conclusion => INVALID")


def audit_n1(data, report):
    rows = {}
    for line in report.splitlines():
        if line.startswith("| N1-") and " r" in line.split("|")[1]:
            label, side, *metrics = [c.strip() for c in line.strip("|").split("|")]
            key = label.replace(" ", "-") + "-" + side.lower()
            check(key not in rows, f"duplicate row {key}")
            rows[key] = metrics
    check(len(rows) == 18, "expected 18 sustained N1 rows")
    totals = {"rovqet": 0, "nats": 0}
    for shape in ("low", "moderate", "fanout"):
        for repeat in range(1, 4):
            stem = f"N1-{shape}-r{repeat}-"
            config = data[stem + "rovqet"]["config"]
            for side in totals:
                key = stem + side
                run = data[key]
                check(run["config"] == config, f"config {key}")
                valid, ledger = run["validity"], run["oracle"]
                check(valid["valid"] and run["status"] == "COMPLETE", key)
                n = config["messages"]
                copies = n * config["subscribers"]
                check(n == valid["measured_offers"] == ledger["offered"] == ledger["sent"], key)
                check(copies == ledger["unique_delivered"] == ledger["delivered"], key)
                check(not any(ledger[k] for k in (
                    "unknown", "duplicates", "corrupt", "unexpected", "client_dropped",
                    "missing_admitted", "incomplete", "rejected")), key)
                latency = run["latency"]["offer_to_receipt"]
                ack = run["latency"]["publish_ack"]
                check(latency["count"] == copies, key)
                if side == "nats":
                    check(ledger["published_unconfirmed"] == n and ledger["admitted"] == 0, key)
                    check(ack["count"] == 0 and ack["p99_ns"] is None, key)
                    ack_text = "UNAVAILABLE"
                else:
                    check(ledger["admitted"] == n == ack["count"], key)
                    ack_text = format(ack["p99_ns"], ",")
                span = valid["last_measured_offer_ns"] - valid["first_measured_offer_ns"]
                rate = (n - 1) * 1_000_000_000 / span
                check(rows[key] == [
                    format(rate, ".3f"), format(valid["max_offer_lateness_ns"], ","),
                    format(latency["p99_ns"], ","), ack_text, format(copies, ",")
                ], f"table mismatch {key}")
                totals[side] += copies
    return totals


def main():
    replay()
    manifest = D02 / "checksums.sha256"
    verify(manifest, "491834075d9d81d196b19159a01724ec94642b79c8375f3c840bea580f7954f6")
    hashes = {path: digest for digest, path in
              (line.split() for line in manifest.read_text().splitlines())}
    for name in ("REPORT.md", "summaries.json"):
        verify(D02 / name, hashes["./" + name])
    data = json.loads((D02 / "summaries.json").read_text())
    report = (D02 / "REPORT.md").read_text()
    print("D02 18 sustained N1 rows, reported copies:", audit_n1(data, report))
    for section, field, value in [
        ("config", "payload_bytes", 128),
        ("oracle", "unique_delivered", 49999),
        ("latency", "offer_to_receipt", {"count": 50000, "p99_ns": 1}),
        ("latency", "publish_ack", {"count": 1, "p99_ns": 1}),
    ]:
        altered = deepcopy(data)
        altered["N1-low-r1-nats"][section][field] = value
        try:
            audit_n1(altered, report)
        except ValueError as exc:
            check("N1-low-r1-nats" in str(exc), exc)
            print("D02 injected", field, "=> DETECTED")
        else:
            raise ValueError(f"undetected {field}")
    print("Historical checks only. Raw D02 quantiles not recomputed. No VAL-01 or release verdict.")


if __name__ == "__main__":
    main()
