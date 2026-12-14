#!/usr/bin/env python3
"""Deterministic consistency and coverage check for the normative traceability matrix.

Canonical schema (v2):
  implementation_status: COMPLETE | PARTIAL | MISSING | UNVERIFIED
  acceptance_status:     PASS | FAIL | NOT_RUN | WAIVED
  research.status:        PASS_SCOPED | PARTIAL | NOT_RUN | NONE
  command.class:          OBSERVED | HISTORICAL | PROPOSED | UNAVAILABLE

The check validates exact normative text/anchors, complete ID coverage, schema
enums, paths, evidence SHAs (when a non-shallow Git object database is present),
P-01…P-03 mapping, M0…M7 and §10.4 inventory, and recomputed status aggregates.
It does not execute broker tests and never turns CI into acceptance.
"""
from __future__ import annotations

import json
import re
import shlex
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MATRIX = ROOT / "docs/roadmap/requirements-matrix.json"
NORM = ROOT / "docs/requirements/BROKER_REQUIREMENTS_v1.1.1.en.md"

IMPL = {"COMPLETE", "PARTIAL", "MISSING", "UNVERIFIED"}
ACC = {"PASS", "FAIL", "NOT_RUN", "WAIVED"}
RESEARCH = {"PASS_SCOPED", "PARTIAL", "NOT_RUN", "NONE"}
CMD_CLASS = {"OBSERVED", "HISTORICAL", "PROPOSED", "UNAVAILABLE"}
SCOPE = {"RESEARCH_MVP", "PRODUCT"}
RESEARCH_SCOPE = {"RESEARCH_MVP", "NONE"}
PKGS = {"P-01", "P-02", "P-03"}

failures: list[str] = []


def fail(msg: str) -> None:
    failures.append(msg)


def clean(s: str) -> str:
    return " ".join(s.split())


def load_source() -> tuple[dict[str, dict], dict[str, dict], list[str]]:
    text = NORM.read_text(encoding="utf-8")
    lines = text.splitlines()

    def anchor_at(n: int) -> str:
        cur = ""
        for line in lines[:n]:
            m = re.match(r"^(#{2,3}) (.+)$", line)
            if m:
                cur = m.group(2).strip()
        return cur

    def line_of(pos: int) -> int:
        return text[:pos].count("\n") + 1

    defs: dict[str, dict] = {}
    for m in re.finditer(r"^\*\*(FR-[A-Z]+-\d{3}) \((P\d)\)\.\*\* (.+?)(?=\n\n)", text, re.M | re.S):
        line = line_of(m.start())
        defs[m.group(1)] = {"kind": "FR", "priority": m.group(2), "text": clean(m.group(3)), "line": line, "anchor": anchor_at(line)}
    for m in re.finditer(r"^\*\*((?:SEC|NFR-RES|OBS)-\d{3}) \((P\d)\)\.\*\* (.+?)(?=\n\n)", text, re.M | re.S):
        line = line_of(m.start())
        kind = "NFR-RES" if m.group(1).startswith("NFR") else m.group(1).split("-")[0]
        defs[m.group(1)] = {"kind": kind, "priority": m.group(2), "text": clean(m.group(3)), "line": line, "anchor": anchor_at(line)}
    for m in re.finditer(r"^\*\*(TEST-\d{3}) \((P\d)\), ([^.]+)\.\*\* (.+?)(?=\n\n)", text, re.M | re.S):
        line = line_of(m.start())
        defs[m.group(1)] = {"kind": "TEST", "priority": m.group(2), "text": clean(f"{m.group(3)}. {m.group(4)}"), "test_level": m.group(3), "line": line, "anchor": anchor_at(line)}
    for m in re.finditer(r"^\| (INV-\d{2}) \| (.+?) \| (.+?) \|$", text, re.M):
        line = line_of(m.start())
        defs[m.group(1)] = {"kind": "INV", "priority": "P0", "text": clean(m.group(2)), "proof_method": clean(m.group(3)), "line": line, "anchor": anchor_at(line)}
    for m in re.finditer(r"^\| (REL-\d{2}) \| (.+?) \| (.+?) \|$", text, re.M):
        line = line_of(m.start())
        defs[m.group(1)] = {"kind": "REL", "priority": "P0", "text": clean(f"{m.group(2)} | {m.group(3)}"), "scenario": clean(m.group(2)), "target": clean(m.group(3)), "line": line, "anchor": anchor_at(line)}
    for m in re.finditer(r"^\| (PERF-[A-Z0-9]+) \| (.+?) \| (.+?) \| (.+?) \|$", text, re.M):
        line = line_of(m.start())
        defs[m.group(1)] = {"kind": "PERF", "priority": "TARGET", "text": clean(f"{m.group(2)} | {m.group(3)} | {m.group(4)}"), "workload": clean(m.group(2)), "target": clean(m.group(3)), "mandatory_check": clean(m.group(4)), "line": line, "anchor": anchor_at(line)}
    vm = re.search(r"\*\*VAL-01 — comparative value, mandatory architecture gate\.\*\* (.+?)(?=\n\n)", text, re.S)
    if vm:
        line = line_of(vm.start())
        defs["VAL-01"] = {"kind": "VAL", "priority": "MANDATORY_GATE", "text": clean(vm.group(1)), "line": line, "anchor": anchor_at(line)}

    milestones: dict[str, dict] = {}
    for m in re.finditer(r"^\| \*\*(M[0-7])[^|]*\*\* \| (.+?) \| (.+?) \| (.+?) \|$", text, re.M):
        line = line_of(m.start())
        milestones[m.group(1)] = {"scope": clean(m.group(2)), "deliverable": clean(m.group(3)), "exit_gate": clean(m.group(4)), "line": line}

    del_sec = text.split("### 10.4. Delivery package")[1].split("## 11.")[0]
    deliverables = [clean(l[2:].strip()) for l in del_sec.splitlines() if l.startswith("- ")]
    return defs, milestones, deliverables


def valid_rel_path(value: str) -> bool:
    if not value or "\\" in value:
        return False
    p = (ROOT / value).resolve()
    return p.is_relative_to(ROOT.resolve()) and p.exists()


def check_command(cmd: str, rid: str) -> None:
    if not cmd or "..." in cmd or "<" in cmd or "PLACEHOLDER" in cmd:
        fail(f"{rid}: invalid/placeholder command {cmd!r}")
        return
    try:
        parts = shlex.split(cmd)
    except ValueError:
        fail(f"{rid}: unparsable command {cmd!r}")
        return
    if not parts:
        fail(f"{rid}: empty command")
        return
    if parts[0] == "python3" and len(parts) >= 2:
        script = parts[1]
        if script == "-m":
            return
        if not valid_rel_path(script):
            fail(f"{rid}: command script does not exist: {script}")
    elif parts[0] in {"bash", "sh"} and len(parts) >= 2:
        if not valid_rel_path(parts[1]):
            fail(f"{rid}: command script does not exist: {parts[1]}")
    elif parts[0] == "git" and len(parts) >= 2 and parts[1] == "diff":
        return
    elif parts[0] == "sha256sum" and len(parts) >= 3 and parts[1] == "-c":
        if not valid_rel_path(parts[2]):
            fail(f"{rid}: checksum file does not exist: {parts[2]}")
    elif parts[0] not in {"cargo", "python3"}:
        fail(f"{rid}: unexpected command executable {parts[0]!r}")


def git_objects_available() -> bool:
    try:
        shallow = subprocess.run(["git", "rev-parse", "--is-shallow-repository"], cwd=ROOT,
                                 capture_output=True, text=True, timeout=5, check=True).stdout.strip()
        return shallow == "false"
    except (OSError, subprocess.SubprocessError):
        return False


def verify_sha(sha: str, rid: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", sha):
        fail(f"{rid}: invalid evidence SHA {sha!r}")
        return
    if not git_objects_available():
        return
    r = subprocess.run(["git", "cat-file", "-e", f"{sha}^{{commit}}"], cwd=ROOT,
                       capture_output=True, text=True)
    if r.returncode != 0:
        fail(f"{rid}: evidence SHA not present in this repository: {sha}")


def counts(items: list[dict]) -> dict:
    out = {"total": len(items), "implementation_status": {}, "acceptance_status": {},
           "research_status": {}, "acquisition_priority": {}}
    for x in items:
        for field, key in (("implementation_status", "implementation_status"),
                           ("acceptance_status", "acceptance_status"),
                           ("research_status", "research"),
                           ("acquisition_priority", "acquisition_priority")):
            value = x[key]["status"] if field == "research_status" else x[key]
            out[field][value] = out[field].get(value, 0) + 1
    for field in ("implementation_status", "acceptance_status", "research_status", "acquisition_priority"):
        out[field] = dict(sorted(out[field].items()))
    return out


def main() -> int:
    if not MATRIX.is_file():
        print(f"requirements matrix FAILED: missing {MATRIX.relative_to(ROOT)}")
        return 1
    try:
        matrix = json.loads(MATRIX.read_text(encoding="utf-8"))
    except (ValueError, OSError) as exc:
        print(f"requirements matrix FAILED: cannot parse: {exc}")
        return 1

    defs, expected_milestones, expected_deliverables = load_source()

    if matrix.get("schema_version") != 2:
        fail(f"schema_version must be 2, got {matrix.get('schema_version')!r}")
    head = matrix.get("audited_head", "")
    if not re.fullmatch(r"[0-9a-f]{40}", head):
        fail(f"audited_head is not a 40-hex SHA: {head!r}")

    enums = matrix.get("enums", {})
    if set(enums.get("implementation_status", [])) != IMPL:
        fail(f"unexpected implementation enum: {sorted(enums.get('implementation_status', []))}")
    if set(enums.get("acceptance_status", [])) != ACC:
        fail(f"unexpected acceptance enum: {sorted(enums.get('acceptance_status', []))}")
    if set(enums.get("research_status", [])) != RESEARCH:
        fail(f"unexpected research enum: {sorted(enums.get('research_status', []))}")
    if set(enums.get("command_class", [])) != CMD_CLASS:
        fail(f"unexpected command enum: {sorted(enums.get('command_class', []))}")
    if set(enums.get("scope", [])) != SCOPE:
        fail(f"unexpected scope enum: {sorted(enums.get('scope', []))}")

    reqs = matrix.get("requirements", [])
    ids = [r.get("id") for r in reqs]
    if len(ids) != len(set(ids)):
        fail("duplicate requirement IDs")
    missing = sorted(set(defs) - set(ids))
    extra = sorted(set(ids) - set(defs))
    if missing:
        fail(f"requirements missing from matrix: {missing}")
    if extra:
        fail(f"matrix contains non-definition IDs: {extra}")
    if "PERF-D" in ids:
        fail("PERF-D is a parent mention, not a named definition")

    source_lines = NORM.read_text(encoding="utf-8").splitlines()
    for r in reqs:
        rid = r.get("id", "<missing>")
        expected = defs.get(rid)
        if not expected:
            continue
        for legacy in ("implementation", "acceptance", "production_acceptance", "evidence"):
            if legacy in r:
                fail(f"{rid}: legacy field {legacy!r} must not be present")
        if r.get("kind") != expected["kind"]:
            fail(f"{rid}: kind {r.get('kind')} != {expected['kind']}")
        if r.get("priority") != expected["priority"]:
            fail(f"{rid}: priority {r.get('priority')} != {expected['priority']}")
        if r.get("implementation_status") not in IMPL:
            fail(f"{rid}: invalid implementation_status {r.get('implementation_status')}")
        if r.get("acceptance_status") not in ACC:
            fail(f"{rid}: invalid acceptance_status {r.get('acceptance_status')}")
        if r.get("acceptance_status") == "PASS":
            if not r.get("observed_evidence") or not r.get("commands") or not r.get("fixtures"):
                fail(f"{rid}: canonical PASS requires exact observed evidence, command and fixture")
            if "NOT_RUN" in r.get("acceptance_note", ""):
                fail(f"{rid}: canonical PASS has a NOT_RUN acceptance note")
        if r.get("acquisition_priority") not in {"P0", "P1"}:
            fail(f"{rid}: invalid acquisition_priority {r.get('acquisition_priority')}")
        research = r.get("research", {})
        if research.get("status") not in RESEARCH:
            fail(f"{rid}: invalid research.status {research.get('status')}")
        if research.get("scope") not in RESEARCH_SCOPE:
            fail(f"{rid}: invalid research.scope {research.get('scope')}")
        if research.get("status") in {"PASS_SCOPED", "PARTIAL"} and not r.get("observed_evidence"):
            fail(f"{rid}: research {research.get('status')} requires observed evidence")
        if r.get("implementation_status") == "MISSING" and r.get("deferral_note"):
            if not r["deferral_note"]:
                fail(f"{rid}: empty deferral note")
        if r.get("implementation_status") == "UNVERIFIED" and not r.get("deferral_note"):
            fail(f"{rid}: UNVERIFIED requires a reason in deferral_note")
        if not r.get("gaps"):
            fail(f"{rid}: empty gaps")
        if not r.get("product_packages") or not set(r["product_packages"]).issubset(PKGS):
            fail(f"{rid}: invalid product_packages {r.get('product_packages')}")
        if r.get("primary_gate") not in {f"M{i}" for i in range(8)} | {"POST_MVP"}:
            fail(f"{rid}: invalid primary_gate {r.get('primary_gate')}")

        line = r.get("source_line")
        if not isinstance(line, int) or not (1 <= line <= len(source_lines)):
            fail(f"{rid}: invalid source_line {line!r}")
        elif rid not in source_lines[line - 1]:
            fail(f"{rid}: source_line {line} does not contain the ID")
        if f"line {line}" not in r.get("anchor", ""):
            fail(f"{rid}: anchor does not carry source line {line}")

        if expected["kind"] in {"FR", "SEC", "NFR-RES", "OBS", "TEST", "INV", "VAL"}:
            if clean(r.get("normative_text", "")) != expected["text"]:
                fail(f"{rid}: normative_text does not match source definition")
        elif expected["kind"] == "REL":
            if r.get("scenario") != expected["scenario"] or r.get("target") != expected["target"]:
                fail(f"{rid}: REL scenario/target do not match source")
        elif expected["kind"] == "PERF":
            if (r.get("workload") != expected["workload"] or r.get("target") != expected["target"]
                    or r.get("mandatory_check") != expected["mandatory_check"]):
                fail(f"{rid}: PERF workload/target/check do not match source")

        for path in r.get("implementation_refs", []):
            if not valid_rel_path(path):
                fail(f"{rid}: implementation ref does not exist: {path}")

        cmds = r.get("commands", [])
        if cmds and r.get("command_status") != "AVAILABLE":
            fail(f"{rid}: commands exist but command_status is not AVAILABLE")
        if not cmds and r.get("command_status") != "UNAVAILABLE":
            fail(f"{rid}: no commands but command_status is not UNAVAILABLE")
        if not cmds and not r.get("command_unavailable_reason"):
            fail(f"{rid}: no commands and no reason")
        for cmd in cmds:
            if not isinstance(cmd, dict):
                fail(f"{rid}: command entry is not an object")
                continue
            if cmd.get("class") not in {"HISTORICAL", "PROPOSED"}:
                fail(f"{rid}: per-requirement command class must be HISTORICAL or PROPOSED, got {cmd.get('class')!r}")
            check_command(cmd.get("command", ""), rid)
            if not cmd.get("note"):
                fail(f"{rid}: command lacks a note")

        fixtures = r.get("fixtures", [])
        if fixtures and r.get("fixture_status") != "AVAILABLE":
            fail(f"{rid}: fixtures exist but fixture_status is not AVAILABLE")
        if not fixtures and r.get("fixture_status") != "UNAVAILABLE":
            fail(f"{rid}: no fixtures but fixture_status is not UNAVAILABLE")
        if not fixtures and not r.get("fixture_unavailable_reason"):
            fail(f"{rid}: no fixtures and no reason")
        for fx in fixtures:
            if not valid_rel_path(fx.get("path", "")):
                fail(f"{rid}: fixture path does not exist: {fx.get('path')}")

        evs = r.get("observed_evidence", [])
        if evs and r.get("observed_evidence_status") != "AVAILABLE":
            fail(f"{rid}: observed evidence exists but status is not AVAILABLE")
        if not evs and r.get("observed_evidence_status") != "UNAVAILABLE":
            fail(f"{rid}: no observed evidence but status is not UNAVAILABLE")
        if not evs and not r.get("observed_evidence_unavailable_reason"):
            fail(f"{rid}: no observed evidence and no reason")
        for ev in evs:
            if not valid_rel_path(ev.get("path", "")):
                fail(f"{rid}: observed evidence path does not exist: {ev.get('path')}")
            verify_sha(ev.get("sha", ""), rid)

    # Counts
    counts_obj = matrix.get("counts", {})
    req_counts = counts(reqs)
    ms_counts = counts(matrix.get("milestones", []))
    del_counts = counts(matrix.get("deliverables", []))
    combined = counts(reqs + matrix.get("milestones", []) + matrix.get("deliverables", []))
    for name, actual in (("requirements", req_counts), ("milestones", ms_counts),
                         ("deliverables", del_counts), ("combined", combined)):
        if counts_obj.get(name) != actual:
            fail(f"counts.{name} does not match recomputed status counts")
    if matrix.get("aggregates", {}).get("requirements") != req_counts:
        fail("aggregates.requirements mismatch")
    if matrix.get("aggregates", {}).get("milestones") != ms_counts:
        fail("aggregates.milestones mismatch")
    if matrix.get("aggregates", {}).get("deliverables") != del_counts:
        fail("aggregates.deliverables mismatch")
    if matrix.get("aggregates", {}).get("combined") != combined:
        fail("aggregates.combined mismatch")
    by_kind_actual: dict[str, dict] = {}
    for r in reqs:
        b = by_kind_actual.setdefault(r["kind"], {"total": 0, "implementation_status": {},
                                                  "acceptance_status": {}, "research_status": {}})
        b["total"] += 1
        b["implementation_status"][r["implementation_status"]] = b["implementation_status"].get(r["implementation_status"], 0) + 1
        b["acceptance_status"][r["acceptance_status"]] = b["acceptance_status"].get(r["acceptance_status"], 0) + 1
        b["research_status"][r["research"]["status"]] = b["research_status"].get(r["research"]["status"], 0) + 1
    if matrix.get("aggregates", {}).get("by_kind") != by_kind_actual:
        fail("aggregates.by_kind does not match recomputed kind/status counts")

    # Definition counts
    counts_def = matrix.get("definition_counts", {})
    kind_counts: dict[str, int] = {}
    for r in reqs:
        kind_counts[r["kind"]] = kind_counts.get(r["kind"], 0) + 1
    for kind in ("FR", "SEC", "NFR-RES", "OBS", "INV", "TEST", "REL", "PERF", "VAL"):
        if counts_def.get(kind) != kind_counts.get(kind, 0):
            fail(f"definition_counts[{kind}] mismatch")
    if counts_def.get("total_requirements") != len(reqs):
        fail("definition_counts.total_requirements mismatch")
    if counts_def.get("milestones") != len(matrix.get("milestones", [])):
        fail("definition_counts.milestones mismatch")
    if counts_def.get("deliverables_10_4") != len(matrix.get("deliverables", [])):
        fail("definition_counts.deliverables_10_4 mismatch")

    # Milestones
    mss = matrix.get("milestones", [])
    if [m.get("id") for m in mss] != [f"M{i}" for i in range(8)]:
        fail(f"milestones are not exactly M0..M7: {[m.get('id') for m in mss]}")
    for m in mss:
        exp = expected_milestones.get(m.get("id"))
        if not exp:
            fail(f"{m.get('id')}: unknown milestone")
            continue
        if m.get("milestone_scope") != exp["scope"]:
            fail(f"{m['id']}: scope does not match source")
        if m.get("deliverable") != exp["deliverable"]:
            fail(f"{m['id']}: deliverable does not match source")
        if m.get("exit_gate") != exp["exit_gate"]:
            fail(f"{m['id']}: exit gate does not match source")
        if m.get("implementation_status") not in IMPL or m.get("acceptance_status") not in ACC:
            fail(f"{m['id']}: invalid milestone enum")
        if m.get("acceptance_status") != "NOT_RUN":
            fail(f"{m['id']}: milestone canonical acceptance must be NOT_RUN")
        if m.get("research", {}).get("status") not in RESEARCH:
            fail(f"{m['id']}: invalid milestone research status")
        for path in m.get("implementation_refs", []):
            if not valid_rel_path(path):
                fail(f"{m['id']}: implementation ref does not exist: {path}")

    # Deliverables
    dels = matrix.get("deliverables", [])
    if len(dels) != 8:
        fail(f"expected 8 §10.4 deliverables, got {len(dels)}")
    for i, (d, text) in enumerate(zip(dels, expected_deliverables), 1):
        if d.get("id") != f"DEL-10.4-{i}":
            fail(f"deliverable {i}: unexpected id {d.get('id')}")
        if clean(d.get("normative_text", "")) != text:
            fail(f"DEL-10.4-{i}: text does not match source")
        if d.get("implementation_status") not in IMPL or d.get("acceptance_status") not in ACC:
            fail(f"DEL-10.4-{i}: invalid enum")
        if d.get("acceptance_status") != "NOT_RUN":
            fail(f"DEL-10.4-{i}: canonical acceptance must be NOT_RUN")

    # Observed commands: actually executed in this audit only.
    observed = matrix.get("observed_commands", [])
    if len(observed) < 5:
        fail("observed_commands must record the audit's executed checks")
    known = {"python3 scripts/check_docs.py", "python3 scripts/check_requirements_matrix.py",
             "python3 -m py_compile scripts/check_requirements_matrix.py",
             "bash -n scripts/preflight.sh", "git diff --check"}
    if {c.get("command") for c in observed} != known:
        fail("observed_commands do not match the exact audit checks")
    for c in observed:
        if c.get("class") != "OBSERVED":
            fail(f"observed command {c.get('command')!r} is not class OBSERVED")

    # Evidence summary
    es = matrix.get("evidence_summary", {})
    with_ev = sum(1 for r in reqs if r.get("observed_evidence"))
    without_ev = len(reqs) - with_ev
    unique_paths = len({e["path"] for r in reqs for e in r.get("observed_evidence", [])})
    with_cmd = sum(1 for r in reqs if r.get("commands"))
    if es.get("requirements_with_observed_evidence") != with_ev:
        fail("evidence_summary.with_observed_evidence mismatch")
    if es.get("requirements_without_observed_evidence") != without_ev:
        fail("evidence_summary.without_observed_evidence mismatch")
    if es.get("unique_observed_evidence_paths") != unique_paths:
        fail("evidence_summary.unique_observed_evidence_paths mismatch")
    if es.get("requirements_with_commands") != with_cmd:
        fail("evidence_summary.requirements_with_commands mismatch")

    if failures:
        print("requirements matrix FAILED")
        for item in failures:
            print(" -", item)
        return 1

    print(
        "requirements matrix PASS: "
        f"{len(reqs)} definitions "
        f"(FR {kind_counts.get('FR',0)}, SEC {kind_counts.get('SEC',0)}, "
        f"NFR-RES {kind_counts.get('NFR-RES',0)}, OBS {kind_counts.get('OBS',0)}, "
        f"INV {kind_counts.get('INV',0)}, TEST {kind_counts.get('TEST',0)}, "
        f"REL {kind_counts.get('REL',0)}, PERF {kind_counts.get('PERF',0)}, "
        f"VAL {kind_counts.get('VAL',0)}), "
        f"{len(mss)} milestones, {len(dels)} deliverables; "
        f"implementation {req_counts['implementation_status']}; "
        f"acceptance {req_counts['acceptance_status']}; "
        f"research {req_counts['research_status']}; "
        f"acquisition {req_counts['acquisition_priority']}; "
        f"observed evidence {with_ev}/{len(reqs)} requirements, {unique_paths} paths; "
        f"sha_objects={'verified' if git_objects_available() else 'format-only (shallow/unavailable)'}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
