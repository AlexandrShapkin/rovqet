# Reproduction and verification commands

Measured source: `33ca927c0d58abce82490d1a3bcd574efacab3cf`. Tracked tree clean at measurement: `True`.

The canonical evidence bundle is `benchmarks/evidence/high-density-sparse-activity/`. Raw run commands and `source-index.json` retain the historical results label `benchmarks/results/sparse-activity-nats-comparison`; those raw bytes were not rewritten. The original idle bundle remains at `benchmarks/evidence/high-density-nats-comparison/`.

## Build and focused checks

```sh
export PATH=$HOME/.cargo/bin:$PATH
cargo build --release --locked -p rovqet-server -p rovqet-testkit
cargo fmt --all -- --check
cargo check --workspace --locked
cargo test --workspace --locked
python3 -m unittest discover -s benchmarks -p 'test_*.py'
python3 scripts/check_docs.py
```

## Canonical runs

Every command starts a fresh broker and generator. Execution order was seed-balanced per profile: seed 42 Rovqet then NATS, seed 43 NATS then Rovqet, seed 44 Rovqet then NATS. C was executed only after A and B were valid and host headroom remained.

```sh
python3 benchmarks/run_sparse.py --profiles S-A-idle-10000 --repetitions 1 --seed 42 --backend rovqet \
  --run-name S-A-idle-10000-s42 --output benchmarks/results/sparse-activity-nats-comparison/S-A-idle-10000/rovqet --timeout 300

python3 benchmarks/run_sparse.py --profiles S-A-idle-10000 --repetitions 1 --seed 42 --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 \
  --run-name S-A-idle-10000-s42 --output benchmarks/results/sparse-activity-nats-comparison/S-A-idle-10000/nats --timeout 300

python3 benchmarks/run_sparse.py --profiles S-A-idle-10000 --repetitions 1 --seed 43 --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 \
  --run-name S-A-idle-10000-s43 --output benchmarks/results/sparse-activity-nats-comparison/S-A-idle-10000/nats --timeout 300

python3 benchmarks/run_sparse.py --profiles S-A-idle-10000 --repetitions 1 --seed 43 --backend rovqet \
  --run-name S-A-idle-10000-s43 --output benchmarks/results/sparse-activity-nats-comparison/S-A-idle-10000/rovqet --timeout 300

python3 benchmarks/run_sparse.py --profiles S-A-idle-10000 --repetitions 1 --seed 44 --backend rovqet \
  --run-name S-A-idle-10000-s44 --output benchmarks/results/sparse-activity-nats-comparison/S-A-idle-10000/rovqet --timeout 300

python3 benchmarks/run_sparse.py --profiles S-A-idle-10000 --repetitions 1 --seed 44 --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 \
  --run-name S-A-idle-10000-s44 --output benchmarks/results/sparse-activity-nats-comparison/S-A-idle-10000/nats --timeout 300

python3 benchmarks/run_sparse.py --profiles S-B-95p-5s-9900idle --repetitions 1 --seed 42 --backend rovqet \
  --run-name S-B-95p-5s-9900idle-s42 --output benchmarks/results/sparse-activity-nats-comparison/S-B-95p-5s-9900idle/rovqet --timeout 300

python3 benchmarks/run_sparse.py --profiles S-B-95p-5s-9900idle --repetitions 1 --seed 42 --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 \
  --run-name S-B-95p-5s-9900idle-s42 --output benchmarks/results/sparse-activity-nats-comparison/S-B-95p-5s-9900idle/nats --timeout 300

python3 benchmarks/run_sparse.py --profiles S-B-95p-5s-9900idle --repetitions 1 --seed 43 --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 \
  --run-name S-B-95p-5s-9900idle-s43 --output benchmarks/results/sparse-activity-nats-comparison/S-B-95p-5s-9900idle/nats --timeout 300

python3 benchmarks/run_sparse.py --profiles S-B-95p-5s-9900idle --repetitions 1 --seed 43 --backend rovqet \
  --run-name S-B-95p-5s-9900idle-s43 --output benchmarks/results/sparse-activity-nats-comparison/S-B-95p-5s-9900idle/rovqet --timeout 300

python3 benchmarks/run_sparse.py --profiles S-B-95p-5s-9900idle --repetitions 1 --seed 44 --backend rovqet \
  --run-name S-B-95p-5s-9900idle-s44 --output benchmarks/results/sparse-activity-nats-comparison/S-B-95p-5s-9900idle/rovqet --timeout 300

python3 benchmarks/run_sparse.py --profiles S-B-95p-5s-9900idle --repetitions 1 --seed 44 --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 \
  --run-name S-B-95p-5s-9900idle-s44 --output benchmarks/results/sparse-activity-nats-comparison/S-B-95p-5s-9900idle/nats --timeout 300

python3 benchmarks/run_sparse.py --profiles S-C-495p-5s-9500idle --repetitions 1 --seed 42 --backend rovqet \
  --run-name S-C-495p-5s-9500idle-s42 --output benchmarks/results/sparse-activity-nats-comparison/S-C-495p-5s-9500idle/rovqet --timeout 300

python3 benchmarks/run_sparse.py --profiles S-C-495p-5s-9500idle --repetitions 1 --seed 42 --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 \
  --run-name S-C-495p-5s-9500idle-s42 --output benchmarks/results/sparse-activity-nats-comparison/S-C-495p-5s-9500idle/nats --timeout 300

python3 benchmarks/run_sparse.py --profiles S-C-495p-5s-9500idle --repetitions 1 --seed 43 --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 \
  --run-name S-C-495p-5s-9500idle-s43 --output benchmarks/results/sparse-activity-nats-comparison/S-C-495p-5s-9500idle/nats --timeout 300

python3 benchmarks/run_sparse.py --profiles S-C-495p-5s-9500idle --repetitions 1 --seed 43 --backend rovqet \
  --run-name S-C-495p-5s-9500idle-s43 --output benchmarks/results/sparse-activity-nats-comparison/S-C-495p-5s-9500idle/rovqet --timeout 300

python3 benchmarks/run_sparse.py --profiles S-C-495p-5s-9500idle --repetitions 1 --seed 44 --backend rovqet \
  --run-name S-C-495p-5s-9500idle-s44 --output benchmarks/results/sparse-activity-nats-comparison/S-C-495p-5s-9500idle/rovqet --timeout 300

python3 benchmarks/run_sparse.py --profiles S-C-495p-5s-9500idle --repetitions 1 --seed 44 --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 \
  --run-name S-C-495p-5s-9500idle-s44 --output benchmarks/results/sparse-activity-nats-comparison/S-C-495p-5s-9500idle/nats --timeout 300

```

## Reconcile and bundle

```sh
python3 benchmarks/reconcile_sparse.py --results-root benchmarks/results/sparse-activity-nats-comparison \
  --output benchmarks/evidence/high-density-sparse-activity --bundle
```

## Verify the evidence bundle

```sh
cd benchmarks/evidence/high-density-sparse-activity
sha256sum -c SHA256SUMS
tar -tJf raw.tar.xz >/dev/null
python3 - <<'PY'
import json, hashlib, pathlib
root = pathlib.Path("../../results/sparse-activity-nats-comparison")
index = json.loads(pathlib.Path("source-index.json").read_text())
bad = []
for item in index["files"]:
    path = root / item["path"]
    if not path.is_file() or path.stat().st_size != item["bytes"] or \
       hashlib.sha256(path.read_bytes()).hexdigest() != item["sha256"]:
        bad.append(item["path"])
print("source-index mismatches:", len(bad))
PY
```

The runner refuses to overwrite an existing run directory. Start from a new results root; do not prune or rewrite failed evidence.
