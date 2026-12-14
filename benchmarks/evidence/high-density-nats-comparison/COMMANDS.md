# Reproduction and verification commands

Measured source: `61b85ad0bde39b62d1e1c19e2f2ab187a4116cfc`.

```sh
export PATH=$HOME/.cargo/bin:$PATH
cargo build --release --locked -p rovqet-server -p rovqet-testkit
cargo fmt --all --check
cargo check --workspace --locked
cargo test -p rovqet-sdk --lib --locked
cargo test -p rovqet-testkit --locked
python3 -m unittest benchmarks.test_run_q0 benchmarks.test_nats_runner

python3 benchmarks/run_q0.py --profile-file benchmarks/high-density-profiles.json \
  --profiles H-idle-1000 --repetitions 3 --seed 42 --backend rovqet --timeout 300 \
  --output benchmarks/results/high-density-nats-comparison/rovqet-1000
python3 benchmarks/run_q0.py --profile-file benchmarks/high-density-profiles.json \
  --profiles H-idle-1000 --repetitions 3 --seed 42 --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 --timeout 300 \
  --output benchmarks/results/high-density-nats-comparison/nats-1000

python3 benchmarks/run_q0.py --profile-file benchmarks/high-density-profiles.json \
  --profiles H-idle-4096 --repetitions 3 --seed 42 --backend rovqet --timeout 300 \
  --output benchmarks/results/high-density-nats-comparison/rovqet-4096
python3 benchmarks/run_q0.py --profile-file benchmarks/high-density-profiles.json \
  --profiles H-idle-4096 --repetitions 3 --seed 42 --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 --timeout 300 \
  --output benchmarks/results/high-density-nats-comparison/nats-4096

python3 benchmarks/run_q0.py --profile-file benchmarks/high-density-profiles.json \
  --profiles H-idle-10000 --repetitions 3 --seed 42 --backend rovqet --timeout 300 \
  --output benchmarks/results/high-density-nats-comparison/rovqet-10000
python3 benchmarks/run_q0.py --profile-file benchmarks/high-density-profiles.json \
  --profiles H-idle-10000 --repetitions 3 --seed 42 --backend nats \
  --nats-server /tmp/rovqet-nats-server-2.11.10 --timeout 300 \
  --output benchmarks/results/high-density-nats-comparison/nats-10000

python3 benchmarks/summarize_high_density.py
```

Verify the evidence bundle:

```sh
cd benchmarks/evidence/high-density-nats-comparison
sha256sum -c SHA256SUMS
tar -tJf raw.tar.xz >/dev/null
python3 - <<'PY'
import json, hashlib, pathlib
root = pathlib.Path("../../results/high-density-nats-comparison")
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

The runner refuses to overwrite an existing output directory. Start from a new results
root or remove only your own local `benchmarks/results/high-density-nats-comparison`
copy before reproducing.
