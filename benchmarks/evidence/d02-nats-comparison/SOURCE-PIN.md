# D-02 source and execution pin

## Campaign execution state

| Campaign | Source manifest | Execution HEAD | Dirty at execution |
| --- | --- | --- | --- |
| Main (N1 + N4-mixed) | `benchmarks/results/d02-main-2026-12-13-final/manifest.json` | `3a0b293d089b06c57a094c1b26c105813809c97d` | true |
| Isolated (RF1/RF3) | `benchmarks/results/d02-isolated-2026-12-13-final/manifest.json` | `47c3daa463465d250b7dd91fb750669dd927db1f` | true |
| D-02 JetStream replay | `replay-corrections.json` | `f244b2be9d706c9384ddb6bf4a0c75737920aa5b` | source clean; `.serena` untracked only |
| Q0/D-01 replay | `remaining-replay-corrections.json` | `e5ebc90fa115feb35366c6f255f380afc4bfd7bf` | source clean; `.serena` untracked only |

`75826f3` was the clean repository base before D-02 work, not an execution revision.

## Pinned artifacts

| Artifact | SHA-256 | Status |
| --- | --- | --- |
| NATS server binary | `60138396dbd173a2f1661132ea6aa3c06aaa937f332eb55a32e6e35107ee26d3` | PROVEN: pinned release/source + exact version |
| NATS release archive | `e99ddaf76e0de2cce90e22d6cbe78d52f003e5e97d45b934d287af2f867c864e` | PROVEN at run time |
| NATS source archive | `66eea97ada71acff86f52f3e56c53f5e04867e556f863a60e0a7108d9836c3e7` | PROVEN at run time |
| Rovqet broker (both campaigns) | `79f1689feecbeeb0eb8340a7dc22d3a1b55a5a8f4bc43dce4b4c1971ac7fcc05` | PROVEN for broker binary by clean rebuild; server source unchanged |
| Original D-01 generator | `e75d24dd561338b09cec1b10b0ade9fbad9efb4a69187c23de3a1afa20ba90ed` | PROVEN: clean build at `f997f54`/`8424135` reproduced the exact hash |
| Original testkit binary | `d85d4be8745d6dad762fbae1c4084b4ef2c36c2b87f94a38ff5816f403c069f8` | PROVEN: clean build at `f997f54`/`8424135` reproduced the exact hash |
| Original D-02 generator | `13ccf76cf82b745323fe168e761b25ff813f82d377c6b00b92e63520d71d18f6` | UNVERIFIED source bytes: dirty execution tree; later clean builds differ |
| Corrected D-02 replay binary | `992b500e8bc9846850f1639d2354acdefe1e3cfa66f868bc9a4822639d7b0f10` | PROVEN from clean `f244b2b` source |
| Q0/D-01 replay binaries | testkit `d85d4be8…`; D-01 `e75d24dd…` | PROVEN from clean `e5ebc90` source |

Python harness source bytes at measurement time were not captured while dirty, so they
are **UNVERIFIED**. Raw journals and external evidence are retained with SHA-256 hashes
in `source-integrity.json`; these are the replay inputs, not the original harness source.

## Corrected replay integrity

Each of the nine canonical final JetStream runs retains:

- `summary.measurement.json`: original oracle output from the measurement binary;
- `summary.json`: corrected replay output;
- `replay-correction.json`: original measurement generator hash, corrected replay
  binary/hash, replay HEAD, raw `generator/events.jsonl` and `evidence.json` hashes
  before/after, old/new PubAck counts and p99.

`replay-corrections.json` is the aggregate index. Corrected Q1 PubAck histograms contain
1250 measured samples (not 1500 with warmup); Q2 contains 250 (not 300). Raw hashes did
not change during replay.
