#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
python3 scripts/check_docs.py
python3 scripts/check_requirements_matrix.py
if [[ -f Cargo.toml ]]; then
  command -v cargo >/dev/null || { echo 'Cargo.toml exists but cargo missing'; exit 1; }
  # Preflight uses the shared workspace target, never an inherited per-task dir.
  unset CARGO_TARGET_DIR CARGO_BUILD_BUILD_DIR
  cargo fmt --all --check
  cargo check --workspace
else
  echo 'Rust workspace not bootstrapped: documentation-only preflight PASS; no Rust tests claimed'
fi
