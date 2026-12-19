#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
python3 scripts/check_docs.py
python3 scripts/check_requirements_matrix.py
if [[ -f Cargo.toml ]]; then
  command -v cargo >/dev/null || { echo 'Cargo.toml exists but cargo missing'; exit 1; }
  # Preflight uses the shared workspace target, never an inherited per-task dir.
  unset CARGO_TARGET_DIR CARGO_BUILD_TARGET_DIR CARGO_BUILD_BUILD_DIR
  expected_target="$(pwd -P)/target"
  actual_target="$(cargo metadata --offline --locked --no-deps --format-version 1 |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')"
  if [[ "$actual_target" != "$expected_target" ]]; then
    printf 'preflight: Cargo target_directory is %s, expected shared %s\n' \
      "$actual_target" "$expected_target" >&2
    exit 1
  fi
  if [[ -e target || -L target ]]; then
    [[ -d target && ! -L target ]] || {
      echo 'preflight: target must be a real directory, not a symlink/file' >&2
      exit 1
    }
    target_bytes="$(du -x -s -B1 -- target | cut -f1)"
    [[ "$target_bytes" =~ ^[0-9]+$ ]] || {
      echo 'preflight: cannot measure shared target allocated bytes' >&2
      exit 1
    }
    budget_gib="${ROVQET_TARGET_BUDGET_GIB:-24}"
    [[ "$budget_gib" =~ ^[1-9][0-9]*$ ]] || {
      echo 'preflight: ROVQET_TARGET_BUDGET_GIB must be a positive integer' >&2
      exit 1
    }
    budget_bytes=$((budget_gib * 1024 * 1024 * 1024))
    if (( target_bytes > budget_bytes )); then
      printf 'preflight: shared target is %s bytes, over the %s GiB budget (%s bytes); stop and ask the owner to prune rebuildable outputs; do not delete other artifacts or create a per-task target dir\n' \
        "$target_bytes" "$budget_gib" "$budget_bytes" >&2
      exit 1
    fi
    printf 'preflight: shared target %s bytes (budget %s GiB)\n' "$target_bytes" "$budget_gib"
  fi
  cargo fmt --all --check
  cargo check --workspace
else
  echo 'Rust workspace not bootstrapped: documentation-only preflight PASS; no Rust tests claimed'
fi
