#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export BUILD=release
cargo fmt --all --check
cargo check --locked -p lite-server
cargo build --locked --release -p lite-server
cargo test --locked --workspace
cargo clippy --locked --workspace --all-targets -- -D warnings
for stage in screen motion files warm diff batch profile grants idle proxy; do
    python3 tests/smoke.py "$stage"
done
python3 tests/fleet.py
