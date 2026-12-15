#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export BUILD=release
cargo fmt --all --check
cargo check --locked -p lite-server
cargo build --locked --release -p lite-server
cargo test --locked --workspace
cargo clippy --locked --workspace --all-targets -- -D warnings
sdk=sdk/rust/Cargo.toml
cargo fmt --manifest-path "$sdk" --check
cargo build --release --locked --manifest-path "$sdk" --example agent
cargo test --release --locked --manifest-path "$sdk"
cargo clippy --release --locked --manifest-path "$sdk" --all-targets -- -D warnings
for stage in screen motion files warm diff batch profile grants idle proxy; do
    python3 tests/smoke.py "$stage"
done
SDK_TEST=1 python3 tests/fleet.py
python3 tests/agent.py
python3 tests/remote.py
python3 tests/replay.py
