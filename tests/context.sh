#!/usr/bin/env bash
# Run after tests/accept.sh with CHROMIUM_PATH configured.
set -euo pipefail
cd "$(dirname "$0")/.."
export BUILD=release
for stage in focus region multi context context_crash; do
    python3 tests/smoke.py "$stage"
done
TEST_CONTEXT=1 python3 tests/tabs.py
TEST_CONTEXT=1 SDK_ONLY=1 python3 tests/agent.py
