#!/usr/bin/env bash
# CHROMIUM_PATH must be an absolute sandbox-capable browser path.
set -euo pipefail
cd "$(dirname "$0")/.."
export BUILD="${BUILD:-release}"
for TEST_ISOLATION in process context; do
    export TEST_ISOLATION
    python3 tests/smoke.py hot
    for SYNC_FIXTURE in 0 1; do
        export SYNC_FIXTURE
        python3 tests/smoke.py tokens
    done
done
