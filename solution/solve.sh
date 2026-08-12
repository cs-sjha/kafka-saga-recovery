#!/usr/bin/env bash
# Project Thanos — reference solution entrypoint (used by the solution evaluator
# and by tests/test.sh). Runs the reference recovery implementation.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
python3 "$SCRIPT_DIR/reference/recover.py" --data /app/data --out /app/out/recovery.json
