#!/usr/bin/env bash
# Project Thanos — verifier entrypoint (separate verifier mode).
# harbor-canary 7c0ea23920bc27d83a930c02e1511413
#
# Grades the agent's artifact /app/out/recovery.json against the expected
# recovery baked into this image and writes the Harbor reward file.
set -u

python3 /tests/verifier.py --actual /app/out/recovery.json --expected /tests/expected/recovery.json
status=$?

if [ "$status" -eq 0 ]; then
    echo 1 > /logs/verifier/reward.txt
else
    echo 0 > /logs/verifier/reward.txt
fi

exit "$status"
