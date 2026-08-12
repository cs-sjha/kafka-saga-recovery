#!/usr/bin/env python3
"""Project Thanos — grading verifier.

Compares the agent's /app/out/recovery.json with the expected file produced by
the generator. Grading is exact equality on the fully-normalised JSON: every
record, every field, every order and every null must match. There is no
"close enough".

Exit code 0 means the artifact is correct; anything else means it is not.
"""

from __future__ import annotations

import argparse
import json
import sys


def load(path):
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def _brief_diff(actual, expected):
    lines = []
    if isinstance(actual, dict) and isinstance(expected, dict):
        if set(actual) != set(expected):
            lines.append("top-level keys differ: %s vs %s" % (
                sorted(actual), sorted(expected)))
        if "summary" in actual and "summary" in expected:
            a, e = actual["summary"], expected["summary"]
            for k in sorted(set(a) | set(e)):
                if a.get(k) != e.get(k):
                    lines.append("summary.%s: %r != %r" % (k, a.get(k), e.get(k)))
        if "recovered_sagas" in actual and "recovered_sagas" in expected:
            a = {s.get("saga_id"): s for s in actual["recovered_sagas"]}
            e = {s.get("saga_id"): s for s in expected["recovered_sagas"]}
            if set(a) != set(e):
                lines.append("saga ids differ: %s" % sorted(set(a) ^ set(e)))
            for sid in sorted(set(a) & set(e)):
                for k in ("status", "blocked_on", "ambiguous_reason", "anomalies"):
                    if a[sid].get(k) != e[sid].get(k):
                        lines.append("%s.%s: %r != %r" % (
                            sid, k, a[sid].get(k), e[sid].get(k)))
                if len(a[sid].get("events_applied", [])) != len(e[sid].get("events_applied", [])):
                    lines.append("%s.events_applied length: %d != %d" % (
                        sid, len(a[sid].get("events_applied", [])),
                        len(e[sid].get("events_applied", []))))
                if len(a[sid].get("events_discarded", [])) != len(e[sid].get("events_discarded", [])):
                    lines.append("%s.events_discarded length: %d != %d" % (
                        sid, len(a[sid].get("events_discarded", [])),
                        len(e[sid].get("events_discarded", []))))
    return lines


def main():
    ap = argparse.ArgumentParser(description="Grade /app/out/recovery.json.")
    ap.add_argument("--actual", default="/app/out/recovery.json")
    ap.add_argument("--expected", default="/tests/expected/recovery.json")
    args = ap.parse_args()

    try:
        actual = load(args.actual)
    except Exception as exc:  # noqa: BLE001
        print("FAIL: could not read %s: %s" % (args.actual, exc))
        return 2

    try:
        expected = load(args.expected)
    except Exception as exc:  # noqa: BLE001
        print("FAIL: could not read expected %s: %s" % (args.expected, exc))
        return 2

    if actual == expected:
        print("PASS")
        return 0

    print("FAIL")
    for line in _brief_diff(actual, expected)[:40]:
        print("  " + line)
    return 1


if __name__ == "__main__":
    sys.exit(main())
