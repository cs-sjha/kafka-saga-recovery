#!/usr/bin/env python3
"""Project Thanos — saga state recovery.

The program rebuilds final saga state from partial Kafka logs and writes the
recovery artifact to the requested output path.

This is a skeleton: the CLI interface (--data / --out) and the input-reading
scaffolding are provided, but the recovery algorithm itself is left for you to
implement. The normative rules are in /app/spec/events.md (§8 algorithm, §11
output format).
"""

from __future__ import annotations

import argparse
import json
import os
import sys

# ---------------------------------------------------------------------------
# Domain model (mirrors spec/events.md §2 and §4)
# ---------------------------------------------------------------------------

TOPICS = {
    "orders": {"partitions": 6, "compaction": True},
    "payments": {"partitions": 12, "compaction": False},
    "inventory": {"partitions": 12, "compaction": False},
    "shipping": {"partitions": 6, "compaction": False},
}
TOPIC_RANK = {"orders": 0, "payments": 1, "inventory": 2, "shipping": 3}
LOG_FILES = ("orders.log", "payments.log", "inventory.log", "shipping.log")

# event type -> (saga position, fixed topic). The position is the canonical
# order in which the events of one saga are meant to be processed.
POSITION = {
    "order.created": (0.0, "orders"),
    "payment.authorized": (1.0, "payments"),
    "stock.reserved": (2.0, "inventory"),
    "payment.captured": (3.0, "payments"),
    "shipment.created": (4.0, "shipping"),
    "order.confirmed": (5.0, "orders"),
    "payment.failed": (1.5, "payments"),
    "stock.out_of_stock": (2.5, "inventory"),
    "shipment.failed": (4.5, "shipping"),
    "payment.refunded": (5.5, "payments"),
    "stock.released": (6.5, "inventory"),
    "shipment.cancelled": (7.5, "shipping"),
    "order.cancelled": (8.5, "orders"),
    "order.deleted": (9.5, "orders"),
}

REASONS_ORDER = [
    "INVALID_SCHEMA", "ABORTED_TRANSACTION", "FENCED_PRODUCER",
    "OFFSET_ORDER_VIOLATION", "DUPLICATE", "IDEMPOTENCY_SUPERSEDED",
    "NO_ORDER_REF", "COMPENSATION_PRECEDENCE", "LATE_RETRY",
]
STATUSES = ["CONFIRMED", "COMPENSATED", "COMPENSATING", "IN_PROGRESS", "AMBIGUOUS", "DELETED"]

_REQUIRED_FIELDS = ("v", "topic", "partition", "offset", "producer_id", "epoch",
                    "txn_id", "event_id", "event", "ts", "key", "data", "caused_by")


def _is_valid_record(record) -> bool:
    """Minimal schema check (spec §3): a record must carry every required field
    with the expected shape."""
    if not isinstance(record, dict):
        return False
    for field in _REQUIRED_FIELDS:
        if field not in record:
            return False
    if not isinstance(record["v"], int) or record["v"] != 1:
        return False
    if record["topic"] not in TOPICS:
        return False
    if not isinstance(record["event"], str) or record["event"] not in POSITION:
        return False
    return True


def _load_records(data_dir: str):
    """Stage 0 (spec §8.0): read and validate every line of the four logs.

    Blank lines are ignored. Lines that are not valid records are counted as
    INVALID_SCHEMA and contribute nothing. Returns (records, invalid_count).
    """
    records = []
    invalid_count = 0
    for fname in LOG_FILES:
        path = os.path.join(data_dir, fname)
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except ValueError:
                    invalid_count += 1
                    continue
                if not _is_valid_record(rec):
                    invalid_count += 1
                    continue
                records.append(rec)
    return records, invalid_count


def _recover_saga(saga_id: str, candidates: list, discarded: list,
                  full_log: dict, compacted_topics: set, global_discard: dict) -> dict:
    """TODO (spec §8.2, §8.3): recover one saga from its surviving records.

    Returns the per-saga entry of the artifact:
    saga_id, status, blocked_on, ambiguous_reason, anomalies, entities,
    events_applied, events_discarded.
    """
    raise NotImplementedError("per-saga recovery is not implemented yet")


def recover(data_dir: str) -> dict:
    """Rebuild the final state of every saga and return the recovery artifact.

    TODO, in order:
      - stage 1 (spec §8.1): per-partition sanitisation — aborted transactions,
        fenced producers, offset-order violations, duplicates.
      - stage 2 (spec §8.2): per-saga recovery — idempotency resolution,
        failure analysis, forward/compensation scan.
      - stage 3 (spec §8.3): classification, entities, anomalies, summary.

    The scaffold below returns a structurally valid but empty artifact so the
    interface can be exercised end to end.
    """
    with open(os.path.join(data_dir, "kafka_metadata.json"), "r", encoding="utf-8") as fh:
        meta = json.load(fh)

    records, invalid_count = _load_records(data_dir)

    discard = {reason: 0 for reason in REASONS_ORDER}
    discard["INVALID_SCHEMA"] = invalid_count

    return {
        "schema_version": "1.0",
        "recovered_sagas": [],
        "summary": {
            "saga_count": 0,
            "by_status": {status: 0 for status in STATUSES},
            "record_count": len(records) + invalid_count,
            "records_applied": 0,
            "records_discarded_by_reason": discard,
            "compaction_holes": 0,
        },
    }


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Recover saga state from partial Kafka logs.")
    ap.add_argument("--data", default="/app/data", help="directory with *.log + kafka_metadata.json")
    ap.add_argument("--out", default="/app/out/recovery.json", help="output file")
    args = ap.parse_args(argv)

    result = recover(args.data)
    out_dir = os.path.dirname(args.out)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2, sort_keys=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
