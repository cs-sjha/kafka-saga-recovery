#!/usr/bin/env python3
"""Project Thanos — reference saga-state recovery from partial Kafka logs.

The authoritative recovery algorithm. The output of `recover(data_dir)` is a
pure, deterministic function of the log files in `data_dir`; there is no
randomness and no wall-clock dependence.

This file is intentionally self-contained (stdlib only) so that it can be
copied verbatim into the agent container as the reference solution
(see solution/reference/recover.py).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections import defaultdict

# ---------------------------------------------------------------------------
# Domain model (normative — mirror of spec/events.md)
# ---------------------------------------------------------------------------

TOPICS = {
    "orders": {"partitions": 6, "compaction": True},
    "payments": {"partitions": 12, "compaction": False},
    "inventory": {"partitions": 12, "compaction": False},
    "shipping": {"partitions": 6, "compaction": False},
}
TOPIC_RANK = {"orders": 0, "payments": 1, "inventory": 2, "shipping": 3}
LOG_FILES = ("orders.log", "payments.log", "inventory.log", "shipping.log")

# event type -> (saga position, fixed topic). Position fixes the canonical
# ordering of events that belong to the same saga (spec/events.md section 5).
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

FORWARD = {"order.created", "payment.authorized", "stock.reserved",
           "payment.captured", "shipment.created", "order.confirmed"}
COMPENSATION = {"payment.refunded", "stock.released", "shipment.cancelled", "order.cancelled"}
FAILURE = {"payment.failed", "stock.out_of_stock", "shipment.failed"}

STEP_CHAIN = ["order.created", "payment.authorized", "stock.reserved",
              "payment.captured", "shipment.created", "order.confirmed"]
STEP_INDEX = {e: i for i, e in enumerate(STEP_CHAIN)}

FAILURE_CAUSE = {
    "payment.failed": "order.created",
    "stock.out_of_stock": "payment.authorized",
    "shipment.failed": "payment.captured",
}

COMPENSATION_MATRIX = {
    "payment.failed": ["order.cancelled"],
    "stock.out_of_stock": {
        False: ["payment.refunded", "order.cancelled"],
        True: ["payment.refunded", "stock.released", "order.cancelled"],
    },
    "shipment.failed": ["payment.refunded", "stock.released",
                        "shipment.cancelled", "order.cancelled"],
}

REASONS_ORDER = [
    "INVALID_SCHEMA", "ABORTED_TRANSACTION", "FENCED_PRODUCER",
    "OFFSET_ORDER_VIOLATION", "DUPLICATE", "IDEMPOTENCY_SUPERSEDED",
    "NO_ORDER_REF", "COMPENSATION_PRECEDENCE", "LATE_RETRY",
]
STATUSES = ["CONFIRMED", "COMPENSATED", "COMPENSATING", "IN_PROGRESS", "AMBIGUOUS", "DELETED"]
ANOMALIES = ["COMPACTION_HOLE", "FENCED_RECORDS_DROPPED", "ABORTED_TXN_DROPPED",
             "LATE_RETRY_IGNORED", "DUPLICATE_SUPERSEDED", "CAUSAL_LINK_MISSING"]

EVENT_OUTPUT_FIELDS = ["event_id", "event", "topic", "partition", "offset",
                       "producer_id", "epoch", "idem_key", "ts", "caused_by", "data"]


def _pos(ev: str) -> float:
    return POSITION[ev][0]


def _topic_of(ev: str):
    return POSITION[ev][1]


def _sort_key(rec: dict):
    return (_pos(rec["event"]), TOPIC_RANK[rec["topic"]], rec["partition"], rec["offset"])


def _order_id_of(rec: dict):
    oid = rec.get("data", {}).get("order_id")
    return oid if isinstance(oid, str) and oid else None


def _expected_cause(ev: str):
    if ev in FAILURE:
        return FAILURE_CAUSE.get(ev)
    step = STEP_INDEX.get(ev)
    if step is not None and step > 0:
        return STEP_CHAIN[step - 1]
    if ev == "order.deleted":
        return "order.confirmed"
    return None


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------

_REQUIRED_FIELDS = ("v", "topic", "partition", "offset", "producer_id", "epoch",
                    "txn_id", "event_id", "event", "ts", "key", "data", "caused_by")


def _valid_record(rec) -> bool:
    if not isinstance(rec, dict):
        return False
    for field in _REQUIRED_FIELDS:
        if field not in rec:
            return False
    if not isinstance(rec["v"], int) or rec["v"] != 1:
        return False
    if rec["topic"] not in TOPICS:
        return False
    ev = rec["event"]
    if not isinstance(ev, str) or ev not in POSITION:
        return False
    fixed_topic = _topic_of(ev)
    if fixed_topic is not None and rec["topic"] != fixed_topic:
        return False
    if not isinstance(rec["partition"], int) or not isinstance(rec["offset"], int):
        return False
    if not isinstance(rec["producer_id"], str) or not isinstance(rec["txn_id"], str):
        return False
    if not isinstance(rec["event_id"], str) or not isinstance(rec["key"], str):
        return False
    if not isinstance(rec["epoch"], int):
        return False
    if not isinstance(rec["ts"], (int, float)):
        return False
    if not isinstance(rec["caused_by"], str):
        return False
    if not isinstance(rec["data"], dict):
        return False
    if "tombstone" in rec and not isinstance(rec["tombstone"], bool):
        return False
    if "idem_key" in rec and rec["idem_key"] is not None and not isinstance(rec["idem_key"], str):
        return False
    return True


# ---------------------------------------------------------------------------
# Stage 1: mechanical per-partition sanitisation
# ---------------------------------------------------------------------------

def _fenced_ids(partition_records) -> set:
    """Producer-epoch fencing (spec rule 2).

    Fencing is a partition-level property: once a failover generation (epoch > 0)
    starts at some offset, every record in that partition written at or after the
    boundary by a producer from an older generation (epoch < max epoch) is a
    fenced straggler and must be discarded.
    """
    if not partition_records:
        return set()
    max_epoch = max(r["epoch"] for r in partition_records)
    if max_epoch <= 0:
        return set()
    boundary = min(r["offset"] for r in partition_records if r["epoch"] > 0)
    return {r["event_id"] for r in partition_records
            if r["epoch"] < max_epoch and r["offset"] >= boundary}


# ---------------------------------------------------------------------------
# Stage 2: per-saga recovery
# ---------------------------------------------------------------------------

def _classify_cause(rec, applied_ids, full_log, compacted_topics):
    """Returns one of: 'ok' | 'hole' | 'dangling'."""
    cb = rec.get("caused_by")
    if not isinstance(cb, str) or cb == "init":
        return "ok"
    if cb in applied_ids:
        return "ok"
    if cb in full_log:
        return "dangling"
    cause_type = _expected_cause(rec["event"])
    if cause_type is not None and _topic_of(cause_type) in compacted_topics:
        return "hole"
    return "dangling"


def _compute_blocked_on(applied, applied_ids, full_log, compacted_topics):
    """Next causal step a saga is waiting on (IN_PROGRESS only)."""
    for rec in sorted(applied, key=_sort_key):
        if _classify_cause(rec, applied_ids, full_log, compacted_topics) == "hole":
            cause_type = _expected_cause(rec["event"])
            if cause_type is not None:
                return cause_type
    fwd = [rec for rec in applied if rec["event"] in FORWARD]
    max_step = max((STEP_INDEX[rec["event"]] for rec in fwd), default=-1)
    if max_step < len(STEP_CHAIN) - 1:
        return STEP_CHAIN[max_step + 1]
    return None


def _compute_entities(saga_id, applied):
    by_type = defaultdict(list)
    for rec in applied:
        by_type[rec["event"]].append(rec)

    if "order.deleted" in by_type:
        order_state = "deleted"
    elif "order.cancelled" in by_type:
        order_state = "cancelled"
    elif "order.confirmed" in by_type:
        order_state = "confirmed"
    elif "order.created" in by_type:
        order_state = "created"
    else:
        order_state = "none"

    if "payment.refunded" in by_type:
        payment_state = "refunded"
    elif "payment.captured" in by_type:
        payment_state = "captured"
    elif "payment.authorized" in by_type:
        payment_state = "authorized"
    elif "payment.failed" in by_type:
        payment_state = "failed"
    else:
        payment_state = "none"

    if "stock.released" in by_type:
        inventory_state = "released"
    elif "stock.reserved" in by_type:
        inventory_state = "reserved"
    else:
        inventory_state = "none"

    if "shipment.cancelled" in by_type:
        shipment_state = "cancelled"
    elif "shipment.created" in by_type:
        shipment_state = "created"
    else:
        shipment_state = "none"

    def _latest_field(event_types, field):
        candidates = []
        for et in event_types:
            candidates.extend(by_type.get(et, []))
        if not candidates:
            return None
        return max(candidates, key=_sort_key)["data"].get(field)

    return {
        "order": {"entity_id": saga_id, "state": order_state},
        "payment": {
            "entity_id": _latest_field(["payment.authorized", "payment.captured",
                                        "payment.refunded", "payment.failed"], "payment_id"),
            "state": payment_state,
        },
        "inventory": {
            "entity_id": _latest_field(["stock.reserved", "stock.released"], "hold_id"),
            "state": inventory_state,
        },
        "shipment": {
            "entity_id": _latest_field(["shipment.created", "shipment.cancelled"], "shipment_id"),
            "state": shipment_state,
        },
    }


def _process_saga(saga_id, candidates, stage1_discarded, full_log, compacted_topics, global_discard):
    discarded_out = list(stage1_discarded)

    # --- idempotency resolution (spec rule 5) ------------------------------
    # Records sharing an idem_key are attempts of the same operation; the last
    # one by (topic, partition, offset) wins, earlier attempts are superseded.
    resolved = []
    by_idem = defaultdict(list)
    for rec in candidates:
        ik = rec.get("idem_key")
        if isinstance(ik, str) and ik:
            by_idem[ik].append(rec)
        else:
            resolved.append(rec)
    for ik, group in by_idem.items():
        ordered_group = sorted(group, key=lambda r: (TOPIC_RANK[r["topic"]], r["partition"], r["offset"]))
        keeper = ordered_group[-1]
        resolved.append(keeper)
        for rec in ordered_group[:-1]:
            discarded_out.append((rec, "IDEMPOTENCY_SUPERSEDED"))
            global_discard["IDEMPOTENCY_SUPERSEDED"] += 1

    # --- failure analysis --------------------------------------------------
    terminal_failures = [r for r in resolved
                         if r["event"] in FAILURE and r["data"].get("retryable") is not True]
    first_terminal_failure = min(terminal_failures, key=_sort_key) if terminal_failures else None
    terminal_ids = {r["event_id"] for r in terminal_failures}
    retryable_ids = {r["event_id"] for r in resolved
                     if r["event"] == "payment.failed" and r["data"].get("retryable") is True}

    # --- saga scan ---------------------------------------------------------
    applied = []
    discarded_late = []
    seen_forward = set()
    seen_comp = set()
    for rec in sorted(resolved, key=_sort_key):
        ev = rec["event"]
        if ev in FORWARD:
            if rec.get("caused_by") in terminal_ids:
                # a retry caused by a terminal failure (spec rule 7)
                discarded_late.append((rec, "COMPENSATION_PRECEDENCE"))
            elif rec.get("caused_by") in retryable_ids:
                # a legit retry after a transient failure (spec rule 5b)
                seen_forward.add(ev)
                applied.append(rec)
            elif first_terminal_failure is not None and _pos(ev) > _pos(first_terminal_failure["event"]):
                # a forward step that lands after a failure was observed (spec rule 7)
                discarded_late.append((rec, "COMPENSATION_PRECEDENCE"))
            elif ev in seen_forward:
                # an unexplained duplicate forward attempt (spec rule 6)
                discarded_late.append((rec, "LATE_RETRY"))
            else:
                seen_forward.add(ev)
                applied.append(rec)
        elif ev in FAILURE:
            applied.append(rec)
        elif ev in COMPENSATION:
            if ev in seen_comp:
                discarded_late.append((rec, "LATE_RETRY"))
            else:
                seen_comp.add(ev)
                applied.append(rec)
        else:  # order.deleted
            applied.append(rec)

    for rec, reason in discarded_late:
        global_discard[reason] += 1
    discarded_out.extend(discarded_late)

    # --- causality + anomaly bookkeeping -----------------------------------
    applied_ids = {rec["event_id"] for rec in applied}
    anomalies = set()
    holes = 0
    dangling = False
    for rec in applied:
        cc = _classify_cause(rec, applied_ids, full_log, compacted_topics)
        if cc == "hole":
            holes += 1
            anomalies.add("COMPACTION_HOLE")
        elif cc == "dangling":
            dangling = True
            anomalies.add("CAUSAL_LINK_MISSING")
    for _rec, reason in discarded_out:
        if reason == "FENCED_PRODUCER":
            anomalies.add("FENCED_RECORDS_DROPPED")
        elif reason == "ABORTED_TRANSACTION":
            anomalies.add("ABORTED_TXN_DROPPED")
        elif reason == "LATE_RETRY":
            anomalies.add("LATE_RETRY_IGNORED")
        elif reason in ("DUPLICATE", "IDEMPOTENCY_SUPERSEDED"):
            anomalies.add("DUPLICATE_SUPERSEDED")

    # --- status determination ----------------------------------------------
    applied_events = {rec["event"] for rec in applied}
    comp_types = {rec["event"] for rec in applied if rec["event"] in COMPENSATION}
    confirmed = "order.confirmed" in applied_events
    deleted = "order.deleted" in applied_events

    status = None
    ambiguous_reason = None
    blocked_on = None
    if deleted:
        status = "DELETED"
    elif dangling:
        status = "AMBIGUOUS"
        ambiguous_reason = "CAUSAL_LINK_MISSING"
    elif confirmed:
        if comp_types:
            status = "AMBIGUOUS"
            ambiguous_reason = "COMPENSATION_AFTER_CONFIRMED"
        else:
            status = "CONFIRMED"
    elif first_terminal_failure is not None:
        ftype = first_terminal_failure["event"]
        if ftype == "stock.out_of_stock":
            required = COMPENSATION_MATRIX[ftype][bool(first_terminal_failure["data"].get("partial_reservation"))]
        else:
            required = COMPENSATION_MATRIX[ftype]
        missing = [c for c in required if c not in comp_types]
        status = "COMPENSATED" if not missing else "COMPENSATING"
    elif comp_types:
        status = "AMBIGUOUS"
        ambiguous_reason = "CAUSAL_LINK_MISSING"
    else:
        status = "IN_PROGRESS"
        blocked_on = _compute_blocked_on(applied, applied_ids, full_log, compacted_topics)

    return {
        "saga_id": saga_id,
        "status": status,
        "blocked_on": blocked_on,
        "ambiguous_reason": ambiguous_reason,
        "anomalies": sorted(anomalies),
        "entities": _compute_entities(saga_id, applied),
        "events_applied": [_project_event(rec) for rec in sorted(applied, key=_sort_key)],
        "events_discarded": [_project_discarded(rec, reason)
                             for rec, reason in sorted(discarded_out, key=lambda t: _sort_key(t[0]))],
        "_holes": holes,
    }


def _project_event(rec):
    return {field: rec.get(field) for field in EVENT_OUTPUT_FIELDS}


def _project_discarded(rec, reason):
    return {"event_id": rec["event_id"], "event": rec["event"], "reason": reason}


# ---------------------------------------------------------------------------
# Top-level entry point
# ---------------------------------------------------------------------------

def recover(data_dir: str) -> dict:
    with open(os.path.join(data_dir, "kafka_metadata.json"), "r", encoding="utf-8") as fh:
        meta = json.load(fh)
    aborted_keys = {
        (a["txn_id"], a["topic"], a["partition"], a["producer_id"], a["epoch"])
        for a in meta.get("aborted_transactions", [])
    }
    compacted_topics = {t for t, c in TOPICS.items() if c["compaction"]}

    record_count = 0
    invalid_count = 0
    all_records = []
    for fname in LOG_FILES:
        path = os.path.join(data_dir, fname)
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                record_count += 1
                try:
                    rec = json.loads(line)
                except ValueError:
                    invalid_count += 1
                    continue
                if not _valid_record(rec):
                    invalid_count += 1
                    continue
                all_records.append(rec)

    full_log = {}
    per_partition = defaultdict(list)
    for rec in all_records:
        aborted = (rec["txn_id"], rec["topic"], rec["partition"],
                   rec["producer_id"], rec["epoch"]) in aborted_keys
        if not aborted:
            full_log.setdefault(rec["event_id"], rec)
        per_partition[(rec["topic"], rec["partition"])].append(rec)

    global_discard = {reason: 0 for reason in REASONS_ORDER}
    global_discard["INVALID_SCHEMA"] = invalid_count

    # --- stage 1 -----------------------------------------------------------
    fenced_ids = set()
    for recs in per_partition.values():
        fenced_ids.update(_fenced_ids(recs))

    candidates = []
    saga_discarded = defaultdict(list)
    for (topic, part), recs in per_partition.items():
        ordered = sorted(recs, key=lambda r: r["offset"])  # stable: file order on ties
        prev_off = None
        seen_eid = set()
        for rec in ordered:
            offset_bad = prev_off is not None and rec["offset"] <= prev_off
            prev_off = rec["offset"] if prev_off is None else max(prev_off, rec["offset"])
            reason = None
            if (rec["txn_id"], rec["topic"], rec["partition"],
                    rec["producer_id"], rec["epoch"]) in aborted_keys:
                reason = "ABORTED_TRANSACTION"
            elif rec["event_id"] in fenced_ids:
                reason = "FENCED_PRODUCER"
            elif offset_bad:
                reason = "OFFSET_ORDER_VIOLATION"
            elif rec["event_id"] in seen_eid:
                reason = "DUPLICATE"
            else:
                seen_eid.add(rec["event_id"])
                candidates.append(rec)
                continue
            global_discard[reason] += 1
            oid = _order_id_of(rec)
            if oid:
                saga_discarded[oid].append((rec, reason))

    # --- grouping by saga ---------------------------------------------------
    saga_candidates = defaultdict(list)
    for rec in candidates:
        oid = _order_id_of(rec)
        if oid:
            saga_candidates[oid].append(rec)
        else:
            global_discard["NO_ORDER_REF"] += 1

    sagas = []
    for saga_id in sorted(saga_candidates.keys()):
        sagas.append(_process_saga(saga_id, saga_candidates[saga_id],
                                   saga_discarded.get(saga_id, []),
                                   full_log, compacted_topics, global_discard))

    records_applied = sum(len(s["events_applied"]) for s in sagas)
    summary = {
        "saga_count": len(sagas),
        "by_status": {status: sum(1 for s in sagas if s["status"] == status) for status in STATUSES},
        "record_count": record_count,
        "records_applied": records_applied,
        "records_discarded_by_reason": global_discard,
        "compaction_holes": sum(s["_holes"] for s in sagas),
    }
    return {
        "schema_version": "1.0",
        "recovered_sagas": [
            {k: s[k] for k in ("saga_id", "status", "blocked_on", "ambiguous_reason",
                               "anomalies", "entities", "events_applied", "events_discarded")}
            for s in sagas
        ],
        "summary": summary,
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
    summary = result["summary"]
    print("wrote %s (%d sagas, %d records applied)" % (
        args.out, summary["saga_count"], summary["records_applied"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
