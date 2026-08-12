#!/usr/bin/env python3
"""Project Thanos — deterministic task-instance generator.

Builds a `SagaWorld` (ground-truth simulation) and materialises it into the
`environment/data/` log files plus `kafka_metadata.json`. It then runs the
reference oracle over that data and writes `tests/expected/recovery.json`,
asserting a hard-coded manifest of expected per-saga outcomes so that any
regression in either the oracle or the generator fails loudly.

The generator is fully deterministic: for a fixed seed the log files are byte
for byte identical across runs, and the expected output is a pure function of
those files.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import tempfile
import zlib
from collections import Counter, defaultdict

from oracle import POSITION, TOPICS, recover

RESERVED = {"orders": [4, 5], "payments": [10, 11], "inventory": [10, 11], "shipping": [4, 5]}
DEFAULT_PRODUCER = {"orders": "order-svc-01", "payments": "pay-svc-01",
                    "inventory": "inv-svc-01", "shipping": "ship-svc-01"}

BASE_TS = 1_700_000_000_000


class SagaWorld:
    def __init__(self, seed: int):
        self.seed = seed
        self.records = []                      # every record, in write order
        self.by_saga = defaultdict(list)       # saga_id -> records written to logs
        self.offsets = defaultdict(lambda: defaultdict(int))  # topic -> partition -> next offset
        self.aborted = []                      # kafka_metadata aborted_transactions entries
        self.fence_used = {t: 0 for t in TOPICS}
        self._eid = 0

    # -- partition allocation ------------------------------------------------
    def partition(self, topic, saga_id, override=None):
        n = TOPICS[topic]["partitions"]
        if override is not None:
            return override
        if saga_id is None:
            saga_id = "orphan"
        r = len(RESERVED[topic])
        return (zlib.crc32((saga_id + "/" + topic).encode()) + self.seed) % (n - r)

    def fence_partition(self, topic):
        p = RESERVED[topic][self.fence_used[topic] % len(RESERVED[topic])]
        self.fence_used[topic] += 1
        return p

    def saga_partitions(self, saga_id):
        plan = {}
        for rec in self.by_saga[saga_id]:
            plan.setdefault(rec["topic"], rec["partition"])
        return plan

    def next_offset(self, topic, partition):
        o = self.offsets[topic][partition]
        self.offsets[topic][partition] = o + 1
        return o

    # -- emission ------------------------------------------------------------
    def emit(self, topic, event, saga_id, data, caused_by, override=None,
             producer=None, epoch=0, idem_key=None, txn_id=None,
             tombstone=False, event_id=None):
        partition = override if override is not None else self.partition(topic, saga_id)
        eid = event_id or "evt-%s-%04d" % (saga_id, self._eid)
        self._eid += 1
        rec = {
            "v": 1,
            "topic": topic,
            "partition": partition,
            "offset": self.next_offset(topic, partition),
            "producer_id": producer or DEFAULT_PRODUCER[topic],
            "epoch": epoch,
            "txn_id": txn_id or "txn-0000",
            "event_id": eid,
            "event": event,
            "ts": BASE_TS + self.seed * 1000 + self._eid * 977,
            "key": saga_id if saga_id is not None else "noise",
            "data": dict(data),
            "caused_by": caused_by,
        }
        if idem_key is not None:
            rec["idem_key"] = idem_key
        if tombstone:
            rec["tombstone"] = True
        self.records.append(rec)
        if saga_id is not None:
            self.by_saga[saga_id].append(rec)
        return rec

    def emit_dup(self, rec):
        """Append a second copy of an existing record (same event_id)."""
        dup = dict(rec)
        dup["offset"] = self.next_offset(rec["topic"], rec["partition"])
        dup["ts"] += 1
        self.records.append(dup)
        return dup

    def remove(self, event_id):
        self.records = [r for r in self.records if r["event_id"] != event_id]
        for sid, recs in list(self.by_saga.items()):
            self.by_saga[sid] = [r for r in recs if r["event_id"] != event_id]


# ---------------------------------------------------------------------------
# Saga builders
# ---------------------------------------------------------------------------

def _odata(sid, **extra):
    d = {"order_id": sid, "customer_id": "cus-" + sid, "amount": 99.50}
    d.update(extra)
    return d


def happy_chain(world, sid, share=None, pay_idem_dup=False, duplicate_created=False,
                stray_refund=False, late_events=(), cap_dup_eid=False):
    o = share or {}
    o_p, p_p, i_p, s_p = (o.get("orders"), o.get("payments"), o.get("inventory"), o.get("shipping"))
    created = world.emit("orders", "order.created", sid, _odata(sid), "init", override=o_p)
    if duplicate_created:
        world.emit_dup(created)
    idem = "pay-idem-" + sid if pay_idem_dup else None
    pa = world.emit("payments", "payment.authorized", sid,
                    _odata(sid, payment_id="pay-" + sid, method="card"), created["event_id"],
                    override=p_p, idem_key=idem)
    if pay_idem_dup:
        # the later attempt is the idempotency keeper; downstream events must
        # reference it, not the superseded first attempt
        pa = world.emit("payments", "payment.authorized", sid,
                        _odata(sid, payment_id="pay-" + sid, method="card"), created["event_id"],
                        override=p_p, idem_key=idem)
    sr = world.emit("inventory", "stock.reserved", sid,
                    _odata(sid, hold_id="hold-" + sid, sku="SKU-9", qty=1), pa["event_id"],
                    override=i_p)
    pc = world.emit("payments", "payment.captured", sid,
                    _odata(sid, payment_id="pay-" + sid), sr["event_id"], override=p_p)
    if cap_dup_eid:
        world.emit("payments", "payment.captured", sid,
                   _odata(sid, payment_id="pay-" + sid, dup=True), sr["event_id"], override=p_p)
    sc = world.emit("shipping", "shipment.created", sid,
                    _odata(sid, shipment_id="shp-" + sid, carrier="dhl"), pc["event_id"],
                    override=s_p)
    oc = world.emit("orders", "order.confirmed", sid,
                    _odata(sid, confirmed_at=BASE_TS), sc["event_id"], override=o_p)
    for ev, data, cb, ov in late_events:
        world.emit(POSITION[ev][1], ev, sid, data, cb, override=ov)
    if stray_refund:
        world.emit("payments", "payment.refunded", sid,
                   _odata(sid, payment_id="pay-" + sid), oc["event_id"], override=p_p)
    return {"created": created, "pa": pa, "sr": sr, "pc": pc, "sc": sc, "oc": oc}


def payfail(world, sid, *, drop_cancel=False, late_events=(), retry_after_fail=False):
    o_p = world.partition("orders", sid)
    p_p = world.partition("payments", sid)
    created = world.emit("orders", "order.created", sid, _odata(sid), "init", override=o_p)
    pa = world.emit("payments", "payment.authorized", sid,
                    _odata(sid, payment_id="pay-" + sid, method="card"), created["event_id"],
                    override=p_p)
    failed = world.emit("payments", "payment.failed", sid,
                        _odata(sid, payment_id="pay-" + sid, reason="declined", retryable=False),
                        pa["event_id"], override=p_p)
    if retry_after_fail:
        world.emit("payments", "payment.authorized", sid,
                   _odata(sid, payment_id="pay-" + sid, method="card"), failed["event_id"],
                   override=p_p, idem_key="retry-" + sid)
    for ev, data, cb, ov in late_events:
        world.emit(POSITION[ev][1], ev, sid, data, cb, override=ov)
    if not drop_cancel:
        world.emit("orders", "order.cancelled", sid,
                   _odata(sid, reason="payment_failed"), failed["event_id"], override=o_p)


def retryable_success(world, sid):
    o_p = world.partition("orders", sid)
    p_p = world.partition("payments", sid)
    i_p = world.partition("inventory", sid)
    s_p = world.partition("shipping", sid)
    created = world.emit("orders", "order.created", sid, _odata(sid), "init", override=o_p)
    pa1 = world.emit("payments", "payment.authorized", sid,
                     _odata(sid, payment_id="pay-" + sid, method="card"), created["event_id"],
                     override=p_p, idem_key="attempt-1-" + sid)
    failed = world.emit("payments", "payment.failed", sid,
                        _odata(sid, payment_id="pay-" + sid, reason="timeout", retryable=True),
                        pa1["event_id"], override=p_p)
    pa2 = world.emit("payments", "payment.authorized", sid,
                     _odata(sid, payment_id="pay-" + sid, method="card"), failed["event_id"],
                     override=p_p, idem_key="attempt-2-" + sid)
    sr = world.emit("inventory", "stock.reserved", sid,
                    _odata(sid, hold_id="hold-" + sid, sku="SKU-9", qty=1), pa2["event_id"],
                    override=i_p)
    pc = world.emit("payments", "payment.captured", sid,
                    _odata(sid, payment_id="pay-" + sid), sr["event_id"], override=p_p)
    sc = world.emit("shipping", "shipment.created", sid,
                    _odata(sid, shipment_id="shp-" + sid, carrier="dhl"), pc["event_id"],
                    override=s_p)
    world.emit("orders", "order.confirmed", sid,
               _odata(sid, confirmed_at=BASE_TS), sc["event_id"], override=o_p)


def oos(world, sid, *, partial=False, drop_refund=False, drop_cancel=False):
    o_p = world.partition("orders", sid)
    p_p = world.partition("payments", sid)
    i_p = world.partition("inventory", sid)
    created = world.emit("orders", "order.created", sid, _odata(sid), "init", override=o_p)
    pa = world.emit("payments", "payment.authorized", sid,
                    _odata(sid, payment_id="pay-" + sid, method="card"), created["event_id"],
                    override=p_p)
    if partial:
        world.emit("inventory", "stock.reserved", sid,
                   _odata(sid, hold_id="hold-" + sid, sku="SKU-9", qty=1), pa["event_id"],
                   override=i_p)
    fail = world.emit("inventory", "stock.out_of_stock", sid,
                      _odata(sid, sku="SKU-9", requested=1, available=0,
                             partial_reservation=partial),
                      pa["event_id"], override=i_p)
    refund = None
    if not drop_refund:
        refund = world.emit("payments", "payment.refunded", sid,
                            _odata(sid, payment_id="pay-" + sid), fail["event_id"], override=p_p)
    if partial:
        world.emit("inventory", "stock.released", sid,
                   _odata(sid, hold_id="hold-" + sid),
                   refund["event_id"] if refund else "missing-refund-" + sid, override=i_p)
    if not drop_cancel:
        world.emit("orders", "order.cancelled", sid,
                   _odata(sid, reason="out_of_stock"), fail["event_id"], override=o_p)


def shipfail(world, sid, *, drop_refund=False, drop_ship_cancel=False,
             late_confirmed=False, duplicate_cancel=False):
    o_p = world.partition("orders", sid)
    p_p = world.partition("payments", sid)
    i_p = world.partition("inventory", sid)
    s_p = world.partition("shipping", sid)
    created = world.emit("orders", "order.created", sid, _odata(sid), "init", override=o_p)
    pa = world.emit("payments", "payment.authorized", sid,
                    _odata(sid, payment_id="pay-" + sid, method="card"), created["event_id"],
                    override=p_p)
    sr = world.emit("inventory", "stock.reserved", sid,
                    _odata(sid, hold_id="hold-" + sid, sku="SKU-9", qty=1), pa["event_id"],
                    override=i_p)
    pc = world.emit("payments", "payment.captured", sid,
                    _odata(sid, payment_id="pay-" + sid), sr["event_id"], override=p_p)
    sc = world.emit("shipping", "shipment.created", sid,
                    _odata(sid, shipment_id="shp-" + sid, carrier="dhl"), pc["event_id"],
                    override=s_p)
    failed = world.emit("shipping", "shipment.failed", sid,
                        _odata(sid, shipment_id="shp-" + sid, reason="label_error"),
                        pc["event_id"], override=s_p)
    refund = None
    if not drop_refund:
        refund = world.emit("payments", "payment.refunded", sid,
                            _odata(sid, payment_id="pay-" + sid), failed["event_id"], override=p_p)
    release = world.emit("inventory", "stock.released", sid,
                         _odata(sid, hold_id="hold-" + sid),
                         refund["event_id"] if refund else "missing-refund-" + sid,
                         override=i_p)
    if not drop_ship_cancel:
        world.emit("shipping", "shipment.cancelled", sid,
                   _odata(sid, shipment_id="shp-" + sid), release["event_id"], override=s_p)
    cancel = world.emit("orders", "order.cancelled", sid,
                        _odata(sid, reason="shipment_failed"), failed["event_id"], override=o_p)
    if duplicate_cancel:
        world.emit_dup(cancel)
    if late_confirmed:
        world.emit("orders", "order.confirmed", sid,
                   _odata(sid, confirmed_at=BASE_TS), sc["event_id"], override=o_p)


def fence(world, sid, topic):
    o_p = world.partition("orders", sid)
    p_p = world.partition("payments", sid)
    i_p = world.partition("inventory", sid)
    s_p = world.partition("shipping", sid)
    if topic == "orders":
        o_p = world.fence_partition("orders")
        created = world.emit("orders", "order.created", sid, _odata(sid), "init",
                             override=o_p, producer="order-svc-A", epoch=0)
        pa = world.emit("payments", "payment.authorized", sid,
                        _odata(sid, payment_id="pay-" + sid, method="card"), created["event_id"],
                        override=p_p)
        sr = world.emit("inventory", "stock.reserved", sid,
                        _odata(sid, hold_id="hold-" + sid, sku="SKU-9", qty=1), pa["event_id"],
                        override=i_p)
        pc = world.emit("payments", "payment.captured", sid,
                        _odata(sid, payment_id="pay-" + sid), sr["event_id"], override=p_p)
        sc = world.emit("shipping", "shipment.created", sid,
                        _odata(sid, shipment_id="shp-" + sid, carrier="dhl"), pc["event_id"],
                        override=s_p)
        oc = world.emit("orders", "order.confirmed", sid,
                        _odata(sid, confirmed_at=BASE_TS), sc["event_id"],
                        override=o_p, producer="order-svc-B", epoch=1)
        world.emit("orders", "order.cancelled", sid, _odata(sid, reason="stale"),
                   oc["event_id"], override=o_p, producer="order-svc-A", epoch=0)
    else:  # payments fencing
        created = world.emit("orders", "order.created", sid, _odata(sid), "init", override=o_p)
        pa = world.emit("payments", "payment.authorized", sid,
                        _odata(sid, payment_id="pay-" + sid, method="card"), created["event_id"],
                        override=p_p, producer="pay-svc-A", epoch=0)
        sr = world.emit("inventory", "stock.reserved", sid,
                        _odata(sid, hold_id="hold-" + sid, sku="SKU-9", qty=1), pa["event_id"],
                        override=i_p)
        pc = world.emit("payments", "payment.captured", sid,
                        _odata(sid, payment_id="pay-" + sid), sr["event_id"],
                        override=p_p, producer="pay-svc-B", epoch=1)
        sc = world.emit("shipping", "shipment.created", sid,
                        _odata(sid, shipment_id="shp-" + sid, carrier="dhl"), pc["event_id"],
                        override=s_p)
        oc = world.emit("orders", "order.confirmed", sid,
                        _odata(sid, confirmed_at=BASE_TS), sc["event_id"], override=o_p)
        world.emit("payments", "payment.refunded", sid,
                   _odata(sid, payment_id="pay-" + sid), oc["event_id"],
                   override=p_p, producer="pay-svc-A", epoch=0)


def aborted_payment_flow(world, sid, txn_id):
    o_p = world.partition("orders", sid)
    p_p = world.partition("payments", sid)
    i_p = world.partition("inventory", sid)
    created = world.emit("orders", "order.created", sid, _odata(sid), "init", override=o_p)
    world.emit("payments", "payment.authorized", sid,
               _odata(sid, payment_id="pay-" + sid, method="card"), created["event_id"],
               override=p_p)
    world.emit("inventory", "stock.reserved", sid,
               _odata(sid, hold_id="hold-" + sid, sku="SKU-9", qty=1), created["event_id"],
               override=i_p)
    world.emit("payments", "payment.captured", sid,
               _odata(sid, payment_id="pay-" + sid), created["event_id"], override=p_p)
    mark_aborted(world, sid, txn_id, {"payment.authorized", "stock.reserved", "payment.captured"})


def mark_aborted(world, sid, txn_id, events):
    for rec in world.by_saga[sid]:
        if rec["event"] in events:
            rec["txn_id"] = txn_id
            world.aborted.append({
                "txn_id": txn_id, "topic": rec["topic"], "partition": rec["partition"],
                "producer_id": rec["producer_id"], "epoch": rec["epoch"],
            })


def inprogress(world, sid, nsteps):
    o_p = world.partition("orders", sid)
    p_p = world.partition("payments", sid)
    i_p = world.partition("inventory", sid)
    s_p = world.partition("shipping", sid)
    created = world.emit("orders", "order.created", sid, _odata(sid), "init", override=o_p)
    if nsteps >= 2:
        pa = world.emit("payments", "payment.authorized", sid,
                        _odata(sid, payment_id="pay-" + sid, method="card"), created["event_id"],
                        override=p_p)
    if nsteps >= 3:
        sr = world.emit("inventory", "stock.reserved", sid,
                        _odata(sid, hold_id="hold-" + sid, sku="SKU-9", qty=1), pa["event_id"],
                        override=i_p)
    if nsteps >= 4:
        pc = world.emit("payments", "payment.captured", sid,
                        _odata(sid, payment_id="pay-" + sid), sr["event_id"], override=p_p)
    if nsteps >= 5:
        world.emit("shipping", "shipment.created", sid,
                   _odata(sid, shipment_id="shp-" + sid, carrier="dhl"), pc["event_id"],
                   override=s_p)


def orphans(world):
    world.emit("payments", "payment.authorized", None,
               {"payment_id": "pay-orphan-1", "amount": 5.00, "method": "card"}, "init")
    world.emit("inventory", "stock.reserved", None,
               {"hold_id": "hold-orphan-1", "sku": "SKU-X", "qty": 2}, "init")
    world.emit("shipping", "shipment.created", None,
               {"shipment_id": "shp-orphan-1", "carrier": "ups"}, "init")
    world.emit("payments", "payment.refunded", None,
               {"payment_id": "pay-orphan-2", "amount": 12.00}, "init")


# ---------------------------------------------------------------------------
# Post-pass transforms
# ---------------------------------------------------------------------------

def corrupt_offset_equal(world, sid, victim_event, partner_event=None):
    """Force OFFSET_ORDER_VIOLATION: give a record the same offset as another
    record in the same partition that precedes it in file order."""
    partner = partner_event or victim_event
    partner_recs = [r for r in world.by_saga[sid] if r["event"] == partner]
    victim_recs = [r for r in world.by_saga[sid] if r["event"] == victim_event]
    if not partner_recs or not victim_recs:
        raise AssertionError("%s: missing records for offset corruption" % sid)
    donor = min(partner_recs, key=lambda r: r["offset"])
    victim = max(victim_recs, key=lambda r: r["offset"])
    if victim["event_id"] == donor["event_id"]:
        raise AssertionError("%s: cannot corrupt against itself" % sid)
    victim["offset"] = donor["offset"]


def apply_compaction(world, sids):
    """Partial log compaction: for each saga, keep only the latest record of the
    compacted `orders` topic (records are keyed by order_id)."""
    for sid in sids:
        orders_recs = sorted([r for r in world.by_saga[sid] if r["topic"] == "orders"],
                             key=lambda r: r["offset"])
        for rec in orders_recs[:-1]:
            world.remove(rec["event_id"])


# ---------------------------------------------------------------------------
# Materialisation
# ---------------------------------------------------------------------------

GARBAGE = {
    "orders": ["this is not a json record", "{", '{"v":1}', "[]"],
    "payments": ['{"v":1,"event":"nope"}'],
    "inventory": [],
    "shipping": [],
}


def write_instance(world, data_dir):
    os.makedirs(data_dir, exist_ok=True)
    by_topic = defaultdict(list)
    for rec in world.records:
        by_topic[rec["topic"]].append(rec)
    for topic in TOPICS:
        recs = sorted(by_topic[topic], key=lambda r: (r["partition"], r["offset"]))
        lines = [json.dumps(r, sort_keys=True) for r in recs]
        lines.extend(GARBAGE[topic])
        lines.append("")
        with open(os.path.join(data_dir, topic + ".log"), "w", encoding="utf-8") as fh:
            fh.write("\n".join(lines))
    meta = {
        "cluster": "prod-east",
        "brokers": 9,
        "aborted_transactions": world.aborted,
    }
    with open(os.path.join(data_dir, "kafka_metadata.json"), "w", encoding="utf-8") as fh:
        json.dump(meta, fh, indent=2, sort_keys=True)


# ---------------------------------------------------------------------------
# Manifest of expected per-saga outcomes (status, blocked_on, reason, anomalies)
# ---------------------------------------------------------------------------

EXPECTED = {
    "ORD-H1": ("CONFIRMED", None, None, []),
    "ORD-H2": ("CONFIRMED", None, None, []),
    "ORD-H3": ("CONFIRMED", None, None, []),
    "ORD-H4": ("DELETED", None, None, []),
    "ORD-H5": ("AMBIGUOUS", None, "COMPENSATION_AFTER_CONFIRMED", []),
    "ORD-H6": ("CONFIRMED", None, None, ["COMPACTION_HOLE"]),
    "ORD-H7": ("CONFIRMED", None, None, ["DUPLICATE_SUPERSEDED"]),
    "ORD-H8": ("CONFIRMED", None, None, ["DUPLICATE_SUPERSEDED"]),
    "ORD-H9": ("CONFIRMED", None, None, []),
    "ORD-H10": ("IN_PROGRESS", "order.confirmed", None, []),
    "ORD-P1": ("COMPENSATED", None, None, []),
    "ORD-P2": ("COMPENSATING", None, None, []),
    "ORD-P3": ("COMPENSATED", None, None, []),
    "ORD-P4": ("COMPENSATED", None, None, []),
    "ORD-R1": ("CONFIRMED", None, None, []),
    "ORD-O1": ("COMPENSATED", None, None, []),
    "ORD-O2": ("COMPENSATING", None, None, []),
    "ORD-O3": ("COMPENSATED", None, None, []),
    "ORD-O4": ("COMPENSATING", None, None, []),
    "ORD-S1": ("COMPENSATED", None, None, []),
    "ORD-S2": ("COMPENSATING", None, None, []),
    "ORD-M1": ("AMBIGUOUS", None, "CAUSAL_LINK_MISSING", ["CAUSAL_LINK_MISSING"]),
    "ORD-C1a": ("CONFIRMED", None, None, []),
    "ORD-C1b": ("CONFIRMED", None, None, []),
    "ORD-C2": ("CONFIRMED", None, None,
               ["COMPACTION_HOLE", "DUPLICATE_SUPERSEDED", "LATE_RETRY_IGNORED"]),
    "ORD-C3": ("COMPENSATED", None, None, ["DUPLICATE_SUPERSEDED"]),
    "ORD-F1": ("CONFIRMED", None, None, ["FENCED_RECORDS_DROPPED"]),
    "ORD-F2": ("CONFIRMED", None, None, ["FENCED_RECORDS_DROPPED"]),
    "ORD-A1": ("IN_PROGRESS", "payment.authorized", None, ["ABORTED_TXN_DROPPED"]),
    "ORD-A2": ("COMPENSATING", None, None, ["ABORTED_TXN_DROPPED"]),
    "ORD-IP1": ("IN_PROGRESS", "stock.reserved", None, []),
    "ORD-IP2": ("IN_PROGRESS", "payment.authorized", None, []),
    "ORD-IP3": ("IN_PROGRESS", "order.confirmed", None, []),
}

DISCARD_EXPECT = {
    "ORD-H7": {"DUPLICATE": 1},
    "ORD-H8": {"IDEMPOTENCY_SUPERSEDED": 1},
    "ORD-H9": {"OFFSET_ORDER_VIOLATION": 1},
    "ORD-H10": {"OFFSET_ORDER_VIOLATION": 1},
    "ORD-P3": {"COMPENSATION_PRECEDENCE": 2},
    "ORD-P4": {"COMPENSATION_PRECEDENCE": 1},
    "ORD-C2": {"IDEMPOTENCY_SUPERSEDED": 1, "LATE_RETRY": 1},
    "ORD-C3": {"DUPLICATE": 1, "COMPENSATION_PRECEDENCE": 1},
    "ORD-F1": {"FENCED_PRODUCER": 1},
    "ORD-F2": {"FENCED_PRODUCER": 1},
    "ORD-A1": {"ABORTED_TRANSACTION": 3},
    "ORD-A2": {"ABORTED_TRANSACTION": 1},
}


def assemble(seed):
    world = SagaWorld(seed)
    h1 = happy_chain(world, "ORD-H1")
    h1_parts = world.saga_partitions("ORD-H1")
    happy_chain(world, "ORD-H2", share=h1_parts)
    happy_chain(world, "ORD-H3", share={"shipping": h1_parts["shipping"]})

    oc4 = happy_chain(world, "ORD-H4")
    world.emit("orders", "order.deleted", "ORD-H4",
               _odata("ORD-H4", deleted_at=BASE_TS), oc4["oc"]["event_id"],
               override=world.saga_partitions("ORD-H4")["orders"], tombstone=True)
    happy_chain(world, "ORD-H5", stray_refund=True)
    happy_chain(world, "ORD-H6")
    happy_chain(world, "ORD-H7", duplicate_created=True)
    happy_chain(world, "ORD-H8", pay_idem_dup=True)
    happy_chain(world, "ORD-H9", cap_dup_eid=True)
    happy_chain(world, "ORD-H10")

    payfail(world, "ORD-P1")
    payfail(world, "ORD-P2", drop_cancel=True)
    late_events = [
        ("stock.reserved", _odata("ORD-P3", hold_id="hold-ORD-P3", sku="SKU-9", qty=1),
         "late", None),
        ("payment.captured", _odata("ORD-P3", payment_id="pay-ORD-P3"), "late", None),
    ]
    payfail(world, "ORD-P3", late_events=late_events)
    payfail(world, "ORD-P4", retry_after_fail=True)
    retryable_success(world, "ORD-R1")

    oos(world, "ORD-O1")
    oos(world, "ORD-O2", drop_refund=True)
    oos(world, "ORD-O3", partial=True)
    oos(world, "ORD-O4", partial=True, drop_cancel=True)

    shipfail(world, "ORD-S1")
    shipfail(world, "ORD-S2", drop_ship_cancel=True)
    shipfail(world, "ORD-M1", drop_refund=True)

    c1a = happy_chain(world, "ORD-C1a")
    happy_chain(world, "ORD-C1b", share=world.saga_partitions("ORD-C1a"))
    happy_chain(world, "ORD-C2", pay_idem_dup=True, late_events=[
        ("payment.captured", _odata("ORD-C2", payment_id="pay-ORD-C2"), "late", None)])
    shipfail(world, "ORD-C3", late_confirmed=True, duplicate_cancel=True)

    fence(world, "ORD-F1", "orders")
    fence(world, "ORD-F2", "payments")

    aborted_payment_flow(world, "ORD-A1", "txn-abrt-1")
    shipfail(world, "ORD-A2")
    mark_aborted(world, "ORD-A2", "txn-abrt-2", {"order.cancelled"})

    inprogress(world, "ORD-IP1", 2)
    inprogress(world, "ORD-IP2", 1)
    inprogress(world, "ORD-IP3", 5)

    orphans(world)

    # --- post-passes --------------------------------------------------------
    corrupt_offset_equal(world, "ORD-H9", "payment.captured")
    corrupt_offset_equal(world, "ORD-H10", "order.confirmed", partner_event="order.created")
    apply_compaction(world, {"ORD-H6", "ORD-C2"})

    return world


def _saga_by_id(result):
    return {s["saga_id"]: s for s in result["recovered_sagas"]}


def check_manifest(result):
    sagas = _saga_by_id(result)
    missing = set(EXPECTED) - set(sagas)
    if missing:
        raise AssertionError("sagas missing from output: %s" % sorted(missing))
    for sid, (status, blocked_on, reason, anomalies) in EXPECTED.items():
        s = sagas[sid]
        if s["status"] != status:
            raise AssertionError("%s: status %s != %s" % (sid, s["status"], status))
        if s["blocked_on"] != blocked_on:
            raise AssertionError("%s: blocked_on %r != %r" % (sid, s["blocked_on"], blocked_on))
        if s["ambiguous_reason"] != reason:
            raise AssertionError("%s: ambiguous_reason %r != %r" % (sid, s["ambiguous_reason"], reason))
        if s["anomalies"] != anomalies:
            raise AssertionError("%s: anomalies %r != %r" % (sid, s["anomalies"], anomalies))
    for sid, expected in DISCARD_EXPECT.items():
        got = Counter(d["reason"] for d in sagas[sid]["events_discarded"])
        if dict(got) != expected:
            raise AssertionError("%s: discards %r != %r" % (sid, dict(got), expected))

    summary = result["summary"]
    applied = summary["records_applied"]
    discarded = sum(summary["records_discarded_by_reason"].values())
    if applied + discarded != summary["record_count"]:
        raise AssertionError("summary arithmetic: %d + %d != %d"
                             % (applied, discarded, summary["record_count"]))
    expected_saga_count = len(EXPECTED)
    if summary["saga_count"] != expected_saga_count:
        raise AssertionError("saga_count %d != %d" % (summary["saga_count"], expected_saga_count))
    if summary["by_status"] != {k: sum(1 for v in EXPECTED.values() if v[0] == k)
                                for k in ["CONFIRMED", "COMPENSATED", "COMPENSATING",
                                          "IN_PROGRESS", "AMBIGUOUS", "DELETED"]}:
        raise AssertionError("by_status does not match manifest")
    return True


def sensitivity_check(world, data_dir):
    """Prove the output depends on the input: drop one saga's confirmation and
    verify its status changes."""
    with tempfile.TemporaryDirectory() as tmp:
        src = os.path.join(tmp, "mut")
        shutil.copytree(data_dir, src)
        target = None
        for rec in world.by_saga["ORD-H1"]:
            if rec["event"] == "order.confirmed":
                target = rec
        if target is None:
            raise AssertionError("ORD-H1 confirmation not found")
        log = os.path.join(src, "orders.log")
        with open(log, "r", encoding="utf-8") as fh:
            lines = fh.readlines()
        lines = [ln for ln in lines if '"event_id": "%s"' % target["event_id"] not in ln]
        with open(log, "w", encoding="utf-8") as fh:
            fh.writelines(lines)
        mutated = recover(src)
        status = _saga_by_id(mutated)["ORD-H1"]["status"]
        if status == "CONFIRMED":
            raise AssertionError("sensitivity check failed: status unchanged after record removal")
    return True


def main():
    ap = argparse.ArgumentParser(description="Generate a Project Thanos task instance.")
    ap.add_argument("--seed", type=int, default=20260606)
    ap.add_argument("--data-dir", default="environment/data")
    ap.add_argument("--expected", default="tests/expected/recovery.json")
    args = ap.parse_args()

    world = assemble(args.seed)
    write_instance(world, args.data_dir)

    first = recover(args.data_dir)
    second = recover(args.data_dir)
    if first != second:
        raise AssertionError("recovery is not deterministic across runs")

    check_manifest(first)
    sensitivity_check(world, args.data_dir)

    os.makedirs(os.path.dirname(args.expected), exist_ok=True)
    with open(args.expected, "w", encoding="utf-8") as fh:
        json.dump(first, fh, indent=2, sort_keys=True)

    summary = first["summary"]
    print("ok: %d sagas, %d records applied, %d discarded, %d invalid" % (
        summary["saga_count"], summary["records_applied"],
        sum(summary["records_discarded_by_reason"].values()),
        summary["records_discarded_by_reason"]["INVALID_SCHEMA"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
