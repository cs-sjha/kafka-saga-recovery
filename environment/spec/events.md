# Project Thanos — Event Schema & Recovery Specification

This document is the **normative** specification for the `Project Thanos` task.
The reference implementation (`tests/oracle.py`) and the grading expectations
(`tests/expected/recovery.json`) are generated from exactly these rules. If
anything in this document disagrees with the data, the data is correct and this
document has a typo.

---

## 1. Context

`thanos` is a prototype of a distributed **saga orchestration platform**. An
order saga spans four Kafka topics. After a production incident, the platform
lost its in-memory saga state and must **recover** it purely from the append-only
logs left on disk.

You write the recovery program. It reads the logs in `/app/data/` and writes a
single artifact: `/app/out/recovery.json`. Grading compares that artifact
**byte-for-byte** against the expected file (an exact, deterministic function of
the log files). There is no wall clock, no randomness, no hidden state.

## 2. Kafka topology

| Topic      | Partitions | Log compaction |
|------------|-----------|----------------|
| `orders`   | 6         | **yes**        |
| `payments` | 12        | no             |
| `inventory`| 12        | no             |
| `shipping` | 6         | no             |

Each log file (`orders.log`, `payments.log`, `inventory.log`, `shipping.log`)
contains one JSON object per line. The files are the raw partition logs as they
would be read back from disk — they contain whatever was actually written,
including duplicates, stragglers, and corruption. A `kafka_metadata.json`
file describes the cluster and lists the transactions the transaction
coordinator reports as **aborted**.

## 3. Record format

Every record is one JSON object per line:

```json
{
  "v": 1,
  "topic": "payments",
  "partition": 7,
  "offset": 41,
  "producer_id": "pay-svc-01",
  "epoch": 0,
  "txn_id": "txn-0000",
  "event_id": "evt-ORD-1-0042",
  "event": "payment.authorized",
  "ts": 1700000000000,
  "key": "ORD-1",
  "data": { "order_id": "ORD-1", "payment_id": "pay-1", "amount": 99.50, "method": "card" },
  "caused_by": "evt-ORD-1-0041",
  "idem_key": "pay-idem-ORD-1"
}
```

Fields:

- `v` — record format version, always `1`. Anything else is invalid.
- `topic`, `partition`, `offset` — Kafka coordinates. Offsets are unique per
  partition and normally increase down the file.
- `producer_id`, `epoch` — the producing application and its fencing epoch.
  Epoch `0` is the original generation; a failover producer starts at epoch `1`.
- `txn_id` — the producer transaction id. Normal records carry a benign
  transaction id; aborted transactions are named in `kafka_metadata.json`.
- `event_id` — a globally unique id for this occurrence.
- `event` — one of the event types in §4.
- `ts` — wall-clock timestamp in ms. **Advisory only.** Cross-service ordering
  is established by `caused_by`, never by timestamps (timestamps on different
  machines are not comparable).
- `key` — the Kafka record key.
- `data` — a free-form JSON object. For saga events it carries `order_id`
  plus domain fields. A small number of records (orphans/decoys) lack
  `order_id` entirely.
- `caused_by` — the `event_id` of the causal parent, or `"init"` for a
  saga root (`order.created`).
- `idem_key` — optional. When present, it is the idempotency key of a payment
  attempt: two records with the same `idem_key` are retries of the **same**
  operation.

## 4. Event taxonomy

Every event type has a **fixed topic** and a **saga position**. The position is
the order in which the events of one saga are *meant* to be processed; it never
varies between sagas.

### 4.1 Forward events (happy path, in position order)

| Position | Event              | Topic      |
|---------:|--------------------|------------|
| 0.0      | `order.created`    | `orders`   |
| 1.0      | `payment.authorized`| `payments` |
| 2.0      | `stock.reserved`   | `inventory`|
| 3.0      | `payment.captured` | `payments` |
| 4.0      | `shipment.created` | `shipping` |
| 5.0      | `order.confirmed`  | `orders`   |

### 4.2 Failure events

| Position | Event               | Topic      | Caused by          |
|---------:|---------------------|------------|--------------------|
| 1.5      | `payment.failed`    | `payments` | `order.created`    |
| 2.5      | `stock.out_of_stock`| `inventory`| `payment.authorized`|
| 4.5      | `shipment.failed`   | `shipping` | `payment.captured` |

`payment.failed` may carry `data.retryable`. A retryable failure (`true`) is a
transient timeout and a retry may follow; a non-retryable (or absent) failure
is **terminal** — the saga must compensate.

### 4.3 Compensation events

| Position | Event                | Topic      |
|---------:|----------------------|------------|
| 5.5      | `payment.refunded`   | `payments` |
| 6.5      | `stock.released`     | `inventory`|
| 7.5      | `shipment.cancelled` | `shipping` |
| 8.5      | `order.cancelled`    | `orders`   |

### 4.4 Deletion

| Position | Event           | Topic   |
|---------:|-----------------|---------|
| 9.5      | `order.deleted` | `orders`|

`order.deleted` may be a tombstone record (`"tombstone": true`). It is the
authoritative end-of-life for an order and overrides every other signal.

## 5. Causality

Except for the root (`order.created`, `caused_by: "init"`), every record names
its causal parent in `caused_by`. The parent is a record that *should exist*
somewhere in the logs. When it does not exist, the link is broken and the
recovery must say so:

- The parent is **compacted away** (its topic is log-compacted and the record
  physically no longer exists) → `COMPACTION_HOLE`.
- The parent was dropped, fenced, aborted, or was never written → the applied
  record has a **dangling** causal link → `CAUSAL_LINK_MISSING`.

## 6. Compaction semantics

`orders` is log-compacted and keyed by `key` (= `order_id`). Log compaction
removes **older** records for the same key, keeping only the newest per key.
In these logs, compaction has already happened for a *subset* of sagas: their
older `orders` records are physically absent. It is not a per-record drop, so
compaction never produces a `DUPLICATE`/`LATE_RETRY` — the record simply does
not exist.

## 7. Aborted transactions

`kafka_metadata.json`:

```json
{
  "cluster": "prod-east",
  "brokers": 9,
  "aborted_transactions": [
    { "txn_id": "txn-abrt-1", "topic": "payments", "partition": 7,
      "producer_id": "pay-svc-01", "epoch": 0 }
  ]
}
```

A record whose `(txn_id, topic, partition, producer_id, epoch)` tuple appears
in `aborted_transactions` was never committed and is **invisible**. Discard it
(`ABORTED_TRANSACTION`). Aborted records also do not satisfy other records'
causal links: a `caused_by` that points at an aborted record is a dangling link.

## 8. The recovery algorithm

### Stage 0 — read and validate

Parse every line of the four `.log` files. Blank lines are ignored. A line that
is not a valid record (`INVALID_SCHEMA`) is counted but contributes nothing.

Valid records are keyed by `event_id` into the *visible* log set
(`full_log`), excluding aborted records.

### Stage 1 — per-partition mechanical sanitisation (in this order)

For each `(topic, partition)`, sort records by offset (stable — ties keep file
order) and walk them. The **first** record to trigger any of these rules is the
one that is dropped; the winner is declared for exactly one reason:

1. `ABORTED_TRANSACTION` — the record's txn tuple is listed in the metadata.
2. `FENCED_PRODUCER` — producer-epoch fencing. Once a partition contains any
   record with `epoch > 0` (a failover), the *boundary* is the smallest offset
   carrying `epoch > 0`. Every record in that partition with `epoch < max epoch`
   at an offset **at or after** the boundary is a fenced straggler from the old
   generation and is discarded. Epoch-0 records before the boundary survive.
3. `OFFSET_ORDER_VIOLATION` — the record's offset is **not greater than** the
   highest offset seen so far in that partition. (Duplicate/regressed offsets —
   the two records share the same offset in the file; the later one loses.)
4. `DUPLICATE` — the same `event_id` appears a second time in the same
   partition.

The stage-1 winner is attributed to its saga when it has an `order_id`.

### Stage 2 — per-saga recovery

Group the surviving records by `data.order_id`. Records without an `order_id`
are dropped with `NO_ORDER_REF`. Each saga is then processed independently:

1. **Idempotency resolution.** Records sharing an `idem_key` are attempts of
   the same operation. Keep the *last* by `(topic rank, partition, offset)`;
   drop the others as `IDEMPOTENCY_SUPERSEDED`. (Downstream records always
   reference the kept attempt — that is how the data is authored.)
2. **Failure analysis.** A terminal failure is a `FAILURE` record with
   `retryable != true`. A retryable `payment.failed` (`retryable: true`) is
   *not* a failure.
3. **Saga scan** — process the saga's records by `(position, topic rank,
   partition, offset)`:
   - *Forward* events, in precedence order:
     1. `COMPENSATION_PRECEDENCE` — `caused_by` points at a **terminal**
        failure of this saga (a retry caused by a terminal failure).
     2. *Legit retry* — `caused_by` points at a **retryable** failure of this
        saga. Applied (a new attempt after a transient failure).
     3. `COMPENSATION_PRECEDENCE` — a terminal failure exists and this event's
        position is **after** the failure's position (a forward step that
        landed after the saga already failed).
     4. `LATE_RETRY` — the same forward event type was already applied and no
        rule above fired (an unexplained duplicate attempt).
     5. otherwise **applied**.
   - *Failure* events are always applied.
   - *Compensation* events are applied (a second compensation of the same type
     is `LATE_RETRY`).
   - `order.deleted` is applied.

### Stage 3 — classify each saga

Anomalies (informative, never change the status):

- `COMPACTION_HOLE` — an applied record's causal parent was compacted away
  (parent's topic is log-compacted and the parent is absent from `full_log`).
- `CAUSAL_LINK_MISSING` — an applied record has a dangling causal link, or
  a record was dropped for a reason that flags a linkage problem.
- `FENCED_RECORDS_DROPPED` — records discarded as `FENCED_PRODUCER`.
- `ABORTED_TXN_DROPPED` — records discarded as `ABORTED_TRANSACTION`.
- `LATE_RETRY_IGNORED` — records discarded as `LATE_RETRY`.
- `DUPLICATE_SUPERSEDED` — records discarded as `DUPLICATE` or
  `IDEMPOTENCY_SUPERSEDED`.

Status is decided by the first matching rule:

1. `DELETED` — `order.deleted` applied.
2. `AMBIGUOUS` (reason `CAUSAL_LINK_MISSING`) — any applied record dangles.
3. `CONFIRMED` — `order.confirmed` applied and no compensation was applied;
   else `AMBIGUOUS` (reason `COMPENSATION_AFTER_CONFIRMED`).
4. A terminal failure was applied → `COMPENSATED` if every required
   compensation (§4.2 matrix below) was applied, otherwise `COMPENSATING`.
5. Compensations applied but no failure → `AMBIGUOUS`
   (`CAUSAL_LINK_MISSING`).
6. Otherwise `IN_PROGRESS` with `blocked_on` = the causal step the saga is
   waiting on (see §9).

Required compensation per terminal failure:

| Failure               | Required compensations                                       |
|-----------------------|--------------------------------------------------------------|
| `payment.failed`      | `order.cancelled`                                            |
| `stock.out_of_stock`  | `payment.refunded`, `order.cancelled`                        |
|  + `partial_reservation: true` | `payment.refunded`, `stock.released`, `order.cancelled` |
| `shipment.failed`     | `payment.refunded`, `stock.released`, `shipment.cancelled`, `order.cancelled` |

## 9. `blocked_on`

Only set for `IN_PROGRESS`. It is the forward step the saga is causally waiting
on:

- if any applied forward/failure event is blocked on a compacted parent,
  `blocked_on` is that missing parent's type;
- otherwise it is the first forward step that has not been applied
  (the step immediately after the furthest applied forward event).

`blocked_on` is `null` for every other status.

## 10. Entities

Each saga reports the four entities (order, payment, inventory, shipment):

- `entity_id` — `saga_id` for order; the `data` field of the *latest* applied
  event of the relevant group (`payment_id`, `hold_id`, `shipment_id`), or
  `null`.
- `state` — derived from applied events with the following precedence:

  - order: `deleted` > `cancelled` > `confirmed` > `created` > `none`
  - payment: `refunded` > `captured` > `authorized` > `failed` > `none`
  - inventory: `released` > `reserved` > `none`
  - shipment: `cancelled` > `created` > `none`

## 11. Output artifact (`/app/out/recovery.json`)

```jsonc
{
  "schema_version": "1.0",
  "recovered_sagas": [
    {
      "saga_id": "ORD-H1",
      "status": "CONFIRMED",
      "blocked_on": null,
      "ambiguous_reason": null,
      "anomalies": [],
      "entities": { "order": {...}, "payment": {...}, "inventory": {...}, "shipment": {...} },
      "events_applied": [
        { "event_id": "...", "event": "...", "topic": "...", "partition": 0,
          "offset": 0, "producer_id": "...", "epoch": 0, "idem_key": null,
          "ts": 1700000000000, "caused_by": "...", "data": {...} }
      ],
      "events_discarded": [
        { "event_id": "...", "event": "...", "reason": "DUPLICATE" }
      ]
    }
  ],
  "summary": {
    "saga_count": 33,
    "by_status": { "CONFIRMED": 13, "COMPENSATED": 7, "COMPENSATING": 5,
                   "IN_PROGRESS": 5, "AMBIGUOUS": 2, "DELETED": 1 },
    "record_count": 216,
    "records_applied": 190,
    "records_discarded_by_reason": { "INVALID_SCHEMA": 5, "ABORTED_TRANSACTION": 4, /* ... */ },
    "compaction_holes": 2
  }
}
```

Rules for the artifact:

- Sagas are sorted by `saga_id` (lexicographic).
- Within a saga, `events_applied` and `events_discarded` are sorted by saga
  position (then topic rank, then partition, then offset).
- Every applied event echoes exactly the fields listed above. `idem_key` is
  `null` when absent. `ts` is echoed verbatim from the record.
- `records_discarded_by_reason` lists every discard reason, including
  `INVALID_SCHEMA` and `NO_ORDER_REF`.
- Accounting must hold: `records_applied` + sum of all discard reasons =
  `record_count`.

`tests/recovery.schema.json` is a full JSON Schema for this document and is a
useful self-check while developing.
