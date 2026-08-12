# Project Thanos — saga state recovery

## Situation

`thanos` is a distributed order-processing platform. Orders are executed as
Kafka-backed **sagas**: a single order travels across four topics
(`orders`, `payments`, `inventory`, `shipping`), and the services pass control
from one step to the next by emitting events. After a production incident the
platform's in-memory saga state was wiped. The Kafka logs survived. Your job is
to write a program that reconstructs the final state of every saga **only** from
the log files.

The recovery is graded against an exact, deterministic expected output. There is
no wall clock, no randomness, and no hidden state: the correct output is a pure
function of the files in `/app/data/`.

## What you must build

A program that reads `/app/data/` and writes `/app/out/recovery.json`.

A runnable skeleton is provided at `/app/src/recover.py`. It already handles the
interface (`--data <dir>` and `--out <path>`); fill in the logic. You may use
any language or library available in the container, but the program must write
the artifact when invoked as:

```
python3 /app/src/recover.py --data /app/data --out /app/out/recovery.json
```

## Input

`/app/data/` contains:

- `orders.log`, `payments.log`, `inventory.log`, `shipping.log` — one JSON
  record per line. These are the raw partition logs: they contain duplicates,
  out-of-order offsets, fenced stragglers, records of aborted transactions,
  late retries, and compaction holes. Some lines are corrupted or blank.
- `kafka_metadata.json` — cluster metadata, including the list of **aborted
  transactions**.

## Output

`/app/out/recovery.json` must be the recovery of every saga, plus a summary.
The full, normative rules are in `/app/spec/events.md` (§8 algorithm, §11 output
format). The short version:

1. **Discard** records in this precedence order:
   `INVALID_SCHEMA` → `ABORTED_TRANSACTION` (txn listed in metadata) →
   `FENCED_PRODUCER` (stale producer after an epoch failover) →
   `OFFSET_ORDER_VIOLATION` (offset not strictly increasing in its partition) →
   `DUPLICATE` (same `event_id` twice in one partition) →
   `IDEMPOTENCY_SUPERSEDED` (same `idem_key` retry, keep the last attempt) →
   `NO_ORDER_REF` (no `order_id` at all) →
   `COMPENSATION_PRECEDENCE` (forward event after the saga already failed) →
   `LATE_RETRY` (duplicate forward attempt).
2. **Reconstruct** each saga from the surviving records, using `caused_by` for
   causality (timestamps are advisory only) and the fixed event positions for
   in-saga ordering.
3. **Classify** each saga as one of:
   `CONFIRMED`, `COMPENSATED`, `COMPENSATING`, `IN_PROGRESS` (+ `blocked_on`),
   `AMBIGUOUS` (+ `ambiguous_reason`), `DELETED`.
4. Report **anomalies**, **entities**, and per-event `events_applied` /
   `events_discarded` lists, plus a `summary` with exact accounting.

See `/app/spec/events.md` for the status machine, the compensation matrix, the
entity-state precedence, and the exact JSON structure. A JSON Schema for the
artifact is at `/app/spec/recovery.schema.json`.

## Getting started

1. Read `/app/spec/events.md` carefully — it is authoritative.
2. Explore `/app/data/`: pick one saga id and follow its records through the
   four log files.
3. Implement the algorithm in `/app/src/recover.py`.
4. Run it, then sanity-check your output with the JSON Schema and the rules in
   the spec.

## Grading

Grading runs only your artifact `/app/out/recovery.json` and compares it
byte-for-byte with the expected recovery. Your source code is never inspected.
The expected output is produced by the reference implementation from
`spec/events.md`, so a correct implementation needs no guessing.

<!-- harbor-canary 7c0ea23920bc27d83a930c02e1511413 -->
