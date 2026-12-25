# Would you refund both orders?

A support assistant sees a return request, a warehouse receipt and a passing inspection on each order. Each customer paid $84. If the assistant checks three boxes, both customers get a refund. Look at the order of events.

| Order | First | Second | Third | Fourth | First decision |
| --- | --- | --- | --- | --- | --- |
| A17 | Shipped | Return requested | Received | Inspection passed | Issue $84 |
| B42 | Shipped | Return requested | Inspection passed | Received | Hold |

The inspection on B42 happened before the warehouse got the item. In this example I require a new inspection. Retrying A17 adds $0. Once B42 passes a fresh inspection, the two refunds total $168.

Everything here is synthetic, including the $100 automatic approval limit. The assistant is a scripted caller. No payment service, model, cloud account or credit card is involved.

## Run it

From this directory with Python 3.12, install the three pinned libraries and run the replay.

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
python demo.py
python -m unittest -v
```

[results.json](results.json) is the checked output. One test reruns the demo and compares the complete result against that file. To keep the SQLite database and Delta Lake table, choose a fresh directory.

```sh
python demo.py --keep sample
python - <<'PY'
from ledger import Ledger
from reporting import snapshot, summarize
ledger = Ledger("sample")
for row in ledger.db.execute("SELECT order_id, outcome, issued_cents, reason FROM decisions"):
    print(tuple(row))
for version in (0, 1, 2):
    table, checkpoint = snapshot(ledger, version)
    print(version, checkpoint, summarize(table))
ledger.db.close()
PY
```

## How a decision travels

```mermaid
flowchart TD
    E["Return events"] --> L["SQLite ledger"]
    S["Support assistant"] --> G{"Named request"}
    G -->|Order status| L
    G -->|Issue refund| P["Check policy under write lock"]
    P -->|Decision and any refund| L
    L -->|New event IDs| D["Delta Lake on Parquet"]
    G -->|Cohort summary| C{"Version cached?"}
    C -->|Yes| R["Return saved result"]
    C -->|No| B{"Scans remaining?"}
    B -->|Yes| Q["DuckDB via PyArrow"]
    B -->|No| H["Deny query"]
    D --> Q
```

- **Write path.** [ledger.py](ledger.py) orders evidence by event time, represented by integer ticks. Ingestion sequence tracks arrivals separately. Duplicate IDs with identical content are harmless. Reused IDs with changed content or tied timestamps fail. The latest inspection must pass after receipt. A later failure revokes eligibility.
- **Retry safety.** Every request reads current evidence inside a SQLite write transaction. The amount comes from the paid order. A unique partial index allows at most one refund per order. The audit row records the caller, policy version, evidence watermark, reason and amount. An audit write failure rolls back the refund.
- **Reporting.** [reporting.py](reporting.py) appends only new events and stores the last source sequence, event revision and ledger identity in the Delta commit. DuckDB reads the selected version through a PyArrow dataset. The inspection metric counts received orders whose latest passing check is missing, stale or superseded by a failure. It cannot authorize a refund.
- **Traffic limits.** Each agent gets two cold cohort scans and 50 read requests per session. Repeated cohort reads use the latest cached result for that agent and Delta version. A version change forces a fresh scan or a denial. A status lookup reads SQLite directly, so it can see a refund before publication.

## What I measured

| Export | New event rows | Awaiting inspection | Refunded to date |
| --- | ---: | ---: | ---: |
| Initial evidence, v0 | 8 | 1 | $0 |
| First decisions and retry, v1 | 1 | 1 | $84 |
| New inspection and second refund, v2 | 2 | 0 | $168 |
| Repeat export, still v2 | 0 | 0 | $168 |

Twenty identical cohort requests against v0 generated one DuckDB scan and 19 cache hits. A second scan read v1. At v2 the assistant exhausted its scan allowance, and a separate reviewer read the new totals. These are counts from a tiny replay. Each cache hit still checks Delta metadata. No cloud cost or throughput estimate follows from this test.

[The tests](test_refunds.py) also race two SQLite connections, inject an audit failure, replay after reopening the ledger, query old snapshots and check a last-minute inspection failure.

## Where this design stops

A new revision token on every event catches a restored SQLite backup that reuses a published sequence number. If the sources diverge, publication stops. Reconcile the refund history before rebuilding Delta in a fresh directory. This check assumes an append-only ledger and cannot detect arbitrary edits to older rows.

I chose one local writer and one full refund per order so I could test the transaction boundary. The exporter holds the SQLite write lock while it writes one batch. At higher volume I would separate the exporter using a durable outbox, cap batch sizes and measure publication lag. An external payment provider would need an idempotency key and reconciliation after uncertain responses. Corrections after a refund raise a manual-review error here. There is no automated clawback.

This assumes trusted local callers. Agent identities are strings and quotas reset with each gateway instance. A service would need authenticated callers and shared, time-bound quotas. The router chooses by request type. It does not estimate query cost. This run uses local Delta Lake through delta-rs, with no managed Databricks or Snowflake execution.
