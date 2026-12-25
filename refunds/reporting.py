"""Incremental export and two named support queries. No arbitrary SQL endpoint."""

from collections import Counter

import duckdb
import pyarrow as pa
from deltalake import CommitProperties, DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

# This metric counts receipts without a current passing inspection. A passing
# inspection alone says nothing about refund limits or earlier shipping steps.
COHORT = """
WITH per_order AS (
    SELECT order_id,
        max(tick) FILTER (WHERE kind='received') AS receipt,
        max(tick) FILTER (WHERE kind='inspection_passed') AS passed,
        max(tick) FILTER (WHERE kind='inspection_failed') AS failed,
        sum(refund_cents) AS cents,
        count(*) AS event_count
    FROM history
    GROUP BY order_id
)
SELECT count(*) AS orders, sum(event_count) AS events,
    count(*) FILTER (WHERE receipt IS NOT NULL AND
        (passed IS NULL OR passed < receipt OR failed > passed)) AS needs_inspection,
    count(*) FILTER (WHERE cents > 0) AS refunded, sum(cents) AS refunded_cents
FROM per_order
"""


def snapshot(ledger, version=None):
    table = DeltaTable(ledger.delta, version=version)
    history = table.history(limit=1) if version is None else table.history()
    commit = next(c for c in history if c["version"] == table.version())
    if commit.get("source_token") != ledger.source:
        raise ValueError("Delta log and operational ledger have different origins.")
    checkpoint = int(commit["last_seq"])
    row = ledger.db.execute("SELECT revision FROM events WHERE seq=?", (checkpoint,)).fetchone()
    if row is None or row[0] != commit.get("last_revision"):
        raise ValueError("Event history diverged. Reconcile sources before rebuilding Delta.")
    return table, checkpoint


def publish(ledger):
    """Keep the high-water mark in the same Delta commit as its data."""
    with ledger.db as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            _, checkpoint = snapshot(ledger)
        except TableNotFoundError:
            checkpoint = 0
        rows = db.execute("SELECT * FROM events WHERE seq > ? ORDER BY seq", (checkpoint,))
        batch = pa.Table.from_pylist([dict(row) for row in rows])
        if batch.num_rows:
            metadata = {"source_token": ledger.source,
                        "last_seq": str(batch["seq"][-1].as_py()),
                        "last_revision": batch["revision"][-1].as_py()}
            write_deltalake(ledger.delta, batch, mode="append",
                             commit_properties=CommitProperties(custom_metadata=metadata))
        return batch.num_rows


def summarize(table):
    with duckdb.connect(config={"threads": 2}) as connection:
        connection.register("history", table.to_pyarrow_dataset())
        result = connection.execute(COHORT)
        return dict(zip([column[0] for column in result.description], result.fetchone()))


class Gateway:
    """One in-process session. Each agent has its own request and scan quotas."""
    def __init__(self, ledger, max_scans=2, max_calls=50):
        self.ledger = ledger
        self.max_scans = max_scans
        self.max_calls = max_calls
        self.calls, self.scans, self.hits = Counter(), Counter(), Counter()
        self.cache = {}

    def ask(self, agent, intent, order_id=None):
        if self.calls[agent] >= self.max_calls:
            raise PermissionError("Request quota exhausted.")
        self.calls[agent] += 1
        if intent == "status" and order_id is not None:
            return self.ledger.status(order_id)
        if intent != "cohort" or order_id is not None:
            raise ValueError("Expected status(order_id) or cohort().")
        table, _ = snapshot(self.ledger)
        cached = self.cache.get(agent)
        if cached and cached["version"] == table.version():
            self.hits[agent] += 1
            return cached.copy()
        if self.scans[agent] >= self.max_scans:
            raise PermissionError("Cold scan quota exhausted.")
        self.scans[agent] += 1
        self.cache[agent] = dict(summarize(table), version=table.version())
        return self.cache[agent].copy()
