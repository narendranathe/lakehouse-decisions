"""An offline refund ledger. All monetary quantities are integer US cents."""

import sqlite3
from pathlib import Path

POLICY = "inspection-v1"
LIMIT = 10_000
STEPS = ("shipped", "return_requested", "received")
CHECKS = ("inspection_passed", "inspection_failed")
REFUND = "refund_issued"

DDL = """
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS source (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1), token TEXT NOT NULL
);
INSERT OR IGNORE INTO source VALUES (1, hex(randomblob(16)));
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY, paid_cents INTEGER NOT NULL CHECK (paid_cents > 0)
) STRICT;
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT UNIQUE NOT NULL,
    revision TEXT NOT NULL DEFAULT (hex(randomblob(16))),
    order_id TEXT NOT NULL REFERENCES orders,
    tick INTEGER NOT NULL CHECK (tick >= 0),
    kind TEXT NOT NULL CHECK (kind IN ('shipped', 'return_requested', 'received',
        'inspection_passed', 'inspection_failed', 'refund_issued')),
    refund_cents INTEGER NOT NULL DEFAULT 0,
    CHECK ((kind = 'refund_issued' AND refund_cents > 0)
        OR (kind <> 'refund_issued' AND refund_cents = 0)),
    UNIQUE (order_id, tick)
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS one_refund ON events(order_id)
    WHERE kind = 'refund_issued';
CREATE TABLE IF NOT EXISTS decisions (
    attempt INTEGER PRIMARY KEY, agent TEXT NOT NULL, order_id TEXT NOT NULL REFERENCES orders,
    tick INTEGER NOT NULL CHECK (tick >= 0), policy TEXT NOT NULL, based_on_seq INTEGER NOT NULL,
    outcome TEXT NOT NULL, reason TEXT NOT NULL, issued_cents INTEGER NOT NULL
) STRICT;
"""


def validate_tick(tick):
    if type(tick) is not int or not 0 <= tick < 2**63:
        raise ValueError("Expected a nonnegative integer tick.")


def evaluate(events, paid):
    """Each physical step occurs once. Only the latest inspection can authorize."""
    if any(row["kind"] == REFUND for row in events):
        return "already_refunded", "A refund is already in the ledger."
    if paid > LIMIT:
        return "hold", "The amount exceeds the $100 automatic refund limit."
    flow = [e["kind"] for e in events if e["kind"] in STEPS]
    if flow != list(STEPS):
        return "hold", "Expected shipment, request and receipt in that order."
    if events[-1]["kind"] != "inspection_passed":
        return "hold", "A passing inspection is required after receipt."
    return "ready", "The returned item passed inspection after receipt."


class Ledger:
    def __init__(self, directory):
        root = Path(directory)
        root.mkdir(parents=True, exist_ok=True)
        self.delta = root / "events.delta"
        self.db = sqlite3.connect(root / "support.sqlite", isolation_level=None, timeout=15)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(DDL)
        self.source = self.db.execute("SELECT token FROM source").fetchone()[0]

    def create_order(self, order_id, paid_cents):
        if type(paid_cents) is not int or not 0 < paid_cents < 2**63:
            raise ValueError("Expected a positive integer amount in cents.")
        self.db.execute("INSERT INTO orders VALUES (?,?)", (order_id, paid_cents))

    def record(self, event_id, order_id, tick, kind):
        """tick represents event time, independent of arrival order."""
        validate_tick(tick)
        if kind not in STEPS + CHECKS or event_id.startswith("refund:"):
            raise ValueError("Only source events are accepted here.")
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            previous = self.db.execute(
                "SELECT order_id,tick,kind FROM events WHERE event_id=?", (event_id,)
            ).fetchone()
            if previous:
                if tuple(previous) != (order_id, tick, kind):
                    raise ValueError("Event ID reused with a different payload.")
                return False
            if self.db.execute(
                "SELECT 1 FROM events WHERE order_id=? AND kind='refund_issued'", (order_id,)
            ).fetchone():
                raise ValueError("Closed refund. Route corrections to manual review.")
            self.db.execute(
                "INSERT INTO events(event_id,order_id,tick,kind) VALUES (?,?,?,?)",
                (event_id, order_id, tick, kind),
            )
            return True

    def status(self, order_id):
        order = self.db.execute(
            "SELECT paid_cents FROM orders WHERE order_id=?", (order_id,)
        ).fetchone()
        if order is None:
            raise KeyError(order_id)
        rows = self.db.execute(
            "SELECT seq,tick,kind FROM events WHERE order_id=? ORDER BY tick", (order_id,)
        ).fetchall()
        outcome, reason = evaluate(rows, order[0])
        return dict(order_id=order_id, outcome=outcome, reason=reason, paid_cents=order[0],
                    based_on_seq=max((r["seq"] for r in rows), default=0),
                    latest_tick=rows[-1]["tick"] if rows else -1)

    def issue(self, agent, order_id, tick):
        """Re-read under the write lock, then commit the simulated refund and audit together."""
        validate_tick(tick)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            decision = self.status(order_id)
            amount = 0
            if decision["outcome"] == "ready":
                if tick <= decision["latest_tick"]:
                    raise ValueError("The refund must occur after the inspection.")
                amount = decision["paid_cents"]
                self.db.execute(
                    """INSERT INTO events(event_id,order_id,tick,kind,refund_cents)
                       VALUES (?,?,?,'refund_issued',?)""",
                    (f"refund:{order_id}", order_id, tick, amount),
                )
                decision["outcome"] = REFUND
            self.db.execute(
                """INSERT INTO decisions(agent,order_id,tick,policy,based_on_seq,
                   outcome,reason,issued_cents) VALUES (?,?,?,?,?,?,?,?)""",
                (agent, order_id, tick, POLICY, decision["based_on_seq"],
                 decision["outcome"], decision["reason"], amount),
            )
            return dict(decision, issued_cents=amount)
