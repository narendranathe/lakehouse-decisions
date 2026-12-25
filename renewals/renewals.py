"""Reconcile recurring bills in a single-writer, local Iceberg ledger."""
import argparse
import json
import re
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

HERE = Path(__file__).resolve().parent
SQL = (HERE / "metric.sql").read_text(encoding="utf-8")
MERCHANT = r"[A-Za-z0-9][A-Za-z0-9 &'_-]{0,63}"
NOTICE = re.compile(
    rf"^Your (?P<merchant>{MERCHANT}) subscription renews on "
    r"(?P<due>\d{4}-\d{2}-\d{2}) for (?P<amount>\$[0-9]{1,9}\.[0-9]{2})\.\s*$",
    re.MULTILINE,
)
SCHEMA = pa.schema([
    ("id", pa.string()), ("kind", pa.string()), ("seen", pa.date32()),
    ("merchant", pa.string()), ("due", pa.date32()), ("cents", pa.int64()),
    ("source", pa.string()), ("parser", pa.string()),
    ("start", pa.int32()), ("end", pa.int32()),
])


class Rejected(ValueError):
    """A source error that can be quarantined without modifying the ledger."""


def iso_day(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise Rejected("use YYYY-MM-DD")
    try:
        return date.fromisoformat(value)
    except ValueError as error:
        raise Rejected("invalid calendar date") from error


def normalize(raw):
    if not isinstance(raw, dict) or not isinstance(raw.get("id"), str) or not raw["id"].strip():
        raise Rejected("missing source ID")
    kind = raw.get("kind")
    if kind not in ("plan", "notice", "charge"):
        raise Rejected("unknown event kind")
    row = dict(id=raw["id"], kind=kind, seen=iso_day(raw.get("date")),
               source=None, parser=None, start=None, end=None)
    if kind == "notice":
        body = raw.get("body")
        matches = list(NOTICE.finditer(body)) if isinstance(body, str) else []
        if len(matches) != 1:
            raise Rejected("expected one supported renewal line")
        match = matches[0]
        start, end = match.span("amount")
        row.update(merchant=match["merchant"], due=iso_day(match["due"]),
                   cents=int(match["amount"][1:].replace(".", "")),
                   source=body, parser="renewal-line/v1", start=start, end=end)
    else:
        row.update(merchant=raw.get("merchant"), due=iso_day(raw.get("due")), cents=raw.get("cents"))
    if not isinstance(row["merchant"], str) or not re.fullmatch(MERCHANT, row["merchant"]):
        raise Rejected("invalid merchant key")
    if type(row["cents"]) is not int or not 0 < row["cents"] < 100_000_000_000:
        raise Rejected("expected a positive amount in integer cents")
    return row


def key(row):
    return row["merchant"], row["due"]


def validate(cycle):
    """An exact match is required. A suspicious debit needs a human review."""
    plans = [r for r in cycle if r["kind"] == "plan"]
    if len(plans) != 1:
        raise Rejected("expected one plan for this merchant and due date")
    plan = plans[0]
    if plan["seen"] > plan["due"]:
        raise Rejected("plan dated after renewal")
    notices = [r for r in cycle if r["kind"] == "notice"]
    if any(not plan["seen"] <= r["seen"] <= plan["due"] for r in notices):
        raise Rejected("notice outside bill cycle")
    if len({r["seen"] for r in notices}) != len(notices):
        raise Rejected("ambiguous same-day notices")
    expected = max(notices, key=lambda r: r["seen"], default=plan)["cents"]
    charges = [r for r in cycle if r["kind"] == "charge"]
    if len(charges) > 1:
        raise Rejected("second distinct debit for one renewal")
    if charges and (charges[0]["cents"] != expected or charges[0]["seen"] != plan["due"]):
        raise Rejected("debit does not match the expected amount and date")
    return (expected, 0) if charges else (0, expected)


def arrow(rows):
    return pa.Table.from_pylist(rows, schema=SCHEMA)


class Ledger:
    def __init__(self, path, opening):
        if type(opening) is not int or not 0 <= opening < 100_000_000_000:
            raise ValueError("opening_cents must be an integer from 0 to 99999999999")
        path = path.resolve()
        path.mkdir(parents=True, exist_ok=True)
        self.opening = opening
        self.catalog = SqlCatalog("local", uri=f"sqlite:///{path / 'catalog.db'}",
                                  warehouse=(path / "warehouse").as_uri())
        self.catalog.create_namespace_if_not_exists("budget")
        self.table = self.catalog.create_table_if_not_exists(
            "budget.events", schema=SCHEMA, properties={"opening-cents": str(opening)}
        )
        if self.table.properties["opening-cents"] != str(opening):
            raise ValueError("opening amount changed, use a new warehouse")
        self.sql = duckdb.connect()
        try:
            self.reload()
        except Exception:
            self.close()
            raise

    def reload(self):
        rows = self.table.scan().to_arrow().to_pylist()
        self.ids, self.cycles = {}, {}
        for row in rows:
            if row["id"] in self.ids:
                raise ValueError("duplicate ID already in warehouse")
            self.ids[row["id"]] = row
            self.cycles.setdefault(key(row), []).append(row)
        self.posted, self.reserved = self.query(rows)
        if self.independent_totals() != (self.posted, self.reserved):
            raise RuntimeError("SQL and independent ledger check disagree on reload")

    def independent_totals(self):
        posted = reserved = 0
        for cycle in self.cycles.values():
            paid, due = validate(cycle)
            posted += paid
            reserved += due
        return posted, reserved

    def query(self, rows):
        self.sql.register("events", arrow(rows))
        return self.sql.execute(SQL).fetchone()

    def totals(self):
        balance = self.opening - self.posted
        return dict(balance_cents=balance, reserved_cents=self.reserved,
                    available_cents=balance - self.reserved)

    def ingest(self, raw):
        row = normalize(raw)
        existing = self.ids.get(row["id"])
        if existing:
            if existing != row:
                raise Rejected("same ID with conflicting data")
            return "duplicate"

        old = self.cycles.get(key(row), [])
        proposed = old + [row]
        expected = validate(proposed)
        after = self.query(proposed)
        if after != expected:
            raise RuntimeError("SQL and independent cycle check disagree")
        before = validate(old) if old else (0, 0)

        # A single append commits the event, parser version and source together.
        # Rebuild in-memory indexes from committed rows on restart.
        self.table.append(arrow([row]))
        self.cycles[key(row)] = proposed
        self.ids[row["id"]] = row
        self.posted += after[0] - before[0]
        self.reserved += after[1] - before[1]
        return "accepted"

    def verify(self):
        actual = self.query(self.table.scan().to_arrow().to_pylist())
        if actual != (self.posted, self.reserved) or actual != self.independent_totals():
            raise RuntimeError("incremental, full snapshot and independent totals disagree")

    def close(self):
        self.sql.close()
        self.catalog.engine.dispose()


def run(payload, path, drill=False):
    ledger = Ledger(path, payload["opening_cents"])
    history, checkpoints = [], []
    try:
        for raw in payload["events"]:
            note = {}
            event_id = raw.get("id") if isinstance(raw, dict) else None
            try:
                status = ledger.ingest(raw)
                if status == "accepted":
                    checkpoints.append((ledger.table.current_snapshot().snapshot_id, raw))
                    row = ledger.ids[event_id]
                    if row["kind"] == "notice":
                        lo, hi = row["start"], row["end"]
                        note["evidence"] = dict(parser=row["parser"], span=[lo, hi],
                                                text=row["source"][lo:hi])
            except Rejected as error:
                status = "rejected"
                note["reason"] = str(error)
            history.append(dict(id=event_id, status=status, **ledger.totals(), **note))
        ledger.verify()
        result = dict(history=history, snapshots=len(ledger.table.snapshots()),
                      unique_events=len(ledger.ids), full_rebuild_matches=True)
        if drill:
            if len(checkpoints) < 2:
                raise ValueError("drill needs at least two accepted events")
            final = ledger.totals()
            ledger.table.manage_snapshots().rollback_to_snapshot(checkpoints[-2][0]).commit()
            ledger.reload()
            restored = ledger.totals()
            if ledger.ingest(checkpoints[-1][1]) != "accepted" or ledger.totals() != final:
                raise RuntimeError("recovery drill failed")
            ledger.verify()
            result["drill"] = dict(rolled_back=restored, replayed=ledger.totals())
        return result
    finally:
        ledger.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=HERE / "example.json")
    parser.add_argument("--store", type=Path, help="retain this local warehouse")
    parser.add_argument("--drill", action="store_true", help="roll back and replay the last accepted event")
    args = parser.parse_args()
    if args.store and args.drill:
        parser.error("use a disposable warehouse for the recovery drill")
    data = json.loads(args.input.read_text(encoding="utf-8"))
    if args.store:
        output = run(data, args.store)
    else:
        with TemporaryDirectory() as tmp:
            output = run(data, Path(tmp), args.drill)
    print(json.dumps(output, indent=2))
