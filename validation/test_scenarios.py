"""Independent checks against the local ledgers. Run this file for a JSON report."""

import json
import platform
import sqlite3
import sys
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from importlib.metadata import version
from itertools import permutations
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / name) for name in ("refunds", "renewals")]

from ledger import Ledger
from renewals import run as apply_bills
from reporting import Gateway, publish

# Keep the expected order independent from the policy implementation.
ELIGIBLE = ("shipped", "return_requested", "received", "inspection_passed")
MEASURED = {}


def add_order(ledger, order_id, sequence):
    ledger.create_order(order_id, 8400)
    for tick, step in enumerate(sequence, 1):
        ledger.record(f"{order_id}/{tick}", order_id, tick, step)


class Scenarios(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(TemporaryDirectory()))

    def refund_ledger(self):
        ledger = Ledger(self.path)
        self.addCleanup(ledger.db.close)
        return ledger

    def test_event_order(self):
        ledger = self.refund_ledger()
        outcomes = Counter()
        allowed = []
        for index, sequence in enumerate(permutations(ELIGIBLE)):
            with self.subTest(sequence=sequence):
                order = f"order-{index}"
                add_order(ledger, order, sequence)
                decision = ledger.issue("reviewer", order, 5)
                outcomes[decision["outcome"]] += 1
                if decision["issued_cents"]:
                    allowed.append(sequence)
                self.assertEqual(decision["issued_cents"], 8400 if sequence == ELIGIBLE else 0)

        self.assertEqual(allowed, [ELIGIBLE])
        self.assertEqual(outcomes, {"hold": 23, "refund_issued": 1})
        MEASURED["ordering"] = dict(tested=outcomes.total(), outcomes=outcomes,
                                    eligible_sequence=allowed[0])

    def test_concurrent_retries(self):
        ledger = self.refund_ledger()
        add_order(ledger, "A17", ELIGIBLE)
        self.assertEqual(publish(ledger), 4)
        workers = 16
        start = Barrier(workers, timeout=30)

        def attempt(index):
            session = Ledger(self.path)
            try:
                start.wait()
                return session.issue(f"caller-{index}", "A17", 5)
            finally:
                session.db.close()

        with ThreadPoolExecutor(max_workers=workers) as pool:
            decisions = list(pool.map(attempt, range(workers)))
        outcomes = Counter(row["outcome"] for row in decisions)
        self.assertEqual(outcomes, {"refund_issued": 1, "already_refunded": 15})
        self.assertEqual(sorted(row["issued_cents"] for row in decisions), [0] * 15 + [8400])
        audit = ledger.db.execute(
            "SELECT count(*), count(DISTINCT agent), sum(issued_cents) FROM decisions"
        ).fetchone()
        self.assertEqual(tuple(audit), (workers, workers, 8400))

        # The analytical copy must agree with SQLite even after a repeated export.
        appends = [publish(ledger), publish(ledger)]
        self.assertEqual(appends, [1, 0])
        cohort = Gateway(ledger).ask("reviewer", "cohort")
        self.assertEqual((cohort["refunded"], cohort["refunded_cents"]), (1, 8400))
        MEASURED["concurrent_retries"] = dict(
            connections=workers, outcomes=outcomes, audit_rows=audit[0],
            issued_cents=audit[2], delta_cents=cohort["refunded_cents"],
            rows_exported_after_race_and_replay=appends,
        )

    def test_restart_with_25_bills(self):
        fixture = json.loads((ROOT / "renewals" / "example.json").read_text(encoding="utf-8"))
        events = []
        for index in range(25):
            name = f"Bill{index}"
            for raw in fixture["events"]:
                event = dict(raw, id=f"{index}/{raw['id']}")
                if event["kind"] == "notice":
                    event["body"] = event["body"].replace("Streambox", name)
                else:
                    event["merchant"] = name
                events.append(event)
        self.assertEqual(len(events), 125)
        payload = dict(opening_cents=100_000, events=events)
        observations = []
        for expected in ({"accepted": 75, "duplicate": 25, "rejected": 25},
                         {"duplicate": 100, "rejected": 25}):
            # Each call closes its connections. The next rebuilds from persisted data.
            result = apply_bills(payload, self.path)
            history = result["history"]
            counts = Counter(row["status"] for row in history)
            self.assertEqual(counts, expected)
            self.assertTrue(result["full_rebuild_matches"])
            self.assertEqual((result["unique_events"], result["snapshots"]), (75, 75))
            self.assertEqual((history[-1]["available_cents"], history[-1]["reserved_cents"]),
                             (100_000 - 25 * 1900, 0))
            observations.append(dict(outcomes=counts, snapshots=result["snapshots"],
                                     available_cents=history[-1]["available_cents"]))
        MEASURED["restart"] = dict(bills=25, opening_cents=payload["opening_cents"],
                                   records_per_pass=len(events), passes=observations)


def report():
    counts = {}
    runner = unittest.TextTestRunner(verbosity=1)
    for name in ("renewals", "refunds", "validation"):
        loader = unittest.TestLoader()
        if name == "validation":
            suite = loader.loadTestsFromTestCase(Scenarios)
        else:
            suite = loader.discover(str(ROOT / name))
        result = runner.run(suite)
        if not result.wasSuccessful() or result.skipped or not result.testsRun:
            raise SystemExit(f"{name} did not pass in full.")
        counts[name] = result.testsRun
    if set(MEASURED) != {"ordering", "concurrent_retries", "restart"}:
        raise SystemExit("Missing scenario results.")
    return dict(
        synthetic=True,
        environment=dict(os=platform.system(), architecture=platform.machine(),
                         python=platform.python_version(), sqlite=sqlite3.sqlite_version,
                         packages={p: version(p) for p in ("duckdb", "deltalake", "pyarrow", "pyiceberg")}),
        passed=counts, total_passed=sum(counts.values()), scenarios=MEASURED,
    )


if __name__ == "__main__":
    print(json.dumps(report(), sort_keys=True, indent=2))
