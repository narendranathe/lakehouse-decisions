"""Regression, ordering, race, replay and snapshot tests."""

import json
import sqlite3
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from demo import ORDERS, run, seed
from ledger import Ledger
from reporting import Gateway, publish, snapshot, summarize


class RefundTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.ledger = Ledger(self.path)
        self.addCleanup(self.ledger.db.close)
        seed(self.ledger)

    def test_equal_counts_different_decisions_then_reinspection(self):
        self.assertEqual(Counter(ORDERS["A17"]), Counter(ORDERS["B42"]))
        self.assertEqual(self.ledger.issue("bot", "A17", 5)["issued_cents"], 8400)
        self.assertEqual(self.ledger.issue("bot", "B42", 5)["outcome"], "hold")
        self.ledger.record("recheck", "B42", 6, "inspection_passed")
        self.assertEqual(self.ledger.issue("bot", "B42", 7)["issued_cents"], 8400)

    def test_out_of_order_delivery_uses_event_time(self):
        self.ledger.create_order("late", 1500)
        for tick in (4, 1, 3, 2):
            self.ledger.record(f"late/{tick}", "late", tick, ORDERS["A17"][tick-1])
        self.assertEqual(self.ledger.status("late")["outcome"], "ready")

    def test_ambiguous_or_forged_evidence_fails_closed(self):
        self.assertFalse(self.ledger.record("A17/3", "A17", 3, "received"))
        with self.assertRaises(ValueError):
            self.ledger.record("A17/3", "A17", 3, "inspection_failed")
        with self.assertRaises(sqlite3.IntegrityError):
            self.ledger.record("tie", "A17", 3, "inspection_failed")
        with self.assertRaises(ValueError):
            self.ledger.record("spoof", "B42", 5, "refund_issued")
        with self.assertRaises(ValueError):
            self.ledger.issue("bot", "A17", 3)

    def test_last_minute_failure_revokes_eligibility(self):
        self.assertEqual(self.ledger.status("A17")["outcome"], "ready")
        self.ledger.record("correction", "A17", 5, "inspection_failed")
        self.assertEqual(self.ledger.issue("bot", "A17", 6)["issued_cents"], 0)
        publish(self.ledger)
        self.assertEqual(Gateway(self.ledger).ask("bot", "cohort")["needs_inspection"], 2)

    def test_limit_boundary(self):
        for amount, expected in [(10_000, "ready"), (10_001, "hold")]:
            order = str(amount)
            self.ledger.create_order(order, amount)
            for tick, step in enumerate(ORDERS["A17"]):
                self.ledger.record(f"{order}/{tick}", order, tick, step)
            self.assertEqual(self.ledger.status(order)["outcome"], expected)

    def test_two_connections_racing_only_issue_once(self):
        barrier = Barrier(2)

        def attempt(agent):
            session = Ledger(self.path)
            try:
                barrier.wait(timeout=10)
                return session.issue(agent, "A17", 5)["issued_cents"]
            finally:
                session.db.close()

        with ThreadPoolExecutor(max_workers=2) as executor:
            self.assertEqual(sorted(executor.map(attempt, ["bot1", "bot2"])), [0, 8400])
        audit = self.ledger.db.execute("SELECT count(*),sum(issued_cents) FROM decisions")
        self.assertEqual(tuple(audit.fetchone()), (2, 8400))
        with self.assertRaisesRegex(ValueError, "manual review"):
            self.ledger.record("late-fail", "A17", 6, "inspection_failed")

    def test_audit_failure_rolls_back_refund(self):
        self.ledger.db.execute("""CREATE TRIGGER fail BEFORE INSERT ON decisions
            BEGIN SELECT RAISE(ABORT,'audit offline'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "audit offline"):
            self.ledger.issue("bot", "A17", 5)
        self.assertEqual(self.ledger.status("A17")["outcome"], "ready")

    def test_restart_replay_and_time_travel(self):
        self.assertEqual(publish(self.ledger), 8)
        self.ledger.issue("bot", "A17", 5)
        self.assertEqual(publish(self.ledger), 1)
        restart = Ledger(self.path)
        self.addCleanup(restart.db.close)
        self.assertEqual(publish(restart), 0)
        old, _ = snapshot(restart, 0)
        new, _ = snapshot(restart)
        self.assertEqual(new.version(), 1)
        self.assertEqual(summarize(old)["refunded_cents"], 0)
        self.assertEqual(summarize(new)["refunded_cents"], 8400)
        self.assertGreater(len(list(restart.delta.rglob("*.parquet"))), 0)

    def test_invalid_ticks_and_amounts_are_rejected_before_coercion(self):
        for value in [True, -1, 2.5, "4", 2**63]:
            with self.assertRaises(ValueError):
                self.ledger.create_order("bad", value)
            with self.assertRaises(ValueError):
                self.ledger.issue("bot", "B42", value)
            with self.assertRaises(ValueError):
                self.ledger.record("bad", "A17", value, "inspection_passed")

    def test_restored_source_with_same_sequence_and_different_history(self):
        publish(self.ledger)
        backup = sqlite3.connect(":memory:")
        self.addCleanup(backup.close)
        self.ledger.db.backup(backup)
        self.ledger.issue("bot", "A17", 5)
        publish(self.ledger)
        backup.backup(self.ledger.db)
        self.ledger.record("recheck", "B42", 5, "inspection_passed")
        with self.assertRaisesRegex(ValueError, "diverged"):
            publish(self.ledger)

    def test_source_mismatch(self):
        publish(self.ledger)
        other = Ledger(self.path / "other")
        self.addCleanup(other.db.close)
        other.delta = self.ledger.delta
        with self.assertRaisesRegex(ValueError, "different origins"):
            publish(other)

    def test_cache_cannot_authorize_and_quota_exhaustion_isolated(self):
        publish(self.ledger)
        q = Gateway(self.ledger, max_scans=1, max_calls=4)
        q.ask("bot", "cohort")["refunded"] = 123
        self.ledger.issue("bot", "A17", 5)
        self.assertEqual(q.ask("bot", "cohort")["refunded"], 0)
        self.assertEqual(q.ask("bot", "status", "A17")["outcome"], "already_refunded")
        publish(self.ledger)
        with self.assertRaisesRegex(PermissionError, "scan quota"):
            q.ask("bot", "cohort")
        self.assertEqual(q.ask("reviewer", "cohort")["refunded"], 1)
        with self.assertRaisesRegex(PermissionError, "Request quota"):
            q.ask("bot", "status", "A17")

    def test_portfolio_numbers_match_replay(self):
        expected = json.loads(Path(__file__).with_name("results.json").read_text())
        self.assertEqual(run(self.path / "replay"), expected)


if __name__ == "__main__":
    unittest.main()
