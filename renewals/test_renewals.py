import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pyarrow.parquet as pq

from renewals import HERE, SQL, Ledger, Rejected, normalize, run

SAMPLE = json.loads((HERE / "example.json").read_text())
PLAN, NOTICE, BANK, REPLAY, CONFLICT = SAMPLE["events"]


class TestRenewals(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)

    def ledger(self):
        ledger = Ledger(self.path, 25000)
        self.addCleanup(ledger.close)
        return ledger

    def test_golden_rollback_and_replay(self):
        result = run(SAMPLE, self.path, drill=True)
        self.assertEqual(result, json.loads((HERE / "result.json").read_text()))
        self.assertEqual([r["available_cents"] for r in result["history"]],
                         [23800, 23100, 23100, 23100, 23100])
        self.assertEqual(result["drill"]["rolled_back"]["reserved_cents"], 1900)
        self.assertEqual(result["drill"]["replayed"]["reserved_cents"], 0)
        self.assertEqual(result["snapshots"], 3)

    def test_restart_keeps_dedup_index_and_evidence(self):
        run(SAMPLE, self.path)
        again = run(SAMPLE, self.path)
        self.assertEqual([r["status"] for r in again["history"]], ["duplicate"] * 4 + ["rejected"])
        self.assertEqual(again["snapshots"], 3)
        ledger = self.ledger()
        notice = ledger.ids["mail-14"]
        self.assertEqual(notice["source"][notice["start"]:notice["end"]], "$19.00")
        self.assertEqual(notice["parser"], "renewal-line/v1")
        self.assertEqual(sum(pq.ParquetFile(p).metadata.num_rows
                             for p in self.path.rglob("*.parquet")), 3)

    def test_duplicate_and_conflict_keep_same_snapshot(self):
        ledger = self.ledger()
        for row in (PLAN, NOTICE, BANK):
            ledger.ingest(row)
        snap = ledger.table.current_snapshot().snapshot_id
        self.assertEqual(ledger.ingest(REPLAY), "duplicate")
        for bad in (CONFLICT, dict(BANK, id="bank-new")):
            with self.assertRaises(Rejected):
                ledger.ingest(bad)
        self.assertEqual(ledger.table.current_snapshot().snapshot_id, snap)
        self.assertEqual(ledger.totals()["available_cents"], 23100)

    def test_stale_notice_arrives_late(self):
        ledger = self.ledger()
        for row in (PLAN, NOTICE, BANK):
            ledger.ingest(row)
        ledger.ingest(dict(NOTICE, id="earlier", date="2026-12-20",
                           body=NOTICE["body"].replace("$19", "$11")))
        self.assertEqual(ledger.totals()["available_cents"], 23100)
        ledger.verify()

    def test_two_cycles_one_incremental_update(self):
        ledger = self.ledger()
        ledger.ingest(PLAN)
        ledger.ingest(dict(PLAN, id="plan-02", merchant="Another", cents=500))
        ledger.ingest(NOTICE)
        self.assertEqual(ledger.totals()["reserved_cents"], 2400)
        ledger.ingest(BANK)
        self.assertEqual(ledger.totals(), dict(balance_cents=23100, reserved_cents=500,
                                              available_cents=22600))
        ledger.verify()

    def test_malformed_sources(self):
        for row in [dict(NOTICE, body=NOTICE["body"] * 2),
                    dict(NOTICE, body="Your monthly charge is $12."),
                    dict(PLAN, cents=1.23), dict(BANK, cents=-7),
                    dict(BANK, cents=True), dict(PLAN, due="2026-02-31")]:
            with self.subTest(row=row), self.assertRaises(Rejected):
                normalize(row)

    def test_ambiguous_or_unmatched_evidence_needs_review(self):
        ledger = self.ledger()
        ledger.ingest(PLAN)
        ledger.ingest(NOTICE)
        for row in (dict(NOTICE, id="other"), dict(BANK, cents=1200),
                    dict(BANK, date="2026-12-29"), dict(BANK, merchant="Unknown")):
            with self.subTest(row=row), self.assertRaises(Rejected):
                ledger.ingest(row)
        self.assertEqual(len(ledger.table.snapshots()), 2)

    def test_restart_rejects_sql_that_loses_charges(self):
        run(SAMPLE, self.path)
        faulty = SQL.replace("coalesce(sum(posted), 0)", "0")
        with patch("renewals.SQL", faulty):
            with self.assertRaisesRegex(RuntimeError, "disagree on reload"):
                run(SAMPLE, self.path)
        self.assertEqual(run(SAMPLE, self.path)["history"][-1]["available_cents"], 23100)

    def test_broken_sql_blocks_publish(self):
        ledger = self.ledger()
        with patch.object(ledger, "query", return_value=(1200, 1200)):
            with self.assertRaisesRegex(RuntimeError, "disagree"):
                ledger.ingest(PLAN)
        self.assertIsNone(ledger.table.current_snapshot())

    def test_commit_failure_does_not_change_local_totals(self):
        ledger = self.ledger()
        ledger.ingest(PLAN)
        with patch.object(ledger.table, "append", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                ledger.ingest(NOTICE)
        self.assertEqual(ledger.totals()["reserved_cents"], 1200)
        self.assertEqual(ledger.ingest(NOTICE), "accepted")
        ledger.verify()


if __name__ == "__main__":
    unittest.main()
