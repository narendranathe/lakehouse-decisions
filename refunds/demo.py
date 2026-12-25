"""Run the two returns from the portfolio. The ledger contains synthetic data."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from ledger import Ledger
from reporting import Gateway, publish

ORDERS = {
    "A17": ["shipped", "return_requested", "received", "inspection_passed"],
    "B42": ["shipped", "return_requested", "inspection_passed", "received"],
}


def seed(ledger):
    for order, events in ORDERS.items():
        ledger.create_order(order, 8400)
        for tick, kind in enumerate(events, 1):
            ledger.record(f"{order}/{tick}", order, tick, kind)


def run(directory):
    if any((Path(directory) / name).exists() for name in ("support.sqlite", "events.delta")):
        raise FileExistsError("Use a fresh directory for the demo.")
    ledger = Ledger(directory)
    try:
        seed(ledger)
        assistant = Gateway(ledger)
        agent = "assistant"
        initial_batch = publish(ledger)
        initial = assistant.ask(agent, "cohort")
        for _ in range(19):
            assistant.ask(agent, "cohort")
        before = {order: assistant.ask(agent, "status", order)["outcome"] for order in ORDERS}

        first = ledger.issue(agent, "A17", 5)
        hold = ledger.issue(agent, "B42", 5)
        retry = ledger.issue(agent, "A17", 6)
        next_batch = publish(ledger)
        after = assistant.ask(agent, "cohort")

        ledger.record("B42/7", "B42", 7, "inspection_passed")
        final = ledger.issue(agent, "B42", 8)
        final_batch = publish(ledger)
        replay = publish(ledger)
        try:
            assistant.ask(agent, "cohort")
        except PermissionError as exc:
            blocked = str(exc)
        else:
            raise AssertionError("A third cold scan should have been blocked.")
        settled = assistant.ask("reviewer", "cohort")
        return {
            "synthetic": True,
            "events_by_order": ORDERS,
            "paid_cents_each": 8400,
            "initial_state": before,
            "initial_cohort": initial,
            "first_attempts": [first, hold],
            "A17_retry_cents": retry["issued_cents"],
            "after_retry": after,
            "B42_after_new_inspection": final,
            "reviewer_cohort": settled,
            "delta_rows_appended": [initial_batch, next_batch, final_batch, replay],
            "assistant": {
                "requests": assistant.calls[agent],
                "cold_scans": assistant.scans[agent],
                "cache_hits": assistant.hits[agent],
                "third_cold_scan": blocked,
            },
        }
    finally:
        ledger.db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--keep", type=Path, help="Keep SQLite and Delta in a new directory")
    args = parser.parse_args()
    if args.keep is not None:
        result = run(args.keep)
    else:
        with TemporaryDirectory() as tmp:
            result = run(tmp)
    print(json.dumps(result, indent=2))
