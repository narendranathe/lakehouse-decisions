# What breaks when we change the order, retry or restart?

The two examples each have a happy path. I ran three additional tests against their public Python methods, using new temporary databases for each test. All amounts are synthetic.

| Test | What I changed | What I observed |
| --- | --- | --- |
| Event order | Tried all 24 permutations of the same four events on separate $84 orders | Only shipment, request, receipt and then a passing inspection qualified. The other 23 were held. |
| Competing retries | Released 16 threads at one barrier. Each used a separate SQLite connection to request the same refund. | SQLite recorded all 16 attempts. One issued $84, the other 15 issued $0. Delta Lake received one new event, then zero on replay. DuckDB read back $84. |
| Restart | Fed 25 merchants' records into Iceberg, closed the ledger, reopened it and sent the same 125 records again. | Starting with $1,000, both passes ended at $525 with 75 snapshots. The second pass skipped 100 duplicates and rejected 25 conflicting charges. |

The [measured results](checked.json) include 26 passing tests across these three checks, 10 renewal tests and 13 refund tests. The report records Python, SQLite, OS, CPU architecture and the versions of the four main dependencies. Two runs in the same environment produced identical reports.

## Reproduce

From this directory, use Python 3.12 with SQLite 3.37 or newer for strict tables. The test runner uses the standard library and the same storage packages as the examples.

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r ../renewals/requirements.txt -r ../refunds/requirements.txt
python test_scenarios.py > run.json
python - <<'PY'
import json
from pathlib import Path
expected, observed = [json.loads(Path(p).read_text()) for p in ("checked.json", "run.json")]
for key in ("scenarios", "passed", "total_passed"):
    assert observed[key] == expected[key], key
print("Scenario results and test counts match.")
PY
```

For only the three additional tests, run `python -m unittest -v test_scenarios`. The [test code](test_scenarios.py) checks the expected decisions, audit rows, amounts and snapshot counts directly. The report excludes run-specific IDs, thread scheduling and timings.

These tests cover one local machine and one refund policy. SQLite serializes writes. The race tests duplicate protection within a shared database. A deployed payment service would also need provider-side idempotency and reconciliation. The restart reopens a single-writer ledger cleanly. It does not simulate host failure midway through a commit. No money moves, and the test counts say nothing about cloud latency or savings.
