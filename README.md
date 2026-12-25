# When should a data pipeline say no?

A bank sends the same debit twice. A support assistant requests a refund before the warehouse can inspect the return. In both cases every field looks plausible. I built two small systems to see which checks actually keep the wrong number from becoming a decision.

[Try the interactive replays](https://narendranathe.github.io/#projects) · [Read the test report](validation/checked.json) · [Compare SQL engines](portability/)

## Two problems, two different write paths

| Question | The part worth checking | What happened in the local run |
| --- | --- | --- |
| [Can I refund this order?](refunds/) | A SQLite transaction rechecks the sequence of events. New events reach a Delta table with a checkpoint. | 16 simultaneous attempts on one order. One simulated $84 refund, 15 no-ops and 16 audit entries. |
| [How much can I still spend?](renewals/) | A versioned parser links a renewal email to a bill. Apache Iceberg snapshots preserve the evidence in Parquet. | $250 before the bill. $231 available after a $19 renewal, duplicate, conflicting record and recovery drill. |

The operational and analytical paths have different jobs. An assistant can ask DuckDB how many returns need inspection. It must go back to the ledger to issue a refund. A cached report is never enough to move money.

## Run the examples

Python 3.12 and SQLite 3.37 or newer. No accounts, service keys or cards. Both examples use temporary local storage unless you explicitly keep it. Inputs are synthetic. No bank or payment provider is contacted.

```sh
git clone https://github.com/narendranathe/lakehouse-decisions.git
cd lakehouse-decisions
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r renewals/requirements.txt -r refunds/requirements.txt
python renewals/renewals.py --drill
python refunds/demo.py
python validation/test_scenarios.py
```

The [26 checks](validation/) include all 24 event permutations, a 16-connection race and a 25-bill restart. For example, replaying 125 records after reopening the budget ledger added no snapshots. The tests report decisions and row counts. They make no claim about distributed performance or dollars saved.

## Where I would start reading

- [The refund policy](refunds/ledger.py) checks eligibility and logs the reason for the decision. [The gateway](refunds/reporting.py) routes lookups and analytical queries, caches by agent and Delta version and enforces a scan allowance.
- [The budget definition](renewals/metric.sql) explains when an obligation leaves the reserve. [The ingestion code](renewals/renewals.py) validates each update against a second calculation before publishing it.
- [The portability check](portability/) compares five reporting metrics across three snapshots. Spark local mode and Snowpark local testing agreed with the DuckDB reference on this fixture. The Databricks SQL query ran unchanged in Spark. The Snowflake SQL query was translated to Spark SQL. Neither managed warehouse ran the tests.

The project READMEs cover failure cases and the tradeoffs I made for a single machine. [Narendranath Edara](https://narendranathe.github.io/)
