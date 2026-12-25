# Does “awaiting inspection” mean the same thing in two engines?

A count of inspections misses a timing problem. B42 passed a check before the parcel arrived. I count a received order as awaiting inspection if a pass is missing, predates receipt or has been superseded by a failure. The metric helps prioritize a support queue. Only the operational ledger can authorize a refund.

## Three snapshots from the [refund replay](../refunds/README.md)

| Delta version | Orders | Events | Awaiting inspection | Refunded orders | Refunded cents |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 2 | 8 | 1 | 0 | 0 |
| 1 | 2 | 9 | 1 | 1 | 8,400 |
| 2 | 2 | 11 | 0 | 2 | 16,800 |

[verify.py](verify.py) compares all five metrics at each version against the [DuckDB results](../refunds/results.json). The inputs are synthetic. [The captured run](results.json) includes each path separately.

| Local check | What ran |
| --- | --- |
| Snowpark Python | Snowflake's local testing session ran DataFrame expressions over events recreated with the SQLite refund ledger. |
| Databricks SQL | SQLGlot parsed [databricks.sql](databricks.sql) in the Databricks dialect. Apache Spark ran the original SQL unchanged in local mode. |
| Snowflake SQL | SQLGlot parsed [snowflake.sql](snowflake.sql) in the Snowflake dialect and translated it to Spark SQL. Local Spark ran the translation. |

Both SQL files are standalone queries with inline events and expected values. Each produces three rows. The Databricks assertion returns NULL on success and raises on mismatch. The Snowflake check returns 1 on success and divides by zero on mismatch. Neither file creates tables.

## Reproduce locally

Use Python 3.12 and Java 21. Keep the adjacent `refunds` directory. The Spark package is a large download, so I keep this check in its own environment.

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
python verify.py
```

The script needs no account or credentials. It exits with an error if a path disagrees with the reference. Recreate the reference separately using the [refund instructions](../refunds/README.md).

This proves agreement on the fixture. No Snowflake warehouse or Databricks workspace ran these queries. The local checks do not establish managed runtime compatibility, access controls, query performance, cost or shared catalog behavior.
