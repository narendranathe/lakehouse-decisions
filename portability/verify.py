"""Compare local execution paths with the refund project's DuckDB results."""

import json
import os
import sys
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

import sqlglot
from pyspark.sql import SparkSession
from snowflake.snowpark import Session, functions as F

HERE = Path(__file__).resolve().parent
REFUNDS = HERE.parent / "refunds"
sys.path.insert(0, str(REFUNDS))
from ledger import Ledger

FIELDS = ("version", "orders", "events", "needs_inspection", "refunded", "refunded_cents")


def replay(reference):
    """Build each snapshot from the original SQLite decision code."""
    with TemporaryDirectory() as directory:
        ledger = Ledger(directory)

        def rows():
            data = ledger.db.execute(
                "SELECT order_id, tick, kind, refund_cents FROM events ORDER BY seq"
            )
            return [tuple(row) for row in data]

        try:
            for order, steps in reference["events_by_order"].items():
                ledger.create_order(order, reference["paid_cents_each"])
                for tick, kind in enumerate(steps, 1):
                    ledger.record(f"{order}/{tick}", order, tick, kind)
            initial = rows()
            ledger.issue("assistant", "A17", 5)
            ledger.issue("assistant", "B42", 5)
            ledger.issue("assistant", "A17", 6)
            after_retry = rows()
            ledger.record("B42/7", "B42", 7, "inspection_passed")
            ledger.issue("assistant", "B42", 8)
            return [initial, after_retry, rows()]
        finally:
            ledger.db.close()


def snowpark_metrics(session, data):
    history = session.create_dataframe(data, schema=["order_id", "tick", "kind", "refund_cents"])

    # Event ticks are nonnegative. -1 is earlier than every event.
    def latest(kind):
        return F.max(F.when(F.col("kind") == kind, F.col("tick")).otherwise(-1))

    per_order = history.group_by("order_id").agg(
        latest("received").alias("receipt"),
        latest("inspection_passed").alias("passed"),
        latest("inspection_failed").alias("failed"),
        F.count("*").alias("num_events"),
        F.sum("refund_cents").alias("cents"),
    )
    pending = (F.col("receipt") >= 0) & (
        (F.col("passed") < F.col("receipt")) | (F.col("failed") > F.col("passed"))
    )
    result = per_order.agg(
        F.count("*").alias("orders"),
        F.sum("num_events").alias("events"),
        F.sum(F.when(pending, 1).otherwise(0)).alias("needs_inspection"),
        F.sum(F.when(F.col("cents") > 0, 1).otherwise(0)).alias("refunded"),
        F.sum("cents").alias("refunded_cents"),
    ).collect()[0]
    return [int(x) for x in result]


def run():
    reference = json.loads((REFUNDS / "results.json").read_text())
    keys = ("initial_cohort", "after_retry", "reviewer_cohort")
    expected = [[reference[k][f] for f in FIELDS] for k in keys]
    with Session.builder.config("local_testing", True).create() as local:
        observed = [[v, *snowpark_metrics(local, rows)] for v, rows in enumerate(replay(reference))]
    checks = {"snowpark_local_testing": observed}

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    spark = (SparkSession.builder.master("local[2]").appName("Refund parity")
             .config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.ansi.enabled", "true").getOrCreate())
    try:
        databricks = (HERE / "databricks.sql").read_text()
        sqlglot.parse_one(databricks, read="databricks")
        snowflake = (HERE / "snowflake.sql").read_text()
        translated = sqlglot.transpile(snowflake, read="snowflake", write="spark")[0]
        for name, query, status in [("spark_local_databricks_sql", databricks, None),
                                    ("spark_local_translated_snowflake_sql", translated, 1)]:
            result = spark.sql(query).collect()
            if any(row[-1] != status for row in result):
                raise AssertionError(f"{name} failed its embedded check")
            checks[name] = [list(row[:-1]) for row in result]
    finally:
        spark.stop()
    for name, rows in checks.items():
        if rows != expected:
            raise AssertionError(f"{name} returned {rows}, expected {expected}")
    return {"cloud_execution": False, "fields": FIELDS, "duckdb_reference": expected,
            "observed": checks, "all_match": True,
            "versions": {k: version(k) for k in ("snowflake-snowpark-python", "pyspark", "sqlglot")}}


if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
