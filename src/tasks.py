"""
Task functions called by the Airflow DAG.

Each task is a separate process, so each opens and closes its own Spark
session. Starting a JVM per task costs ~15s - acceptable for a daily
batch, and the payoff is task-level retries and visibility.
"""
import uuid
from datetime import date

from pyspark.sql import functions as F

from src.jobs.spark_session import get_spark
from src.jobs.extract import read_pg_table, read_app_events
from src.jobs.transform import (
    clean_customers, clean_transactions, clean_app_events, orphan_report,
)
from src.jobs.features import transaction_features, app_features, build_customer_360
from src.jobs.score import score_customers
from src.jobs.load import (
    ensure_mart_schema, delete_partition, write_offers, write_metrics,
)
from src.jobs.staging import write_stage, read_stage, clear_staging

# Fail the run if orphans exceed this. A jump from ~1% to 40% means the
# customer extract is incomplete - better to stop than to publish a mart
# that silently lost a third of the book.
ORPHAN_THRESHOLD_PCT = 15.0


def task_extract(score_date: str, **_):
    spark = get_spark("creditflow-extract")
    try:
        write_stage(read_pg_table(spark, "customers"), score_date, "raw_customers")
        write_stage(read_pg_table(spark, "transactions"), score_date, "raw_transactions")
        write_stage(read_app_events(spark), score_date, "raw_events")
        print(f"extracted to staging for {score_date}")
    finally:
        spark.stop()


def task_transform(score_date: str, **_):
    spark = get_spark("creditflow-transform")
    try:
        customers = clean_customers(read_stage(spark, score_date, "raw_customers"))
        txns      = clean_transactions(read_stage(spark, score_date, "raw_transactions"))
        events    = clean_app_events(read_stage(spark, score_date, "raw_events"))

        write_stage(customers, score_date, "clean_customers")
        write_stage(txns, score_date, "clean_transactions")
        write_stage(events, score_date, "clean_events")

        txn_orphans = orphan_report(txns, customers, "transactions")
        evt_orphans = orphan_report(events, customers, "app_events")
        print(f"orphans - txns: {txn_orphans['orphan_pct']}%  "
              f"events: {evt_orphans['orphan_pct']}%")

        # Quality gate: stop the pipeline rather than publish bad data.
        for report in (txn_orphans, evt_orphans):
            if report["orphan_pct"] > ORPHAN_THRESHOLD_PCT:
                raise ValueError(
                    f"Orphan rate for {report['source']} is "
                    f"{report['orphan_pct']}%, above the "
                    f"{ORPHAN_THRESHOLD_PCT}% threshold. "
                    f"Upstream extract is likely incomplete."
                )

        # Return via XCom: small numbers only, never DataFrames.
        return {
            "txn_orphan_pct": txn_orphans["orphan_pct"],
            "event_orphan_pct": evt_orphans["orphan_pct"],
        }
    finally:
        spark.stop()


def task_score(score_date: str, **_):
    spark = get_spark("creditflow-score")
    try:
        customers = read_stage(spark, score_date, "clean_customers")
        txns      = read_stage(spark, score_date, "clean_transactions")
        events    = read_stage(spark, score_date, "clean_events")

        c360 = build_customer_360(
            customers, transaction_features(txns), app_features(events)
        )
        scored = score_customers(c360)

        write_stage(scored, score_date, "scored")
        print(f"scored {scored.count():,} customers")
    finally:
        spark.stop()


def task_load(score_date: str, ti=None, **_):
    spark = get_spark("creditflow-load")
    try:
        scored = read_stage(spark, score_date, "scored")

        ensure_mart_schema()
        deleted = delete_partition(score_date)
        if deleted:
            print(f"cleared {deleted:,} existing rows for {score_date}")

        written = write_offers(scored, score_date)
        approved = scored.filter(F.col("approved")).count()
        print(f"wrote {written:,} rows, {approved:,} approved")

        quality = ti.xcom_pull(task_ids="transform") if ti else {}
        write_metrics(uuid.uuid4().hex[:12], score_date, {
            "offers_written":    written,
            "approved_count":    approved,
            "approval_rate_pct": round(approved / written * 100, 2),
            **(quality or {}),
        })
    finally:
        spark.stop()


def task_cleanup(score_date: str, **_):
    clear_staging(score_date)
    print(f"cleared staging for {score_date}")