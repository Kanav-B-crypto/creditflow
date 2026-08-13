"""Write scored results into the analytics mart, idempotently."""
from pathlib import Path

import psycopg2
from pyspark.sql import DataFrame, functions as F

from src.config import pg_params, PG_MART_DB, PG_USER, PG_PASSWORD, jdbc_url

MART_COLUMNS = [
    "score_date", "customer_id",
    "full_name", "city", "age", "monthly_income", "employment_type", "account_opened",
    "txn_count", "emi_total", "emi_bounce_count", "emi_bounce_rate",
    "salary_credit_months", "avg_monthly_debit", "txn_count_90d", "has_loan",
    "event_count", "session_count", "active_days", "loan_calculator_views",
    "kyc_completed", "primary_device_os",
    "credit_score", "risk_band", "knocked_out", "approved",
    "sanctioned_amount", "interest_rate", "decision_reason", "scored_at",
]


def ensure_mart_schema():
    """Create the mart tables if they don't exist. Safe to call every run."""
    ddl = Path("sql/mart_schema.sql").read_text()
    with psycopg2.connect(**pg_params(PG_MART_DB)) as conn:
        with conn.cursor() as cur:
            cur.execute(ddl)
        conn.commit()


def delete_partition(score_date: str):
    """
    Remove any existing rows for this date before inserting.

    This is what makes the pipeline idempotent: a retry, a manual re-run,
    or an Airflow backfill all leave exactly one set of rows per day
    instead of stacking duplicates.
    """
    with psycopg2.connect(**pg_params(PG_MART_DB)) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM loan_offers WHERE score_date = %s", (score_date,))
            deleted = cur.rowcount
        conn.commit()
    return deleted


def write_offers(df: DataFrame, score_date: str):
    """Append the day's offers. The partition was cleared just before this."""
    out = df.withColumn("score_date", F.lit(score_date).cast("date")) \
            .select(*MART_COLUMNS)

    (
        out.write
        .format("jdbc")
        .option("url", jdbc_url(PG_MART_DB))
        .option("dbtable", "loan_offers")
        .option("user", PG_USER)
        .option("password", PG_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", 1000)
        # append, not overwrite: overwrite would DROP the table and destroy
        # every previous day's history. The DELETE above handles today.
        .mode("append")
        .save()
    )
    return out.count()


def write_metrics(run_id: str, score_date: str, metrics: dict):
    """Persist data quality metrics so trends are queryable, not just logged."""
    rows = [(run_id, score_date, k, float(v)) for k, v in metrics.items()]
    with psycopg2.connect(**pg_params(PG_MART_DB)) as conn:
        with conn.cursor() as cur:
            cur.executemany("""
                INSERT INTO pipeline_metrics (run_id, score_date, metric_name, metric_value)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (run_id, metric_name) DO UPDATE
                  SET metric_value = EXCLUDED.metric_value,
                      recorded_at  = NOW()
            """, rows)
        conn.commit()