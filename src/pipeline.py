"""Step 3 runner: extract, clean, and report on data quality."""
import uuid
from datetime import date

from src.jobs.load import ensure_mart_schema, delete_partition, write_offers, write_metrics

from src.jobs.features import transaction_features, app_features, build_customer_360
from src.jobs.score import score_customers 
from pyspark.sql import functions as F

from src.jobs.spark_session import get_spark
from src.jobs.extract import read_pg_table, read_app_events
from src.jobs.transform import (
    clean_customers, clean_transactions, clean_app_events, orphan_report,
)


def main():
    spark = get_spark("creditflow-step3")

    print("\n=== EXTRACT ===")
    raw_customers = read_pg_table(spark, "customers")
    raw_txns      = read_pg_table(spark, "transactions")
    raw_events    = read_app_events(spark)

    n_cust_raw = raw_customers.count()
    n_txn_raw  = raw_txns.count()
    n_evt_raw  = raw_events.count()
    print(f"customers    : {n_cust_raw:>7,}")
    print(f"transactions : {n_txn_raw:>7,}")
    print(f"app_events   : {n_evt_raw:>7,}")

    print("\n=== TRANSFORM ===")
    customers = clean_customers(raw_customers).cache()
    txns      = clean_transactions(raw_txns).cache()
    events    = clean_app_events(raw_events).cache()

    print(f"transactions after dedupe : {txns.count():>7,}  "
          f"(dropped {n_txn_raw - txns.count():,})")
    print(f"app_events   after dedupe : {events.count():>7,}  "
          f"(dropped {n_evt_raw - events.count():,})")

    print("\n=== DATA QUALITY ===")
    unparsed_dates = txns.filter(F.col("txn_date").isNull()).count()
    unparsed_amts  = txns.filter(F.col("amount").isNull()).count()
    null_income    = customers.filter(F.col("monthly_income").isNull()).count()
    bad_ages       = customers.filter(F.col("age").isNull()).count()
    no_device      = events.filter(F.col("device_os").isNull()).count()

    print(f"transactions with unparseable date : {unparsed_dates:,}")
    print(f"transactions with unparseable amount: {unparsed_amts:,}")
    print(f"customers with missing income      : {null_income:,} "
          f"({null_income / customers.count() * 100:.1f}%)")
    print(f"customers with invalid age nulled  : {bad_ages:,}")
    print(f"events with no device info         : {no_device:,}")

    for report in [
        orphan_report(txns, customers, "transactions"),
        orphan_report(events, customers, "app_events"),
    ]:
        print(f"orphans in {report['source']:<13}: "
              f"{report['orphan_rows']:,} / {report['total_rows']:,} "
              f"({report['orphan_pct']}%)")

    print("\n=== FEATURES ===")
    txn_feats = transaction_features(txns)
    app_feats = app_features(events)
    print(f"customers with transaction features : {txn_feats.count():>5,}")
    print(f"customers with app features         : {app_feats.count():>5,}")

    c360 = build_customer_360(customers, txn_feats, app_feats).cache()
    print(f"customer_360 rows                   : {c360.count():>5,}  "
          f"(expect {customers.count():,} - one per customer, no blowup)")

    print("\n=== SCORING ===")
    scored = score_customers(c360).cache()

    scored.groupBy("risk_band").count().orderBy("risk_band").show()

    approved = scored.filter(F.col("approved")).count()
    print(f"approved: {approved:,} / {scored.count():,}")

    scored.select(
        F.min("credit_score").alias("min"),
        F.avg("credit_score").alias("avg"),
        F.max("credit_score").alias("max"),
    ).show()

    print("\n=== LOAD ===")
    run_id = uuid.uuid4().hex[:12]
    score_date = date.today().isoformat()
    print(f"run_id     : {run_id}")
    print(f"score_date : {score_date}")

    ensure_mart_schema()

    deleted = delete_partition(score_date)
    if deleted:
        print(f"cleared {deleted:,} existing rows for {score_date} (re-run)")

    written = write_offers(scored, score_date)
    print(f"wrote {written:,} rows to analytics.loan_offers")

    txn_orphans = orphan_report(txns, customers, "transactions")
    evt_orphans = orphan_report(events, customers, "app_events")

    write_metrics(run_id, score_date, {
        "source_customers":       customers.count(),
        "source_transactions":    n_txn_raw,
        "source_app_events":      n_evt_raw,
        "txn_orphan_pct":         txn_orphans["orphan_pct"],
        "event_orphan_pct":       evt_orphans["orphan_pct"],
        "offers_written":         written,
        "approved_count":         approved,
        "approval_rate_pct":      round(approved / written * 100, 2),
    })
    print("metrics written to analytics.pipeline_metrics")

    spark.stop()


if __name__ == "__main__":
    main()