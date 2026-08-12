"""Step 3 runner: extract, clean, and report on data quality."""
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

    print("\n=== SAMPLES ===")
    print("cleaned transactions:")
    txns.select("txn_ref", "txn_date", "amount", "category").show(8, truncate=False)

    print("device normalisation across all three source shapes:")
    events.groupBy("device_os").count().orderBy(F.desc("count")).show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()