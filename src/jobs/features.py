"""
Feature engineering: collapse many rows per customer into one, then join.

Aggregate BEFORE joining. A customer with 40 transactions and 30 events
would produce 40 x 30 = 1,200 rows if joined raw - a cartesian blowup.
Aggregating each side to one row per customer first keeps the join 1:1.
"""
from pyspark.sql import DataFrame, Window, functions as F


def transaction_features(txns: DataFrame) -> DataFrame:
    """
    One row per customer, derived from their transaction history.

    Each feature is a hypothesis about who repays loans - not just a
    count for the sake of counting.
    """
    max_date = txns.agg(F.max("txn_date")).collect()[0][0]

    is_emi     = (F.col("category") == "emi")
    is_salary  = (F.col("category") == "salary") & (F.col("txn_type") == "CREDIT")
    is_failed  = (F.col("status") == "FAILED")
    is_debit   = (F.col("txn_type") == "DEBIT") & (F.col("status") == "SUCCESS")

    return (
        txns
        .filter(F.col("txn_date").isNotNull() & F.col("amount").isNotNull())
        .groupBy("customer_id")
        .agg(
            F.count("*").alias("txn_count"),

            # --- repayment behaviour: the strongest risk signal we have ---
            F.count(F.when(is_emi, 1)).alias("emi_total"),
            F.count(F.when(is_emi & is_failed, 1)).alias("emi_bounce_count"),
            F.sum(F.when(is_emi & ~is_failed, F.col("amount"))).alias("emi_paid_total"),

            # --- income stability ---
            # distinct months with a salary credit. 12/12 = steady job,
            # 4/12 = irregular income even if the annual total looks fine.
            F.countDistinct(
                F.when(is_salary, F.date_format("txn_date", "yyyy-MM"))
            ).alias("salary_credit_months"),
            F.avg(F.when(is_salary, F.col("amount"))).alias("avg_salary_credit"),

            # --- spending ---
            F.sum(F.when(is_debit, F.col("amount"))).alias("total_debit"),
            F.count(F.when(is_debit, 1)).alias("debit_count"),

            # --- account activity ---
            F.count(
                F.when(F.datediff(F.lit(max_date), F.col("txn_date")) <= 90, 1)
            ).alias("txn_count_90d"),
            F.max("txn_date").alias("last_txn_date"),
        )
        # Bounce RATE matters more than raw count: 3 bounces out of 12 EMIs
        # is a different customer from 3 out of 60.
        .withColumn(
            "emi_bounce_rate",
            F.when(F.col("emi_total") > 0,
                   F.col("emi_bounce_count") / F.col("emi_total")).otherwise(0.0)
        )
        .withColumn("has_loan", F.col("emi_total") > 0)
        .withColumn("avg_monthly_debit", F.coalesce(F.col("total_debit"), F.lit(0)) / 12)
    )


def app_features(events: DataFrame) -> DataFrame:
    """One row per customer, derived from their mobile app behaviour."""
    return (
        events
        .filter(F.col("event_ts").isNotNull())
        .groupBy("customer_id")
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("session_id").alias("session_count"),
            F.countDistinct(F.to_date("event_ts")).alias("active_days"),

            # Intent: someone repeatedly checking the loan calculator is
            # actively shopping for credit.
            F.count(F.when(F.col("event_type") == "loan_calculator", 1))
             .alias("loan_calculator_views"),
            F.count(F.when(F.col("event_type") == "offer_viewed", 1))
             .alias("offer_views"),

            # Onboarding completion - abandoned KYC is a real risk marker.
            F.max(F.when(F.col("event_type") == "kyc_upload", 1).otherwise(0))
             .cast("boolean").alias("kyc_completed"),

            F.avg("session_duration_sec").alias("avg_session_sec"),
            F.max("event_ts").alias("last_seen_at"),

            # Most-used OS. Not a risk signal - kept for the dashboard.
            F.first("device_os", ignorenulls=True).alias("primary_device_os"),
        )
    )


def build_customer_360(customers: DataFrame,
                       txn_feats: DataFrame,
                       app_feats: DataFrame) -> DataFrame:
    """
    Join the three one-row-per-customer tables into a single wide table.

    LEFT joins from customers, not inner joins: a customer with no app
    activity still deserves a loan decision based on their banking history.
    Inner joining here would silently drop everyone who never opened the app.
    """
    df = (
        customers
        .join(txn_feats, "customer_id", "left")
        .join(app_feats, "customer_id", "left")
    )

    # Absent app data means "no activity", which is 0 - not unknown.
    zero_fill = [
        "txn_count", "emi_total", "emi_bounce_count", "salary_credit_months",
        "debit_count", "txn_count_90d", "event_count", "session_count",
        "active_days", "loan_calculator_views", "offer_views",
    ]
    df = df.fillna(0, subset=zero_fill)
    df = df.fillna({"emi_bounce_rate": 0.0, "avg_monthly_debit": 0.0})
    df = df.withColumn("has_loan", F.coalesce(F.col("has_loan"), F.lit(False)))
    df = df.withColumn("kyc_completed", F.coalesce(F.col("kyc_completed"), F.lit(False)))

    # Income is deliberately NOT zero-filled. Missing income is unknown,
    # not zero - and treating it as zero would make 8% of customers look
    # destitute rather than unverified.
    return df