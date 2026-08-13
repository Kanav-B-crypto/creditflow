"""All cleaning logic. Every function takes a DataFrame and returns a DataFrame."""
from pyspark.sql import DataFrame, functions as F

# The seeder writes dates in three formats. We try each and take the first hit.
DATE_FORMATS = ["yyyy-MM-dd", "dd/MM/yyyy", "dd-MMM-yyyy"]

TS_FORMATS = [
    "yyyy-MM-dd HH:mm:ss.SSSSSS",
    "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd'T'HH:mm:ss",
]


def parse_multi_date(col):
    """Try every known format, return the first that parses. Null if none do."""
    return F.coalesce(*[F.to_date(col, fmt) for fmt in DATE_FORMATS])


def parse_multi_timestamp(col):
    """Epoch seconds arrive as bare digits; everything else is a datetime string."""
    epoch = F.when(
        col.rlike(r"^\d{9,11}$"),
        F.to_timestamp(F.from_unixtime(col.cast("long")))
    )
    strings = F.coalesce(*[F.to_timestamp(col, fmt) for fmt in TS_FORMATS])
    return F.coalesce(epoch, strings)


def parse_money(col):
    """'Rs.45,000.00' / '  4500.00  ' / '45,000.00'  ->  45000.00"""
    # Strip the currency prefix FIRST. The generic filter below keeps '.'
    # as valid, so 'Rs.45,000.00' would otherwise become '.45000.00' -
    # two decimal points, and the cast silently returns null.
    no_prefix = F.regexp_replace(F.trim(col), r"(?i)^rs\.?\s*", "")
    stripped = F.regexp_replace(no_prefix, r"[^0-9.\-]", "")
    return F.when(stripped != "", stripped.cast("decimal(14,2)"))


def clean_customers(df: DataFrame) -> DataFrame:
    return (
        df
        .dropDuplicates(["customer_id"])
        .withColumn("city", F.trim(F.col("city")))
        .withColumn("full_name", F.trim(F.col("full_name")))
        # 'Salaried' / 'salaried' / 'SELF EMPLOYED' -> one canonical form
        .withColumn(
            "employment_type",
            F.upper(F.regexp_replace(F.trim(F.col("employment_type")), r"[\s_]+", "-"))
        )
        # income is nullable by design - 8% of customers never completed KYC.
        # We keep the null rather than guessing here; the scorer decides.
        .withColumn("monthly_income", F.col("monthly_income").cast("decimal(12,2)"))
        # Ages of 0, -5 and 150 are data entry errors, not real people.
        # Null them out rather than dropping the customer entirely.
        .withColumn(
            "age",
            F.when((F.col("age") >= 18) & (F.col("age") <= 100), F.col("age"))
        )
        .withColumn("account_opened", parse_multi_date(F.col("account_opened")))
        .select(
            "customer_id", "full_name", "city", "age",
            "monthly_income", "employment_type", "account_opened",
        )
    )


def clean_transactions(df: DataFrame) -> DataFrame:
    return (
        df
        # 3% of rows are exact duplicates from a double-posting bug.
        # txn_ref is the natural key, so dedupe on that rather than the full row -
        # a full-row dedupe would miss duplicates that differ only in ingested_at.
        .dropDuplicates(["txn_ref"])
        .withColumn("amount", parse_money(F.col("amount")))
        .withColumn("txn_date", parse_multi_date(F.col("txn_date")))
        .withColumn("txn_type", F.upper(F.trim(F.col("txn_type"))))
        .withColumn("category", F.lower(F.trim(F.col("category"))))
        .withColumn("channel", F.upper(F.trim(F.col("channel"))))
        # 3% of rows predate the status field. Absent status is not the same
        # as a failure, so we default to SUCCESS rather than nulling - a null
        # would silently deflate every bounce count downstream.
        .withColumn("status", F.coalesce(F.upper(F.trim(F.col("status"))), F.lit("SUCCESS")))
        .select("txn_ref", "customer_id", "txn_date", "amount",
                "txn_type", "category", "channel", "status")
    )


def clean_app_events(df: DataFrame) -> DataFrame:
    is_json = F.col("device_raw").startswith("{")

    # Schema drift: device is a nested object on new app versions, a bare
    # string on old ones, and missing entirely on some events. Unify to one
    # column instead of quarantining, since the OS is all we actually need.
    device_os = F.when(is_json, F.get_json_object(F.col("device_raw"), "$.os")) \
                 .otherwise(F.col("device_raw"))

    app_version = F.when(is_json, F.get_json_object(F.col("device_raw"), "$.app_version"))

    return (
        df
        # 4% duplicates from mobile retry storms
        .dropDuplicates(["event_id"])
        .withColumn("event_ts", parse_multi_timestamp(F.col("event_ts_raw")))
        .withColumn("device_os", F.upper(F.trim(device_os)))
        .withColumn("app_version", app_version)
        .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
        .withColumn("screen", F.lower(F.trim(F.col("screen"))))
        .select("event_id", "customer_id", "event_type", "screen", "session_id",
                "event_ts", "device_os", "app_version", "session_duration_sec")
    )


def orphan_report(child: DataFrame, customers: DataFrame, label: str) -> dict:
    """
    Orphans are child rows whose customer_id isn't in the customer table -
    usually snapshot skew between extracts, not corruption.

    We drop them from scoring but report the rate, so a spike (1% -> 40%,
    meaning the customer extract failed) surfaces instead of the output
    silently shrinking.
    """
    total = child.count()
    keys = customers.select("customer_id").distinct()
    matched = child.join(keys, "customer_id", "left_semi").count()
    orphans = total - matched

    return {
        "source": label,
        "total_rows": total,
        "matched_rows": matched,
        "orphan_rows": orphans,
        "orphan_pct": round(orphans / total * 100, 2) if total else 0.0,
    }