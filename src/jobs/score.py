"""
Rule-based credit risk scorer.

Rules, not a trained model: there are no default outcomes in this dataset
to train against. A model without labels would be theatre. Rules are also
auditable, which lending regulators actually require - you must be able to
tell a rejected applicant why.
"""
from pyspark.sql import DataFrame, functions as F

BASE_SCORE = 78

# Affordability: EMI shouldn't exceed this share of monthly income.
MAX_EMI_TO_INCOME = 0.40

# Sanctioned amount = affordable monthly payment x this multiple.
TENURE_MULTIPLE = {"LOW": 36, "MEDIUM": 24}

RATES = {"LOW": 11.5, "MEDIUM": 15.0}

# Product ceiling. Affordability alone produced offers of 18 lakh+ for
# MEDIUM-risk customers, which no unsecured personal loan product allows.
MAX_SANCTION = {"LOW": 1_500_000, "MEDIUM": 500_000}


def score_customers(df: DataFrame) -> DataFrame:
    """Apply the scoring rules and produce a loan decision per customer."""

    income = F.col("monthly_income")

    # --- penalties -----------------------------------------------------
    # Past repayment is the best predictor of future repayment, so this
    # is weighted heaviest.
    bounce_penalty = F.least(F.col("emi_bounce_rate") * 80, F.lit(55))

    salary_penalty = F.when(F.col("salary_credit_months") >= 10, 0) \
                      .when(F.col("salary_credit_months") >= 6, 10) \
                      .when(F.col("salary_credit_months") >= 3, 22) \
                      .otherwise(30)

    income_penalty = F.when(income.isNull(), 20).otherwise(0)

    dormancy_penalty = F.when(F.col("txn_count_90d") == 0, 15) \
                        .when(F.col("txn_count_90d") < 5, 6) \
                        .otherwise(0)

    kyc_penalty = F.when(F.col("kyc_completed"), 0).otherwise(10)

    age_penalty = F.when(F.col("age").isNull(), 5) \
                   .when((F.col("age") < 23) | (F.col("age") > 60), 8) \
                   .otherwise(0)

    # Thin file: never held credit, so there's no repayment record to judge.
    # Absence of evidence is not evidence of reliability - without this,
    # someone who has never borrowed scores identically to someone with a
    # spotless 12-month history, which is why 87% of customers were landing
    # in LOW.
    thin_file_penalty = F.when(~F.col("has_loan"), 14).otherwise(0)

    # --- bonuses -------------------------------------------------------
    clean_history_bonus = F.when(
        (F.col("emi_total") >= 6) & (F.col("emi_bounce_count") == 0), 12
    ).otherwise(0)

    tenure_bonus = F.when(
        F.months_between(F.current_date(), F.col("account_opened")) >= 36, 5
    ).otherwise(0)

    engagement_bonus = F.when(F.col("active_days") >= 30, 3).otherwise(0)

    raw_score = (
        F.lit(BASE_SCORE)
        - bounce_penalty - salary_penalty - income_penalty
        - dormancy_penalty - kyc_penalty - age_penalty - thin_file_penalty
        + clean_history_bonus + tenure_bonus + engagement_bonus
    )

    df = (
        df
        .withColumn("credit_score",
                    F.greatest(F.least(raw_score, F.lit(100)), F.lit(0))
                     .cast("decimal(5,1)"))
        .withColumn(
            "risk_band",
            F.when(F.col("credit_score") >= 72, "LOW")
             .when(F.col("credit_score") >= 52, "MEDIUM")
             .otherwise("HIGH")
        )
    )

    # --- knockout rules ------------------------------------------------
    # Hard rejections that override the score entirely. Real lending
    # policy works this way: a 30%+ bounce rate is disqualifying no matter
    # how well someone scores elsewhere. Without this, CUST_00434 was
    # approved for a large loan despite bouncing 58% of their EMIs.
    knockout = (
        (F.col("emi_bounce_rate") >= 0.30) |
        (F.col("emi_bounce_count") >= 4) |
        (F.col("txn_count_90d") == 0)
    )

    df = df.withColumn("knocked_out", knockout)
    df = df.withColumn(
        "risk_band",
        F.when(knockout, "HIGH").otherwise(F.col("risk_band"))
    )

    # --- the offer -----------------------------------------------------
    # Order matters: knockout reasons are checked first so a rejected
    # applicant is told the specific policy they failed, not a generic
    # "low score". Regulators require a stateable reason for refusal.
    df = df.withColumn(
        "decision_reason",
        F.when(F.col("emi_bounce_rate") >= 0.30, "Repayment history below policy threshold")
         .when(F.col("emi_bounce_count") >= 4, "Too many missed EMI payments")
         .when(F.col("txn_count_90d") == 0, "Account dormant - no activity in 90 days")
         .when(F.col("risk_band") == "HIGH", "Score below approval threshold")
         .when(income.isNull(), "Income unverified - manual review required")
         .otherwise("Approved")
    )

    # Income is required to size a loan. Someone can score well and still
    # be unofferable: we know they're reliable, not what they can afford.
    # That's a referral to manual review, not a rejection.
    df = df.withColumn(
        "approved",
        (F.col("risk_band") != "HIGH") & income.isNotNull()
    )

    # Existing EMI obligations reduce what's left to lend against.
    existing_emi = F.coalesce(
        F.when(F.col("has_loan"),
               F.col("emi_paid_total") / F.greatest(F.col("emi_total"), F.lit(1))),
        F.lit(0)
    )
    affordable_emi = F.greatest(income * MAX_EMI_TO_INCOME - existing_emi, F.lit(0))

    multiple = F.when(F.col("risk_band") == "LOW", TENURE_MULTIPLE["LOW"]) \
                .otherwise(TENURE_MULTIPLE["MEDIUM"])

    # Two independent limits: what the customer can afford, and what the
    # product allows. The offer is the lower of the two.
    band_cap = F.when(F.col("risk_band") == "LOW", MAX_SANCTION["LOW"]) \
                .otherwise(MAX_SANCTION["MEDIUM"])

    df = df.withColumn(
        "sanctioned_amount",
        F.when(F.col("approved"),
               F.least(F.round(affordable_emi * multiple, -3), band_cap))
         .otherwise(F.lit(0))
         .cast("decimal(14,2)")
    )

    df = df.withColumn(
        "interest_rate",
        F.when(F.col("approved"),
               F.when(F.col("risk_band") == "LOW", RATES["LOW"]).otherwise(RATES["MEDIUM"]))
         .cast("decimal(4,2)")
    )

    return df.withColumn("scored_at", F.current_timestamp())