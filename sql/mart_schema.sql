-- The analytics mart. Unlike bank_source, everything here is properly
-- typed - this is our contract with the business, not a raw dump.

CREATE TABLE IF NOT EXISTS loan_offers (
    score_date            DATE           NOT NULL,
    customer_id           TEXT           NOT NULL,

    -- customer attributes
    full_name             TEXT,
    city                  TEXT,
    age                   INTEGER,
    monthly_income        DECIMAL(12,2),
    employment_type       TEXT,
    account_opened        DATE,

    -- banking features
    txn_count             INTEGER,
    emi_total             INTEGER,
    emi_bounce_count      INTEGER,
    emi_bounce_rate       DECIMAL(5,4),
    salary_credit_months  INTEGER,
    avg_monthly_debit     DECIMAL(14,2),
    txn_count_90d         INTEGER,
    has_loan              BOOLEAN,

    -- app behaviour features
    event_count           INTEGER,
    session_count         INTEGER,
    active_days           INTEGER,
    loan_calculator_views INTEGER,
    kyc_completed         BOOLEAN,
    primary_device_os     TEXT,

    -- the decision
    credit_score          DECIMAL(5,1),
    risk_band             TEXT,
    knocked_out           BOOLEAN,
    approved              BOOLEAN,
    sanctioned_amount     DECIMAL(14,2),
    interest_rate         DECIMAL(4,2),
    decision_reason       TEXT,
    scored_at             TIMESTAMP,

    -- One offer per customer per day. This is what makes re-runs safe:
    -- a duplicate insert is rejected by the database, not just by our code.
    PRIMARY KEY (score_date, customer_id)
);

CREATE INDEX IF NOT EXISTS idx_offers_band ON loan_offers (score_date, risk_band);
CREATE INDEX IF NOT EXISTS idx_offers_customer ON loan_offers (customer_id);

-- Data quality metrics, one row per pipeline run. Keeps the orphan rate
-- and row counts queryable over time so a spike is visible rather than
-- buried in a log file nobody reads.
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    run_id       TEXT           NOT NULL,
    score_date   DATE           NOT NULL,
    metric_name  TEXT           NOT NULL,
    metric_value DECIMAL(14,4),
    recorded_at  TIMESTAMP      DEFAULT NOW(),
    PRIMARY KEY (run_id, metric_name)
);