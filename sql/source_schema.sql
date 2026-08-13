-- Raw source tables. Almost everything is TEXT on purpose:
-- real source systems dump strings and let downstream deal with it.

DROP TABLE IF EXISTS transactions;
DROP TABLE IF EXISTS customers;

CREATE TABLE customers (
    customer_id      TEXT PRIMARY KEY,
    full_name        TEXT,
    city             TEXT,
    age              INTEGER,
    monthly_income   TEXT,
    employment_type  TEXT,
    account_opened   TEXT,
    ingested_at      TIMESTAMP DEFAULT NOW()
);

-- No FOREIGN KEY on customer_id, deliberately.
-- Legacy ledgers routinely lack referential integrity, which is
-- how orphan transactions get into the wild.
CREATE TABLE transactions (
    row_id       BIGSERIAL PRIMARY KEY,
    txn_ref      TEXT,
    customer_id  TEXT,
    txn_date     TEXT,
    amount       TEXT,
    txn_type     TEXT,
    category     TEXT,
    channel      TEXT,
    status       TEXT,
    ingested_at  TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_txn_customer ON transactions (customer_id);