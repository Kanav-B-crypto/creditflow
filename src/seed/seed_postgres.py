"""Seed bank_source with deliberately dirty customer + transaction data."""
import random
from datetime import date, timedelta
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_batch
from faker import Faker

from src.config import pg_params, PG_SOURCE_DB, N_CUSTOMERS, N_TRANSACTIONS, SEED

fake = Faker("en_IN")
Faker.seed(SEED)
random.seed(SEED)

DATE_FORMATS = ["%Y-%m-%d", "%d/%m/%Y", "%d-%b-%Y"]

EMPLOYMENT = [
    "Salaried", "salaried", "SALARIED",
    "Self-Employed", "self employed", "SELF EMPLOYED",
    "Student", "student",
]

CATEGORIES = ["salary", "emi", "upi", "atm", "bills", "shopping", "insurance"]
CHANNELS   = ["NEFT", "UPI", "ATM", "IMPS", "neft", "upi"]


def messy_date(d: date) -> str:
    """Same date, three different string formats. Downstream has to unify."""
    return d.strftime(random.choice(DATE_FORMATS))


def messy_amount(value: float) -> str:
    """Currency symbols, thousands separators, stray whitespace."""
    r = random.random()
    if r < 0.05:
        return f"Rs.{value:,.2f}"
    if r < 0.10:
        return f"  {value:.2f}  "
    if r < 0.15:
        return f"{value:,.2f}"
    return f"{value:.2f}"


def build_customers():
    """
    Returns rows plus a hidden behavioural profile per customer.

    The profile never lands in the database - it's the invisible truth that
    drives how their transactions look. Real customers differ; without this,
    every aggregate comes out identical and the scorer has nothing to
    separate people on.
    """
    rows = []
    profiles = {}

    for i in range(1, N_CUSTOMERS + 1):
        cid = f"CUST_{i:05d}"
        employment = random.choice(EMPLOYMENT)
        is_salaried = "salar" in employment.lower()

        # Most people never bounce. A small tail bounces a lot.
        bounce_rate = random.choices(
            [0.00, 0.05, 0.25, 0.55],
            weights=[55, 25, 15, 5],
        )[0]

        # Salaried people get paid every month; self-employed income is patchy.
        salary_months = random.randint(10, 12) if is_salaried else random.randint(2, 8)

        profiles[cid] = {
            "bounce_rate": bounce_rate,
            "salary_months": salary_months,
            "has_loan": random.random() < 0.6,      # 60% already service an EMI
            "base_salary": random.randint(15000, 250000),
        }

        income = None if random.random() < 0.08 else str(profiles[cid]["base_salary"])
        age = random.choice([0, -5, 150]) if random.random() < 0.02 else random.randint(21, 65)

        city = fake.city()
        if random.random() < 0.15:
            city = f" {city} "

        opened = fake.date_between(start_date="-8y", end_date="-6m")

        rows.append((cid, fake.name(), city, age, income, employment, messy_date(opened)))

    return rows, profiles


def messy_status(value: str) -> str:
    """Same mess treatment as everything else: inconsistent case, some nulls."""
    r = random.random()
    if r < 0.03:
        return None                    # legacy rows predate the status field
    if r < 0.08:
        return value.lower()
    return value


def build_transactions(profiles):
    """
    Three kinds of transaction, generated per customer so the aggregates
    downstream actually differ between people:

      salary credits - monthly for stable earners, patchy for the rest
      EMI debits     - monthly, failing at that customer's bounce rate
      misc spending  - background noise

    category and txn_type are now coupled (salary is always a CREDIT, EMI
    always a DEBIT), because the previous independent draw produced
    nonsense like a salary debit.
    """
    rows = []
    today = date.today()
    counter = 0

    def ref():
        nonlocal counter
        counter += 1
        return f"TXN{counter:07d}"

    def month_ago(m, day_jitter=3):
        return today - timedelta(days=30 * m + random.randint(0, day_jitter))

    for cid, p in profiles.items():
        # --- salary credits ---
        for m in random.sample(range(12), p["salary_months"]):
            amt = p["base_salary"] * random.uniform(0.95, 1.05)
            rows.append((ref(), cid, messy_date(month_ago(m)), messy_amount(amt),
                         "CREDIT", "salary", "NEFT", messy_status("SUCCESS")))

        # --- EMI debits, some of which bounce ---
        if p["has_loan"]:
            emi_amt = p["base_salary"] * random.uniform(0.08, 0.30)
            for m in range(12):
                failed = random.random() < p["bounce_rate"]
                rows.append((ref(), cid, messy_date(month_ago(m, 2)),
                             messy_amount(emi_amt), "DEBIT", "emi", "IMPS",
                             messy_status("FAILED" if failed else "SUCCESS")))

        # --- everyday spending ---
        for _ in range(random.randint(8, 24)):
            cat = random.choice(["upi", "atm", "bills", "shopping", "insurance"])
            amt = random.uniform(100, 25000)
            # ~1% of ordinary payments fail for technical reasons
            status = "FAILED" if random.random() < 0.01 else "SUCCESS"
            rows.append((ref(), cid, messy_date(month_ago(random.randint(0, 11), 29)),
                         messy_amount(amt), "DEBIT", cat,
                         random.choice(CHANNELS), messy_status(status)))

    # 1% orphans: transactions for customers not in the customer extract
    for _ in range(int(len(rows) * 0.01)):
        ghost = f"CUST_9{random.randint(1000, 9999)}"
        rows.append((ref(), ghost, messy_date(month_ago(random.randint(0, 11))),
                     messy_amount(random.uniform(100, 50000)), "DEBIT",
                     random.choice(CATEGORIES), random.choice(CHANNELS), "SUCCESS"))

    # 3% exact duplicates: the classic double-posting bug
    rows.extend(random.sample(rows, k=int(len(rows) * 0.03)))
    random.shuffle(rows)
    return rows


def main():
    schema = Path("sql/source_schema.sql").read_text()

    with psycopg2.connect(**pg_params(PG_SOURCE_DB)) as conn:
        with conn.cursor() as cur:
            print("Creating schema...")
            cur.execute(schema)

            customers, profiles = build_customers()
            print(f"Inserting {len(customers)} customers...")
            execute_batch(cur, """
                INSERT INTO customers
                  (customer_id, full_name, city, age, monthly_income,
                   employment_type, account_opened)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, customers, page_size=500)

            txns = build_transactions(profiles)
            print(f"Inserting {len(txns)} transactions (incl. duplicates)...")
            execute_batch(cur, """
                INSERT INTO transactions
                  (txn_ref, customer_id, txn_date, amount,
                   txn_type, category, channel, status)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """, txns, page_size=1000)

        conn.commit()

    print("Postgres seeded.")


if __name__ == "__main__":
    main()