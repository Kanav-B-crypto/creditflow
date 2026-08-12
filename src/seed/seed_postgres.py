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
    rows = []
    for i in range(1, N_CUSTOMERS + 1):
        cid = f"CUST_{i:05d}"

        # 8% missing income -> forces an imputation decision downstream
        income = None if random.random() < 0.08 else f"{random.randint(15000, 250000)}"

        # 2% impossible ages -> forces a validity rule
        age = random.choice([0, -5, 150]) if random.random() < 0.02 else random.randint(21, 65)

        # trailing whitespace on some cities
        city = fake.city()
        if random.random() < 0.15:
            city = f" {city} "

        opened = fake.date_between(start_date="-8y", end_date="-6m")

        rows.append((
            cid, fake.name(), city, age, income,
            random.choice(EMPLOYMENT), messy_date(opened),
        ))
    return rows


def build_transactions(customer_ids):
    rows = []
    today = date.today()

    for i in range(N_TRANSACTIONS):
        # 1% orphans: transactions pointing at customers that don't exist
        if random.random() < 0.01:
            cid = f"CUST_9{random.randint(1000, 9999)}"
        else:
            cid = random.choice(customer_ids)

        txn_date = today - timedelta(days=random.randint(0, 365))
        txn_type = random.choices(["CREDIT", "DEBIT"], weights=[30, 70])[0]
        amount = random.uniform(100, 90000)

        rows.append((
            f"TXN{i:07d}", cid, messy_date(txn_date), messy_amount(amount),
            txn_type, random.choice(CATEGORIES), random.choice(CHANNELS),
        ))

    # 3% exact duplicates: the classic double-posting bug
    dupes = random.sample(rows, k=int(len(rows) * 0.03))
    rows.extend(dupes)
    random.shuffle(rows)
    return rows


def main():
    schema = Path("sql/source_schema.sql").read_text()

    with psycopg2.connect(**pg_params(PG_SOURCE_DB)) as conn:
        with conn.cursor() as cur:
            print("Creating schema...")
            cur.execute(schema)

            customers = build_customers()
            print(f"Inserting {len(customers)} customers...")
            execute_batch(cur, """
                INSERT INTO customers
                  (customer_id, full_name, city, age, monthly_income,
                   employment_type, account_opened)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, customers, page_size=500)

            txns = build_transactions([c[0] for c in customers])
            print(f"Inserting {len(txns)} transactions (incl. duplicates)...")
            execute_batch(cur, """
                INSERT INTO transactions
                  (txn_ref, customer_id, txn_date, amount,
                   txn_type, category, channel)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, txns, page_size=1000)

        conn.commit()

    print("Postgres seeded.")


if __name__ == "__main__":
    main()