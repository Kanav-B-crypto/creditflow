"""Central config. Reads env vars, falls back to host-friendly defaults."""
import os

# --- Postgres ---
# Inside Docker, compose sets PG_HOST=postgres / PG_PORT=5432.
# On your laptop, the defaults below hit the mapped port instead.
PG_HOST     = os.getenv("PG_HOST", "localhost")
PG_PORT     = int(os.getenv("PG_PORT", "5433"))
PG_USER     = os.getenv("PG_USER", "creditflow")
PG_PASSWORD = os.getenv("PG_PASSWORD", "creditflow")
PG_SOURCE_DB = os.getenv("PG_SOURCE_DB", "bank_source")
PG_MART_DB   = os.getenv("PG_MART_DB", "analytics")

# --- MongoDB ---
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27018")
MONGO_DB  = os.getenv("MONGO_DB", "app_logs")
MONGO_COLLECTION = "app_events"

# --- Volumes ---
N_CUSTOMERS    = 500
N_TRANSACTIONS = 20_000
N_APP_EVENTS   = 15_000
SEED = 42          # fixed seed => same fake data every run => reproducible


def pg_params(database: str) -> dict:
    return {
        "host": PG_HOST,
        "port": PG_PORT,
        "user": PG_USER,
        "password": PG_PASSWORD,
        "dbname": database,
    }


def jdbc_url(database: str) -> str:
    return f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{database}"