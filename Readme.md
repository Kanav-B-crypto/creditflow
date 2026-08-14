# CreditFlow

**A daily batch pipeline that joins a bank's transaction ledger with its mobile app event logs to produce per-customer credit risk scores and pre-approved loan offers.**

Two sources that were never designed to fit together — a relational ledger where money is stored as `Rs.45,000.00` strings, and a document store where the same field arrives as an object, a string, or not at all. The pipeline reconciles them, scores every customer, and publishes a mart the lending team reads each morning.

Built with PySpark, orchestrated with Apache Airflow, containerised with Docker Compose.

---

## Architecture

```mermaid
flowchart LR
    subgraph sources["Source systems"]
        PG[("PostgreSQL<br/>bank_source<br/><br/>customers<br/>transactions")]
        MG[("MongoDB<br/>app_logs<br/><br/>app_events")]
    end

    subgraph pipeline["Airflow DAG · daily 02:00"]
        E["extract<br/><small>JDBC + pymongo</small>"]
        T["transform<br/><small>clean, dedupe,<br/>quality gate</small>"]
        S["score<br/><small>aggregate, join,<br/>rule engine</small>"]
        L["load<br/><small>idempotent<br/>upsert</small>"]
        C["cleanup"]
    end

    subgraph mart["Analytics mart"]
        LO[("PostgreSQL<br/>analytics<br/><br/>loan_offers<br/>pipeline_metrics")]
    end

    subgraph serving["Serving"]
        API["Express API"]
        UI["React dashboard"]
    end

    PG --> E
    MG --> E
    E -->|parquet| T
    T -->|parquet| S
    S -->|parquet| L
    L --> C
    L --> LO
    LO --> API --> UI
```

Tasks pass **paths to Parquet files**, not data. Airflow tasks are separate processes, so a DataFrame in one doesn't exist in the next. XCom carries only small metadata — the orphan rate and row counts — since it's capped around 48KB and lives in Airflow's own metadata database.

---

## What the pipeline actually does

| Stage | Input | Output |
|---|---|---|
| Extract | 500 customers, 15,521 transactions, 15,600 app events | Raw Parquet, untouched |
| Transform | Raw Parquet | Typed, deduplicated, schema-unified |
| Score | ~15,000 clean rows | 500 rows — one decision per customer |
| Load | 500 scored rows | `analytics.loan_offers`, partitioned by date |

**56 raw rows in, 1 decision out** for a typical customer.

---

## The data quality problems, and what was done about them

The source data is synthetic but the failure modes are not invented — each one is a thing that happens to real extracts.

| Problem | Rate | Decision | Why |
|---|---|---|---|
| Three date formats (`2026-03-14`, `14/03/2026`, `14-Mar-2026`) | mixed | `coalesce` across parse attempts | Different upstream systems and locales |
| Amounts as text: `Rs.45,000.00`, `  4500.00  ` | ~15% | Strip currency prefix, then non-numerics, then cast | CSV exports that kept display formatting |
| `device` as object / bare string / absent | 15% absent | Normalise to a single `device_os` column | Mobile SDK changed shape between app versions — genuine schema drift |
| `timestamp` as epoch int / ISO string / BSON date | mixed | Regex-detect epoch, else try format list | Different SDK versions on live clients |
| Missing income | 8% | Keep the null; penalise in scoring, don't impute | Inventing financial data is worse than admitting ignorance |
| Ages of 0, -5, 150 | 2% | Null the field, keep the customer | One bad column shouldn't delete a real person |
| Duplicate transactions | 3% | Dedupe on `txn_ref`, the natural key | Full-row dedupe would miss rows differing only in `ingested_at` |
| Orphan `customer_id` values | 1% txns, 5% events | Inner-join away, **but publish the rate as a metric** | Silent drops hide upstream breakage |
| `status` missing on old rows | 3% | Default to `SUCCESS`, not null | Treating unknown as failure would make legacy customers look artificially risky |

### On orphans specifically

An orphan is a transaction whose `customer_id` isn't in the customer table. The usual cause is **snapshot skew**: the customer extract runs at 23:00 and the transaction extract at 02:00, so anyone onboarded in between has transactions but no customer record. It self-heals the next day, which is exactly why it's easy to miss.

They're dropped from scoring — but the rate is written to `pipeline_metrics` every run, and `transform` raises if it exceeds 15%. A jump from 1% to 40% means the customer extract is incomplete, and publishing a mart that quietly lost a third of the book is worse than publishing nothing.

---

## Engineering decisions worth explaining

**Aggregate before joining.** A customer with 40 transactions and 30 app events produces 1,200 rows if joined raw — a cartesian blowup. Each source is collapsed to one row per customer first, so the join is 1:1 and the output is exactly 500 rows.

**Idempotent loads.** The DAG retries on failure, so the load must be safe to run twice. Each run deletes its own `score_date` partition before inserting, and a composite primary key on `(score_date, customer_id)` enforces it at the database level rather than trusting the code. Running the pipeline five times leaves 500 rows, not 2,500.

**`{{ ds }}`, not `date.today()`.** Airflow's logical date means backfilling last Tuesday writes to Tuesday's partition. With `today()`, every backfill would overwrite today and history could never be rebuilt.

**pymongo instead of the mongo-spark connector.** At 15,000 documents, reading through the driver and handing tuples to Spark is faster than the connector's overhead and avoids a version-compatibility matrix. At 15 million the tradeoff flips.

**Rules, not a model.** There are no default outcomes in this dataset to train against, so a model would have nothing to learn from. Rules are also auditable — lending regulation requires a stateable reason for refusal, which is what the `decision_reason` column carries.

**Separate mart database.** The lending team reads `analytics` and never touches `bank_source`. A slow dashboard query can't affect ingestion, and permissions are cleanly separable.

---

## The scoring model

A transparent points system starting at 78, with penalties and bonuses:

| Signal | Effect |
|---|---|
| EMI bounce rate | up to −55 (weighted heaviest — past repayment predicts future repayment) |
| Irregular salary credits | −10 to −30 depending on months covered |
| Unverified income | −20 |
| Thin file (never held credit) | −14 (absence of evidence isn't evidence of reliability) |
| Dormant account | −6 to −15 |
| Incomplete KYC | −10 |
| Clean 6+ month EMI history | +12 |
| Account tenure over 3 years | +5 |

Bands: **LOW** ≥ 72, **MEDIUM** ≥ 52, **HIGH** below.

**Knockout rules override the score entirely** — a bounce rate above 30%, four or more missed EMIs, or a fully dormant account is a hard decline regardless of how well the customer scores elsewhere. Without these, a customer bouncing 58% of their EMIs was being approved for a large loan on the strength of other signals.

The offer is the lower of what the customer can afford (40% of income, less existing EMI obligations, over 24–36 months) and what the product allows (₹15L for LOW, ₹5L for MEDIUM).

---

## Running it

**Prerequisites:** Docker Desktop, Python 3.10, Java 17, Node 20+.

```bash
git clone https://github.com/Kanav-B-crypto/creditflow.git
cd creditflow

# infrastructure: postgres (3 databases), mongodb, airflow
docker compose up -d --build

# python environment for the seeders
python -m venv venv
source venv/bin/activate        # Windows: .\venv\Scripts\Activate.ps1
pip install -r requirements.txt

# generate the messy source data
python -m src.seed.seed_postgres
python -m src.seed.seed_mongo
```

**Run the pipeline** — either through Airflow at http://localhost:8080 (`airflow` / `airflow`, unpause `creditflow_daily`, trigger), or directly:

```bash
docker compose exec airflow-scheduler python -m src.pipeline
```

**Serve the results:**

```bash
cd api && npm install && npm run dev          # http://localhost:4000
cd dashboard && npm install && npm run dev    # http://localhost:5173
```

| Service | URL |
|---|---|
| Dashboard | http://localhost:5173 |
| API | http://localhost:4000/api/summary |
| Airflow | http://localhost:8080 |
| Postgres | `localhost:5433` |
| MongoDB | `localhost:27018` |

---

## Project structure

```
creditflow/
├── dags/creditflow_dag.py        # DAG definition: extract → transform → score → load → cleanup
├── src/
│   ├── config.py                 # env-var config; same code runs on host and in container
│   ├── tasks.py                  # one function per Airflow task
│   ├── pipeline.py               # single-process runner, for local iteration
│   ├── seed/                     # synthetic data generators
│   └── jobs/
│       ├── spark_session.py
│       ├── extract.py            # JDBC + pymongo reads, no cleaning
│       ├── transform.py          # all cleaning logic
│       ├── features.py           # aggregate per customer, then join
│       ├── score.py              # rule engine
│       ├── load.py               # idempotent mart writes
│       └── staging.py            # parquet handoff between tasks
├── sql/
│   ├── source_schema.sql         # deliberately loose — TEXT columns, no FK
│   └── mart_schema.sql           # strictly typed — the contract with the business
├── api/                          # Express, reads the mart only
├── dashboard/                    # React + Vite
└── docker/                       # Airflow image with Java 17 + JDBC driver
```

`src/jobs/` module boundaries match the DAG's task boundaries, so a failure points at exactly one stage rather than somewhere in a long script.

---

## Limitations

Stated plainly, because they'd come up anyway:

- **Source data is synthetic.** The *failure modes* are realistic — schema drift, unparsed types, orphan keys, duplicate posting. The *values* are not; there was no attempt to model a real income distribution.
- **The orphan rate is dialled up.** Snapshot skew produces a fraction of a percent in practice. 1% was chosen so the handling path actually gets exercised.
- **No scale testing.** 15,000 rows on `local[*]`. This has never encountered a shuffle spill, data skew, or a partitioning decision — the problems Spark exists to solve.
- **The scorer is unvalidated.** There are no default outcomes to test against, so the thresholds are a business judgement, not a fitted result. Validating properly would mean scoring real customers and checking 6–12 months later whether the HIGH band actually defaulted more.
- **Batch, not real-time.** This computes pre-approved offers overnight. Application-driven scoring — a customer submits a request and gets an answer in under a second — is a different architecture entirely.