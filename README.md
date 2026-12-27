# UPI Payment Reconciliation & Fraud Detection Pipeline

An end-to-end data engineering project in **PySpark**: it ingests three
independent UPI payment feeds (the payment app, the bank and the merchant
settlement file), cleans them, **reconciles** them against each other to find
lost or wrongly paid money, flags **fraud patterns**, and shows the results on
a **Streamlit dashboard**. **Apache Airflow** runs it one day at a time, in
Docker. Every check is scored against a known answer key.

> **All data is synthetic.** A seeded generator in this repository creates
> fictional users, merchants, banks and payments, and plants known problems in
> them. No real customer, bank, payment app or company data is used.

## Results

One run over 7 days of synthetic data (50,000 payments a day, about 10 lakh
rows across the three feeds, seed 42):

| | Precision | Recall |
|---|---|---|
| 7 reconciliation checks | **1.000** (zero false alarms) | 0.992 – 1.000 |
| 4 fraud rules | 0.933 – 1.000 | 0.700 – 0.999 |
| **All 11 checks together** | **0.986** | **0.952** |
| Data quality quarantine (1,596 bad rows) | 1.000 | 1.000 |

Money flagged in that run: **₹3.83 crore** of revenue leakage
(reconciliation) and **₹12.28 crore** of fraud exposure. Precision means
"when it raises an alert, how often is it right"; recall means "of all planted
problems, how many did it catch".

![Dashboard: headline numbers and detection accuracy](docs/images/dashboard-overview.png)

## The problem

A single UPI payment leaves a record in three systems that are run by
different parties and never fully agree:

- the **payment app** says whether the payment succeeded,
- the **bank** says whether money actually left the customer's account,
- the **settlement file** says what the merchant was paid, usually the next day.

When they disagree, money is lost or owed: a customer is debited for a payment
the app shows as failed, a merchant is never settled, or is settled twice. On
top of that, some payments that agree everywhere are still fraudulent. This
pipeline finds both kinds of problem automatically, and says how much money
each one involves.

## Architecture

```mermaid
flowchart LR
    gen["Data generator<br/>Python, seeded"]
    raw["Raw CSV feeds<br/>app, bank, settlements<br/>+ master data"]
    truth[("Ground truth<br/>answer key")]
    bronze["Bronze<br/>raw copy in Parquet<br/>incremental, idempotent"]
    silver["Silver<br/>typed and cleaned<br/>fix or quarantine"]
    quarantine[("Quarantine<br/>bad rows + reasons")]
    gold["Gold<br/>11 Spark SQL checks"]
    exceptions[("Exceptions<br/>+ daily summary")]
    evaluation["Evaluation<br/>precision / recall"]
    dash["Streamlit<br/>dashboard"]

    gen --> raw --> bronze --> silver --> gold --> exceptions --> dash
    silver --> quarantine --> evaluation
    exceptions --> evaluation --> dash
    gen --> truth -. "read only here" .-> evaluation

    classDef spark fill:#fff4e5,stroke:#f47230,color:#191919
    class bronze,silver,gold spark
```

The orange boxes are the PySpark pipeline. The ground truth goes **only** to the evaluation step. The pipeline itself
never sees it (a test enforces this), so the scores are an honest measure.

## Tech stack

| Area | Tools |
|---|---|
| Processing | PySpark 4.2, Spark SQL, window functions |
| Storage | Parquet, partitioned by date (medallion: bronze, silver, gold) |
| Data generation | Python, NumPy, Faker |
| Dashboard | Streamlit, Altair, pandas, PyArrow |
| Orchestration | Apache Airflow 3.4 (LocalExecutor, Postgres) in Docker Compose |
| Testing | pytest (72 tests) |
| Environment | GitHub Codespaces dev container: Python 3.12, Java 17, Docker |

## What each layer does

### Bronze: land the raw data safely

[`src/pipeline/bronze.py`](src/pipeline/bronze.py) copies the raw CSVs into
Parquet, keeping every column as text so bad values stay visible. Each row gets
lineage columns (`_source_file`, `_ingested_at`, `_batch_id`).

- **Incremental:** a manifest remembers each file's size and modification time,
  so a run only loads dates with new or changed files.
- **Idempotent:** it overwrites only the affected date partitions, so running
  it twice never duplicates rows.
- **Schema check:** every file's header is compared with the expected columns
  in [`schemas.py`](src/pipeline/schemas.py), and a mismatch stops the run.

### Silver: clean, type, fix or quarantine

[`src/pipeline/silver.py`](src/pipeline/silver.py) applies the rules in
[`silver_rules.py`](src/pipeline/silver_rules.py):

- **Repairs what is safe to repair** (`" success "` → `SUCCESS`,
  `"Rs. 120.00"` → `120.00`) and records each repair in `_dq_fixes`.
- **Quarantines what cannot be repaired** (missing payer or amount, negative
  amount, unreadable timestamp, unknown status), keeping the raw values and
  the reasons in `_dq_errors`. No row is silently dropped.
- **Converts types** with `try_cast` / `try_to_timestamp`, because Spark 4 runs
  in ANSI mode, where one bad value in a normal cast fails the whole job.
- **Collapses exact duplicates** into one row, keeping `_duplicate_count` so
  reconciliation can still report them.

### Gold: reconciliation and fraud checks in Spark SQL

[`src/pipeline/gold_checks.py`](src/pipeline/gold_checks.py) holds one SQL
query per check, with every threshold as a named constant.
[`gold.py`](src/pipeline/gold.py) runs them and writes an **exceptions** table
(each flagged payment, the money involved and a readable reason) and a
**daily summary**.

| Check | Type | How it is found |
|---|---|---|
| Debited but failed | Reconciliation | App says FAILED, bank says DEBITED (join) |
| Missing settlement | Reconciliation | Successful merchant payment with no settlement after T+1 (anti join) |
| Amount mismatch | Reconciliation | Settled amount differs from payment amount (refunds settle as negative) |
| Duplicate app record | Reconciliation | Silver received the same record more than once |
| Duplicate settlement | Reconciliation | One payment settled more than once (`GROUP BY … HAVING`) |
| Duplicate refund | Reconciliation | One payment refunded more than once (window count) |
| Orphan bank debit | Reconciliation | Bank debit with no app record at all (anti join) |
| Velocity burst | Fraud | 15+ payments by one user within 10 minutes (sliding `RANGE` window) |
| Unusually high amount | Fraud | Over 10× the user's average **and** in the top 1% for its category |
| Large payment at night | Fraud | ₹25,000+ between 1 and 5 AM by a user normally active by day |
| Mule account | Fraud | 20+ brand-new accounts paying the same person on one day |

Gold is rebuilt in full each run, because reconciliation compares records
across days: a payment settles the next day and a refund can come later.

[`src/pipeline/evaluate.py`](src/pipeline/evaluate.py) compares the
exceptions and the quarantine with the ground truth and saves precision and
recall per check to `data/gold/evaluation.csv`.

### Dashboard

[`src/dashboard/app.py`](src/dashboard/app.py) reads the gold tables with
pandas, so it needs no Spark and opens in about a second.

- **Overview:** transactions, revenue leakage, fraud exposure, rows
  quarantined, and money at risk per day
- **Reconciliation / Fraud:** checks ranked by money or by count, and the users
  with the most fraud alerts
- **Data quality:** why rows were quarantined, per source
- **Detection accuracy:** precision and recall for every check
- **Exceptions:** search by RRN or VPA, filter by check, download as CSV

![Where the money leaks: reconciliation checks ranked by money at risk](docs/images/reconciliation.png)

![Precision and recall for every check](docs/images/detection-accuracy.png)

### Orchestration: Airflow

[`airflow/dags/upi_recon_daily.py`](airflow/dags/upi_recon_daily.py) runs the
pipeline once per day of data, in Docker ([`compose.yaml`](compose.yaml)):

```text
land_files -> bronze -> silver -> quality_gate -> gold -> evaluate
```

- **land_files** ([`land.py`](src/pipeline/land.py)) copies one day of files
  from `data/source/` into `data/raw/`, the way upstream systems would deliver
  them, so bronze's incremental loading gets real daily work to do.
- **quality_gate** ([`quality_gate.py`](src/pipeline/quality_gate.py)) fails
  the run if more than 1% of a day's rows were quarantined, before gold builds
  reports from bad data. It is never retried: bad input does not fix itself.
- **evaluate** scores only up to the previous day, because today's
  settlements arrive tomorrow (`--through-date`).
- **Backfill:** the DAG covers 1–8 December 2026 with `catchup=True` and
  `max_active_runs=1`, so switching it on processes the days in order.
- Every task is one of the project's CLI commands, so each Spark job runs in
  its own process and frees its memory when it ends.

## Design decisions

- **Fix or quarantine, never drop.** Every input row ends up either in silver
  or in quarantine with a reason, so row counts always add up and nothing
  disappears without a trace.
- **The answer key is kept apart.** Detection and scoring are separate
  modules. Only `evaluate.py` reads the ground truth.
- **Tuning against false positives.** The first high-amount rule ("more than
  10× the user's average") had **9% precision**: nearly all its alerts were
  normal flight and electronics purchases. Requiring the payment to also be in
  the top 1% for its merchant category raised precision to **94%**. The cost is
  lower recall (70%), because a fraudulent payment at a travel merchant can
  look like a normal booking. This trade-off is deliberate and documented.
- **Spark only where it pays off.** The pipeline uses Spark for the large
  feeds. The dashboard reads the small, aggregated gold tables with pandas.
- **Stop bad data early.** Silver quarantines bad rows one by one. A whole
  day with too many bad rows means a broken delivery, so the Airflow run stops
  at the quality gate instead of publishing misleading numbers.
- **Reproducible environment.** The dev container pins Python, Java and all
  packages, so the project runs the same on any machine through Codespaces.

## Run it

The easiest way is a GitHub Codespace: on the repository page, click
**Code → Codespaces → Create codespace**. The first build takes a few minutes
and installs everything. Then, in the Codespace terminal:

```bash
# 1. Generate 7 days of synthetic data (about 10 lakh rows)
python -m src.generator.main --start-date 2026-12-01 --days 7 --txns-per-day 50000 --seed 42 --output-dir data

# 2. Run the pipeline
python -m src.pipeline.bronze
python -m src.pipeline.silver
python -m src.pipeline.gold
python -m src.pipeline.evaluate

# 3. Open the dashboard (port 8501 opens in the browser)
streamlit run src/dashboard/app.py
```

Each step can be re-run safely. `--full-refresh` rebuilds bronze or silver
from scratch. The same seed always produces the same data, so the results
above can be reproduced.

Outside Codespaces you need Python 3.10+ and Java 17 for Spark; the generator
and dashboard also run without Java.

### Run it daily with Airflow

Instead of running the steps by hand, let Airflow deliver and process one day
at a time:

```bash
# 1. Generate the source data that Airflow will "deliver" day by day
python -m src.generator.main --start-date 2026-12-01 --days 7 --txns-per-day 50000 --seed 42 --output-dir data/source

# 2. Start Airflow (the first build takes a few minutes)
docker compose up -d --build

# 3. Open the Airflow UI on port 8080, switch on upi_recon_daily,
#    and watch it backfill 1 to 8 December. Then open the dashboard.
streamlit run src/dashboard/app.py

# Stop Airflow when you finish
docker compose down
```

Start from an empty `data/raw/` (and no bronze, silver or gold), so the
Airflow runs build everything themselves. The UI has no login: this setup is
for local development only.

## Tests

```bash
python -m pytest -v
```

72 tests cover the generator, every layer, the quality gate, the dashboard and
the DAG. The gold tests run the whole pipeline on a small data set and check
each rule's precision and recall. Spark tests are skipped where Java is not
installed; the DAG tests run inside the Airflow container:

```bash
docker compose exec -w /opt/project airflow python -m pytest tests/test_dag.py -v
```

## Project structure

```text
src/
  generator/        synthetic data: entities, payments, planted anomalies
  pipeline/
    land.py         delivers one day of source files (used by Airflow)
    bronze.py       raw CSV -> Parquet, incremental
    silver.py       typing, repairs, quarantine, de-duplication
    silver_rules.py data quality rules per source
    gold_checks.py  the 11 checks as Spark SQL
    gold.py         runs the checks, writes exceptions and daily summary
    quality_gate.py stops a day's run when too many rows are bad
    evaluate.py     precision / recall against the ground truth
  dashboard/        Streamlit app and its data loading
airflow/
  dags/             the daily DAG
  Dockerfile        Airflow image with Java and PySpark
compose.yaml        Airflow + Postgres
tests/              pytest suite
.devcontainer/      Codespaces environment (Python 3.12, Java 17, Docker)
```
