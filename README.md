# Synthetic UPI Reconciliation Data Generator

This project currently contains only step 1: a seeded Python generator for
fictional UPI users, merchants, banks, and three independent transaction feeds.
It deliberately injects reconciliation mismatches, fraud patterns, and data
quality defects. No real bank, app, or payment handle is used.
The generator supports Python 3.10 and later.

## Development environment (GitHub Codespaces)

The recommended setup is a GitHub Codespace, defined in
`.devcontainer/devcontainer.json`. It provides Linux with Python 3.12,
Java 17 (needed by Spark), PySpark and a Docker engine, and installs
`requirements.txt` automatically on first start.

1. On the repository page, click **Code → Codespaces → Create codespace**.
2. Wait for the first build to finish (a few minutes, only the first time).
3. Check the tools in the terminal:

```bash
python --version && java -version && docker --version
python -c "import pyspark; print(pyspark.__version__)"
```

Stop the codespace when you finish working (**Code → Codespaces → … → Stop
codespace**) to save free-tier hours. The same folder also opens locally with
the VS Code *Dev Containers* extension wherever Docker is available.

## Bronze layer (PySpark)

`src/pipeline/bronze.py` copies the raw CSV files into Parquet under
`data/bronze/`, exactly as they arrived: every column is kept as text, so bad
values stay visible for the silver layer to clean. Each row gets lineage
columns: `_source_file`, `_ingested_at` and `_batch_id`.

Loading is incremental and idempotent. A manifest per source
(`data/bronze/_manifests/`) remembers which raw files were loaded. A run loads
only dates with new or changed files and overwrites just those date
partitions, so running it twice never duplicates rows. Each file's header is
checked against the expected columns in `src/pipeline/schemas.py`, and a
mismatch stops the run.

Run it in the Codespace (Spark needs Java):

```bash
python -m src.pipeline.bronze                 # load new or changed files
python -m src.pipeline.bronze --full-refresh  # rebuild bronze from raw
pytest tests/test_bronze.py
```

## Silver layer (PySpark)

`src/pipeline/silver.py` turns bronze into clean, typed data under
`data/silver/`, using the rules in `src/pipeline/silver_rules.py`:

- **Repairs what is safe to repair** (e.g. `" success "` → `SUCCESS`,
  `"Rs. 120.00"` → `120.00`) and records each repair in `_dq_fixes`.
- **Quarantines what cannot be repaired** (missing payer or amount, negative
  amount, unreadable timestamp, unknown status) under `data/quarantine/`,
  keeping the original raw values and the reasons in `_dq_errors`.
- **Converts types**: amounts to `decimal(12,2)`, timestamps and dates to real
  timestamp/date columns. It uses `try_cast`/`try_to_timestamp`, because Spark 4
  runs in ANSI mode, where a bad value in a normal cast stops the job.
- **Collapses exact duplicate rows** into one, keeping the number of copies in
  `_duplicate_count`, so reconciliation can still report them.

Silver only checks each row on its own; checks across sources belong to
reconciliation. Like bronze, it is incremental: a state file per source
(`data/silver/_state/`) remembers which bronze load of each date was
processed, and only changed dates are rebuilt.

```bash
python -m src.pipeline.silver                 # process changed bronze dates
python -m src.pipeline.silver --full-refresh  # rebuild silver and quarantine
python -m pytest tests/test_silver.py -v
```

## Gold layer: reconciliation and fraud detection (Spark SQL)

`src/pipeline/gold.py` runs the checks in `src/pipeline/gold_checks.py`, each
written as one Spark SQL query over the silver tables, and writes:

- `data/gold/exceptions/`: one row per flagged transaction and problem, with
  the money involved (`amount_at_risk`) and a readable reason.
- `data/gold/daily_summary/`: per day, transaction volume, reconciliation
  exceptions, fraud alerts, revenue leakage, fraud exposure and quarantined rows.

| Check | Type | How it is found |
|---|---|---|
| `DEBITED_BUT_FAILED` | Reconciliation | App says FAILED, bank says DEBITED (join) |
| `MISSING_SETTLEMENT` | Reconciliation | Successful debited P2M with no settlement, once T+1 has passed (anti join) |
| `AMOUNT_MISMATCH` | Reconciliation | Settled amount ≠ payment amount (refunds settle as negative) |
| `DUPLICATE_APP_TXN` | Reconciliation | Silver found the same record more than once |
| `DUPLICATE_SETTLEMENT` | Reconciliation | One payment settled more than once (`GROUP BY ... HAVING`) |
| `DUPLICATE_REFUND` | Reconciliation | One payment refunded more than once (window count) |
| `ORPHAN_BANK_DEBIT` | Reconciliation | Bank debit the app has no record of (anti join) |
| `VELOCITY` | Fraud | 15+ payments by one user within 10 minutes (sliding `RANGE` window) |
| `HIGH_AMOUNT` | Fraud | Above 10x the user's average **and** in the top 1% for its category |
| `ODD_HOURS` | Fraud | INR 25,000+ between 1 and 5 AM by a user who is normally active by day |
| `MULE_ACCOUNT` | Fraud | 20+ brand-new accounts paying the same person on one day |

Gold is rebuilt in full each run, because reconciliation compares records
across days (payments settle the next day, refunds come later).

`src/pipeline/evaluate.py` is the only code that reads the ground truth. It
scores every check (precision and recall) and saves `data/gold/evaluation.csv`.

```bash
python -m src.pipeline.gold
python -m src.pipeline.evaluate
python -m pytest tests/test_gold.py -v
```

## Dashboard (Streamlit)

`src/dashboard/app.py` is a Streamlit dashboard over the gold layer. It reads
the Parquet files with pandas and pyarrow, so it needs no Spark and starts in
seconds.

- **Overview:** transactions, revenue leakage, fraud exposure, rows quarantined,
  and money at risk per day
- **Reconciliation / Fraud:** each check ranked by money at risk or by count,
  and the users with the most fraud alerts
- **Data quality:** why rows were quarantined, per source
- **Detection accuracy:** precision and recall per check against the ground truth
- **Exceptions:** search by RRN or VPA, filter by check, download as CSV

```bash
streamlit run src/dashboard/app.py
```

In a Codespace, port 8501 opens in the browser by itself. `tests/test_dashboard.py`
tests the numbers and renders the page on sample data, without Spark.

## Running the generator

Run it from the repository root:

```powershell
python -m pip install -r requirements.txt
python -m src.generator.main --start-date 2026-12-01 --days 7 --txns-per-day 50000 --seed 42 --output-dir data
```

The generated files are written below `data/raw/` as Hive-style date
partitions; master data is written once to `data/raw/master/`. The separate
`data/ground_truth/anomalies.csv` records injected anomalies for evaluation.
It is evaluation-only: a future reconciliation pipeline must never read this
file. Reusing the same seed and options produces the same file contents.
