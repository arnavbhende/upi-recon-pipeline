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
