# Synthetic UPI Reconciliation Data Generator

This project currently contains only step 1: a seeded Python generator for
fictional UPI users, merchants, banks, and three independent transaction feeds.
It deliberately injects reconciliation mismatches, fraud patterns, and data
quality defects. No real bank, app, or payment handle is used.
The generator supports Python 3.10 and later.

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
