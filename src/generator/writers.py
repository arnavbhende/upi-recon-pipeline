"""Write master and partitioned transaction CSV files."""

from numbers import Real
from pathlib import Path

import pandas as pd

from src.generator.anomalies import TRUTH_COLUMNS
from src.generator.transactions import APP_COLUMNS, BANK_COLUMNS, SETTLEMENT_COLUMNS


def write_outputs(
    output_dir: Path,
    users: pd.DataFrame,
    merchants: pd.DataFrame,
    banks: pd.DataFrame,
    app: pd.DataFrame,
    bank: pd.DataFrame,
    settlements: pd.DataFrame,
    ground_truth: pd.DataFrame,
    seed: int,
) -> None:
    """Write all output CSVs with stable row shuffles and column order."""
    master_dir = output_dir / "raw" / "master"
    master_dir.mkdir(parents=True, exist_ok=True)
    users.to_csv(master_dir / "users.csv", index=False)
    merchants.to_csv(master_dir / "merchants.csv", index=False)
    banks.to_csv(master_dir / "banks.csv", index=False)

    _write_partitions(output_dir, "app_transactions", app, APP_COLUMNS, seed)
    _write_partitions(output_dir, "bank_debits", bank, BANK_COLUMNS, seed)
    _write_partitions(output_dir, "settlements", settlements, SETTLEMENT_COLUMNS, seed)

    truth_dir = output_dir / "ground_truth"
    truth_dir.mkdir(parents=True, exist_ok=True)
    ground_truth.loc[:, TRUTH_COLUMNS].to_csv(truth_dir / "anomalies.csv", index=False)


def _write_partitions(
    output_dir: Path, source: str, frame: pd.DataFrame, columns: tuple, seed: int
) -> None:
    """Write each source/date group to its Hive-style location."""
    source_dir = output_dir / "raw" / source
    for partition_date, rows in frame.groupby("_partition_date", sort=True):
        day = pd.Timestamp(partition_date).strftime("%Y-%m-%d")
        filename = f"{source}_{day.replace('-', '')}.csv"
        target = source_dir / f"date={day}" / filename
        target.parent.mkdir(parents=True, exist_ok=True)
        shuffled = rows.sample(frac=1, random_state=seed + int(day.replace("-", "")))
        output = shuffled.loc[:, columns].copy()
        for column in ("amount", "debit_amount", "gross_amount", "fee", "net_amount"):
            if column in output.columns:
                output[column] = output[column].map(_format_amount)
        output.to_csv(target, index=False)


def _format_amount(value):
    """Preserve two decimal places without normalizing injected bad text."""
    if isinstance(value, Real) and not pd.isna(value):
        return f"{value:.2f}"
    return value
