"""Load the gold tables for the dashboard and prepare what each chart shows.

Plain pandas and pyarrow, no Spark: the dashboard only reads the small gold
tables, so it starts in a second and can run anywhere Python runs. Keeping
the logic here (not in app.py) means it can be tested without Streamlit.
"""

from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds

QUARANTINE_SOURCES = ("app_transactions", "bank_debits", "settlements")
CATEGORY_LABELS = {"RECON": "Reconciliation", "FRAUD": "Fraud"}


@dataclass
class GoldData:
    exceptions: pd.DataFrame
    daily_summary: pd.DataFrame
    quarantine: pd.DataFrame  # one row per quarantined row and reason
    evaluation: pd.DataFrame | None  # None until evaluate.py has run


def _has_parquet(path: Path) -> bool:
    return path.exists() and any(path.rglob("*.parquet"))


def _read(path: Path, columns: list[str] | None = None) -> pd.DataFrame:
    # Hive partitioning turns folders like anomaly_type=VELOCITY back into a column.
    # Files starting with "_" or "." (Spark's _SUCCESS, .crc) are skipped.
    table = ds.dataset(str(path), format="parquet", partitioning="hive").to_table(columns=columns)
    return table.to_pandas()


def _to_float(frame: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    # Spark writes money as DECIMAL, which pandas reads as Python Decimal objects.
    for column in columns:
        frame[column] = pd.to_numeric(frame[column].astype("float64"), errors="coerce")
    return frame


def load_gold(data_dir: Path = Path("data")) -> GoldData:
    """Read the gold layer. Raises FileNotFoundError if gold has not been built."""
    data_dir = Path(data_dir)
    gold = data_dir / "gold"
    for table in ("exceptions", "daily_summary"):
        if not _has_parquet(gold / table):
            raise FileNotFoundError(f"{gold / table} has no data; run the gold job first")

    exceptions = _read(gold / "exceptions")
    exceptions["anomaly_type"] = exceptions["anomaly_type"].astype(str)
    exceptions["txn_date"] = pd.to_datetime(exceptions["txn_date"])
    exceptions = _to_float(exceptions, ["amount", "amount_at_risk"])
    exceptions["category"] = exceptions["anomaly_category"].map(CATEGORY_LABELS)

    summary = _read(gold / "daily_summary")
    summary["txn_date"] = pd.to_datetime(summary["txn_date"])
    summary = _to_float(summary, ["successful_amount", "leakage_amount", "fraud_exposure"])
    summary = summary.sort_values("txn_date").reset_index(drop=True)

    reasons = []
    for source in QUARANTINE_SOURCES:
        path = data_dir / "quarantine" / source
        if _has_parquet(path):
            rows = _read(path, columns=["_dq_errors", "date"])
            rows["row"] = range(len(rows))  # so a row with two reasons still counts once
            rows = rows.explode("_dq_errors")
            rows["source"] = source
            reasons.append(rows.rename(columns={"_dq_errors": "reason"}))
    quarantine = (
        pd.concat(reasons, ignore_index=True)
        if reasons
        else pd.DataFrame(columns=["reason", "date", "row", "source"])
    )
    quarantine["date"] = pd.to_datetime(quarantine["date"])

    evaluation_path = gold / "evaluation.csv"
    evaluation = pd.read_csv(evaluation_path) if evaluation_path.exists() else None
    return GoldData(exceptions, summary, quarantine, evaluation)


def data_version(data_dir: Path = Path("data")) -> float:
    """Latest change time of the gold files, so the dashboard reloads after a new run."""
    gold = Path(data_dir) / "gold"
    times = [p.stat().st_mtime for p in gold.rglob("*") if p.is_file()] if gold.exists() else []
    return max(times, default=0.0)


# ---------- filters and aggregations (one function per chart or tile)


def filter_by_date(frame: pd.DataFrame, column: str, start: date, end: date) -> pd.DataFrame:
    dates = frame[column].dt.date
    return frame[(dates >= start) & (dates <= end)]


def headline(exceptions: pd.DataFrame, summary: pd.DataFrame) -> dict:
    """The numbers in the KPI row, for the filtered period."""
    recon = exceptions[exceptions["anomaly_category"] == "RECON"]
    fraud = exceptions[exceptions["anomaly_category"] == "FRAUD"]
    return {
        "transactions": int(summary["transactions"].sum()),
        "successful_amount": float(summary["successful_amount"].sum()),
        "leakage_amount": float(recon["amount_at_risk"].sum()),
        "recon_exceptions": len(recon),
        "fraud_exposure": float(fraud["amount_at_risk"].sum()),
        "fraud_alerts": len(fraud),
        "flagged_transactions": exceptions["rrn"].nunique(),
    }


def by_check(exceptions: pd.DataFrame, category: str) -> pd.DataFrame:
    """Count and money per check, biggest money first."""
    rows = exceptions[exceptions["anomaly_category"] == category]
    return (
        rows.groupby("anomaly_type", as_index=False)
        .agg(flagged=("rrn", "size"), amount_at_risk=("amount_at_risk", "sum"))
        .sort_values(["amount_at_risk", "flagged"], ascending=False)
        .reset_index(drop=True)
    )


def daily_money(exceptions: pd.DataFrame, start: date, end: date) -> pd.DataFrame:
    """Money at risk per day and category, in long format, with zero-filled days."""
    days = pd.date_range(start, end, freq="D")
    totals = (
        exceptions.groupby(["txn_date", "category"])["amount_at_risk"].sum()
        .unstack("category")
        .reindex(columns=list(CATEGORY_LABELS.values()))
        .reindex(days)
        .fillna(0.0)
    )
    totals.index.name = "txn_date"
    return totals.reset_index().melt("txn_date", var_name="category", value_name="amount_at_risk")


def top_payers(exceptions: pd.DataFrame, limit: int = 15) -> pd.DataFrame:
    """Users with the most fraud alerts: who an analyst should look at first."""
    fraud = exceptions[exceptions["anomaly_category"] == "FRAUD"]
    if fraud.empty:
        return pd.DataFrame(columns=["payer_vpa", "alerts", "rules", "exposure", "last_seen"])
    return (
        fraud.groupby("payer_vpa")
        .agg(
            alerts=("rrn", "size"),
            rules=("anomaly_type", lambda s: ", ".join(sorted(set(s)))),
            exposure=("amount_at_risk", "sum"),
            last_seen=("txn_date", "max"),
        )
        .sort_values(["alerts", "exposure"], ascending=False)
        .head(limit)
        .reset_index()
    )


def quarantined_rows(quarantine: pd.DataFrame) -> int:
    return len(quarantine[["source", "row"]].drop_duplicates())


def quarantine_reasons(quarantine: pd.DataFrame) -> pd.DataFrame:
    return (
        quarantine.groupby(["source", "reason"], as_index=False)
        .size()
        .rename(columns={"size": "rows"})
        .sort_values("rows", ascending=False)
        .reset_index(drop=True)
    )


def format_inr(value: float) -> str:
    """Indian style: crore (1,00,00,000) and lakh (1,00,000)."""
    sign = "-" if value < 0 else ""
    value = abs(value)
    if value >= 1e7:
        return f"{sign}₹{value / 1e7:,.2f} Cr"
    if value >= 1e5:
        return f"{sign}₹{value / 1e5:,.2f} L"
    return f"{sign}₹{value:,.0f}"


def format_count(value: int) -> str:
    """Indian digit grouping: 12,34,567."""
    digits = str(abs(int(value)))
    if len(digits) > 3:
        head, tail = digits[:-3], digits[-3:]
        groups = []
        while len(head) > 2:
            groups.insert(0, head[-2:])
            head = head[:-2]
        digits = ",".join([head, *groups, tail]) if head else ",".join([*groups, tail])
    return ("-" if value < 0 else "") + digits
