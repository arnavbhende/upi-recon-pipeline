"""Tests for the dashboard: data loading, numbers and that the page renders.

No Spark or Java needed: write_sample_gold() writes small gold tables in the
same layout Spark produces (hive-partitioned Parquet, DECIMAL money columns).
"""

from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.dashboard import data as gold

APP = Path(__file__).resolve().parents[1] / "src" / "dashboard" / "app.py"
MONEY = pa.decimal128(14, 2)

# (category, rows per day, typical amount) for each check: made-up sample values.
SAMPLE_CHECKS = {
    "DEBITED_BUT_FAILED": ("RECON", 3, 5_800),
    "MISSING_SETTLEMENT": ("RECON", 3, 7_300),
    "AMOUNT_MISMATCH": ("RECON", 3, 25),
    "DUPLICATE_APP_TXN": ("RECON", 4, 0),
    "DUPLICATE_SETTLEMENT": ("RECON", 3, 7_100),
    "DUPLICATE_REFUND": ("RECON", 5, 2_500),
    "ORPHAN_BANK_DEBIT": ("RECON", 4, 2_500),
    "VELOCITY": ("FRAUD", 4, 1_300),
    "HIGH_AMOUNT": ("FRAUD", 5, 31_000),
    "ODD_HOURS": ("FRAUD", 3, 34_000),
    "MULE_ACCOUNT": ("FRAUD", 4, 1_400),
}
SAMPLE_REASONS = {
    "app_transactions": ["missing_payer_vpa", "invalid_amount", "invalid_txn_timestamp"],
    "bank_debits": ["missing_payer_vpa", "invalid_debit_status"],
}


def _money(values) -> pa.Array:
    return pa.array([Decimal(f"{v:.2f}") for v in values], type=MONEY)


def write_sample_gold(data_dir: Path, days: int = 7, start: date = date(2026, 12, 1),
                      seed: int = 7, with_evaluation: bool = True) -> None:
    """Write sample gold, quarantine and evaluation files under data_dir."""
    rng = np.random.default_rng(seed)
    dates = [start + timedelta(days=i) for i in range(days)]
    gold_dir = data_dir / "gold"

    for anomaly_type, (category, per_day, typical) in SAMPLE_CHECKS.items():
        n = per_day * days
        amounts = rng.uniform(0.5, 1.5, n) * max(typical, 100)
        at_risk = np.zeros(n) if typical == 0 else amounts
        table = pa.table({
            "rrn": [f"{rng.integers(10**11, 10**12)}" for _ in range(n)],
            "anomaly_category": [category] * n,
            "txn_date": pa.array([dates[i % days] for i in range(n)], type=pa.date32()),
            "amount": _money(amounts),
            "payer_vpa": [f"user{rng.integers(1, 40)}@okbank" for _ in range(n)],
            "payee_vpa": [f"shop{rng.integers(1, 20)}@okbank" for _ in range(n)],
            "merchant_id": [None] * n,
            "amount_at_risk": _money(at_risk),
            "details": [f"sample {anomaly_type.lower()}"] * n,
        })
        folder = gold_dir / "exceptions" / f"anomaly_type={anomaly_type}"
        folder.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, folder / "part-00000.parquet")
    (gold_dir / "exceptions" / "_SUCCESS").touch()  # Spark marker; must be ignored

    summary = pa.table({
        "txn_date": pa.array(dates, type=pa.date32()),
        "transactions": pa.array(rng.integers(49_000, 51_000, days), type=pa.int64()),
        "successful_transactions": pa.array(rng.integers(45_000, 47_000, days), type=pa.int64()),
        "successful_amount": _money(rng.uniform(1e8, 1.2e8, days)),
        "recon_exceptions": pa.array([25] * days, type=pa.int64()),
        "fraud_alerts": pa.array([16] * days, type=pa.int64()),
        "leakage_amount": _money(rng.uniform(4e6, 6e6, days)),
        "fraud_exposure": _money(rng.uniform(1.5e7, 1.8e7, days)),
        "quarantined_rows": pa.array([5] * days, type=pa.int64()),
    })
    (gold_dir / "daily_summary").mkdir(parents=True, exist_ok=True)
    pq.write_table(summary, gold_dir / "daily_summary" / "part-00000.parquet")

    for source, reasons in SAMPLE_REASONS.items():
        for i, day in enumerate(dates):
            errors = [[reasons[(i + j) % len(reasons)]] for j in range(4)]
            errors[0] = reasons[:2]  # one row with two reasons
            folder = data_dir / "quarantine" / source / f"date={day}"
            folder.mkdir(parents=True, exist_ok=True)
            pq.write_table(
                pa.table({"rrn": [f"{day:%Y%m%d}{j:04d}" for j in range(4)],
                          "_dq_errors": pa.array(errors, type=pa.list_(pa.string()))}),
                folder / "part-00000.parquet",
            )

    if with_evaluation:
        rows = [(c, t, 95, 1, 2) for t, (c, _, _) in SAMPLE_CHECKS.items()]
        frame = pd.DataFrame(rows, columns=["anomaly_category", "anomaly_type", "true_positives",
                                            "false_positives", "false_negatives"])
        total = frame[["true_positives", "false_positives", "false_negatives"]].sum()
        frame.loc[len(frame)] = ["ALL", "ALL_RECON_AND_FRAUD", *total]
        frame["precision"] = (frame.true_positives / (frame.true_positives + frame.false_positives)).round(3)
        frame["recall"] = (frame.true_positives / (frame.true_positives + frame.false_negatives)).round(3)
        frame.to_csv(gold_dir / "evaluation.csv", index=False)


@pytest.fixture()
def sample(tmp_path):
    write_sample_gold(tmp_path / "data")
    return tmp_path / "data"


def test_load_gold_reads_spark_layout(sample):
    data = gold.load_gold(sample)
    assert set(data.exceptions["anomaly_type"]) == set(SAMPLE_CHECKS)
    assert data.exceptions["amount_at_risk"].dtype == "float64"  # DECIMAL -> float
    assert set(data.exceptions["category"]) == {"Reconciliation", "Fraud"}
    assert len(data.daily_summary) == 7
    assert data.daily_summary["txn_date"].is_monotonic_increasing
    assert data.evaluation is not None


def test_quarantine_counts_rows_once(sample):
    data = gold.load_gold(sample)
    # 2 sources x 7 days x 4 rows; the first row each day has two reasons.
    assert gold.quarantined_rows(data.quarantine) == 2 * 7 * 4
    assert len(data.quarantine) == 2 * 7 * 5
    reasons = gold.quarantine_reasons(data.quarantine)
    assert reasons["rows"].sum() == len(data.quarantine)


def test_missing_gold_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        gold.load_gold(tmp_path)


def test_evaluation_is_optional(tmp_path):
    write_sample_gold(tmp_path / "data", with_evaluation=False)
    assert gold.load_gold(tmp_path / "data").evaluation is None


def test_headline_matches_exceptions(sample):
    data = gold.load_gold(sample)
    kpi = gold.headline(data.exceptions, data.daily_summary)
    recon = data.exceptions[data.exceptions.anomaly_category == "RECON"]
    assert kpi["recon_exceptions"] == len(recon)
    assert kpi["leakage_amount"] == pytest.approx(recon["amount_at_risk"].sum())
    assert kpi["fraud_alerts"] + kpi["recon_exceptions"] == len(data.exceptions)
    assert kpi["transactions"] == data.daily_summary["transactions"].sum()


def test_date_filter(sample):
    data = gold.load_gold(sample)
    day = date(2026, 12, 3)
    one_day = gold.filter_by_date(data.exceptions, "txn_date", day, day)
    assert len(one_day) > 0
    assert (one_day["txn_date"].dt.date == day).all()


def test_by_check_sorted_by_money(sample):
    data = gold.load_gold(sample)
    recon = gold.by_check(data.exceptions, "RECON")
    assert len(recon) == 7
    assert recon["amount_at_risk"].is_monotonic_decreasing


def test_daily_money_fills_missing_days(sample):
    data = gold.load_gold(sample)
    only_fraud = data.exceptions[data.exceptions.anomaly_category == "FRAUD"]
    daily = gold.daily_money(only_fraud, date(2026, 12, 1), date(2026, 12, 9))
    assert len(daily) == 9 * 2  # every day, both categories
    recon = daily[daily.category == "Reconciliation"]
    assert (recon["amount_at_risk"] == 0).all()


def test_top_payers(sample):
    data = gold.load_gold(sample)
    top = gold.top_payers(data.exceptions, limit=5)
    assert len(top) == 5
    assert top["alerts"].is_monotonic_decreasing
    assert gold.top_payers(data.exceptions.iloc[0:0]).empty


@pytest.mark.parametrize("value, text", [
    (0, "₹0"), (99_999, "₹99,999"), (1_50_000, "₹1.50 L"),
    (3_83_14_356.5, "₹3.83 Cr"), (-2_50_000, "-₹2.50 L"),
])
def test_format_inr(value, text):
    assert gold.format_inr(value) == text


@pytest.mark.parametrize("value, text", [
    (7, "7"), (999, "999"), (1_000, "1,000"), (3_56_149, "3,56,149"), (12_34_56_789, "12,34,56,789"),
])
def test_format_count(value, text):
    assert gold.format_count(value) == text


def test_page_renders(sample, monkeypatch):
    from streamlit.testing.v1 import AppTest

    monkeypatch.setenv("UPI_DATA_DIR", str(sample))
    page = AppTest.from_file(str(APP), default_timeout=60).run()
    assert not page.exception, page.exception
    metrics = {m.label: m.value for m in page.metric}
    assert {"Transactions", "Revenue leakage", "Fraud exposure", "Rows quarantined"} <= set(metrics)
    assert metrics["Rows quarantined"] == "56"
    assert [t.label for t in page.tabs][:2] == ["Overview", "Reconciliation"]


def test_page_without_data_explains_what_to_run(tmp_path, monkeypatch):
    from streamlit.testing.v1 import AppTest

    monkeypatch.setenv("UPI_DATA_DIR", str(tmp_path))
    page = AppTest.from_file(str(APP), default_timeout=60).run()
    assert not page.exception
    assert "No gold data yet" in page.error[0].value
