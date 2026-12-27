"""Tests for the daily data quality gate."""

from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.pipeline.quality_gate import QualityGateError, check_day

DAY = date(2026, 12, 1)


def write_rows(root: Path, layer: str, source: str, rows: int) -> None:
    folder = root / layer / source / f"date={DAY}"
    folder.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"rrn": [str(i) for i in range(rows)]}), folder / "part-0.parquet")
    (folder / "_SUCCESS").touch()  # Spark's marker file must be ignored


def make_day(root: Path, app_bad: int = 2, bank_bad: int = 2) -> Path:
    write_rows(root, "silver", "app_transactions", 1000)
    write_rows(root, "quarantine", "app_transactions", app_bad)
    write_rows(root, "silver", "bank_debits", 1000)
    write_rows(root, "quarantine", "bank_debits", bank_bad)
    return root  # no settlements: nothing settles on the first day


def test_normal_day_passes(tmp_path):
    root = make_day(tmp_path)
    results = {r.source: r for r in check_day(DAY, root / "silver", root / "quarantine")}
    assert results["app_transactions"].clean_rows == 1000
    assert results["app_transactions"].quarantined_rows == 2
    assert results["settlements"].quarantine_share == 0.0


def test_too_many_quarantined_rows_fail(tmp_path):
    root = make_day(tmp_path, bank_bad=50)  # about 4.8%
    with pytest.raises(QualityGateError, match="bank_debits"):
        check_day(DAY, root / "silver", root / "quarantine")


def test_limit_can_be_changed(tmp_path):
    root = make_day(tmp_path, bank_bad=50)
    check_day(DAY, root / "silver", root / "quarantine", max_share=0.05)


def test_empty_day_fails(tmp_path):
    with pytest.raises(QualityGateError, match="no clean app transactions"):
        check_day(DAY, tmp_path / "silver", tmp_path / "quarantine")
