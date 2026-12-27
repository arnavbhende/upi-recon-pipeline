"""Tests for landing one day of source files into raw/."""

import os
from datetime import date
from pathlib import Path

import pytest

from src.pipeline.land import land_day
from src.pipeline.schemas import MASTER_SOURCES


def make_source(root: Path, days=("2026-12-01", "2026-12-02")) -> Path:
    source = root / "source" / "raw"
    for day in days:
        for name in ("app_transactions", "bank_debits"):
            folder = source / name / f"date={day}"
            folder.mkdir(parents=True)
            (folder / f"{name}_{day.replace('-', '')}.csv").write_text("header\nrow\n")
    # Settlements arrive one day later, so the first day has none.
    folder = source / "settlements" / f"date={days[-1]}"
    folder.mkdir(parents=True)
    (folder / "settlements.csv").write_text("header\nrow\n")
    (source / "master").mkdir()
    for name in MASTER_SOURCES:
        (source / "master" / f"{name}.csv").write_text("header\n")
    return source


def test_lands_only_the_requested_day(tmp_path):
    source = make_source(tmp_path)
    raw = tmp_path / "raw"
    result = land_day(date(2026, 12, 1), source, raw)

    assert result.files == {"app_transactions": 1, "bank_debits": 1, "settlements": 0}
    assert (raw / "app_transactions" / "date=2026-12-01").exists()
    assert not (raw / "app_transactions" / "date=2026-12-02").exists()
    assert sorted(p.name for p in (raw / "master").iterdir()) == sorted(
        f"{n}.csv" for n in MASTER_SOURCES
    )


def test_landing_again_changes_nothing(tmp_path):
    source = make_source(tmp_path)
    raw = tmp_path / "raw"
    land_day(date(2026, 12, 2), source, raw)
    users = raw / "master" / "users.csv"
    before = users.stat().st_mtime_ns
    land_day(date(2026, 12, 2), source, raw)
    # Same size and modification time, so bronze will not reload the file.
    assert users.stat().st_mtime_ns == before == (source / "master" / "users.csv").stat().st_mtime_ns
    assert len(list((raw / "settlements" / "date=2026-12-02").iterdir())) == 1


def test_missing_day_fails(tmp_path):
    source = make_source(tmp_path)
    with pytest.raises(FileNotFoundError, match="no app transaction file"):
        land_day(date(2026, 12, 9), source, tmp_path / "raw")


def test_missing_source_explains_what_to_run(tmp_path):
    with pytest.raises(FileNotFoundError, match="Generate the source data first"):
        land_day(date(2026, 12, 1), tmp_path / "nothing", tmp_path / "raw")
