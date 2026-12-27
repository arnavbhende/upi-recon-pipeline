"""Tests for the silver layer, checked against the generator's ground truth.

Like the bronze tests, these need Java, so they run in the Codespace.
"""

import shutil
from pathlib import Path

import pandas as pd
import pytest

from src.generator.config import GeneratorConfig
from src.generator.main import run as generate

pytestmark = pytest.mark.skipif(shutil.which("java") is None, reason="Spark needs Java")

# Which injected data quality problems silver can repair, and which it can't.
UNFIXABLE = {
    "app_transactions": {
        "APP_NULL_PAYER", "APP_NULL_AMOUNT", "APP_NEGATIVE_AMOUNT", "APP_MALFORMED_TIMESTAMP",
    },
    # " success " is not a valid bank status, so it can't be repaired either.
    "bank_debits": {
        "BANK_NULL_PAYER", "BANK_NULL_AMOUNT", "BANK_NEGATIVE_AMOUNT",
        "BANK_MALFORMED_TIMESTAMP", "BANK_WRONG-CASE_STATUS",
    },
}
FIXABLE = {
    "app_transactions": {
        "APP_WRONG-CASE_STATUS": "status_normalized",
        "APP_CURRENCY-PREFIXED_AMOUNT": "amount_currency_prefix_removed",
    },
    "bank_debits": {"BANK_CURRENCY-PREFIXED_AMOUNT": "debit_amount_currency_prefix_removed"},
}


@pytest.fixture(scope="module")
def spark():
    from src.pipeline.spark import get_spark

    session = get_spark("silver-tests")
    yield session
    session.stop()


def _build(spark, root: Path):
    """Generate a small data set with extra data quality problems, then bronze + silver."""
    from src.pipeline.bronze import run_bronze
    from src.pipeline.silver import run_silver

    generate(GeneratorConfig(
        start_date=pd.Timestamp("2026-12-01").date(),
        num_days=2,
        txns_per_day=600,
        seed=11,
        output_dir=root,
        rate_data_quality=0.02,  # enough rows to hit every problem type
    ))
    run_bronze(spark, root / "raw", root / "bronze")
    results = run_silver(spark, root / "bronze", root / "silver", root / "quarantine")
    return {r.source: r for r in results}


@pytest.fixture(scope="module")
def built(spark, tmp_path_factory):
    """One shared build for the read-only tests."""
    root = tmp_path_factory.mktemp("silver") / "data"
    return root, _build(spark, root)


def _read(spark, path: Path):
    return spark.read.parquet(str(path))


def _rrns(df) -> set[str]:
    return {row["rrn"] for row in df.select("rrn").collect()}


def _truth(root: Path, types) -> set[str]:
    truth = pd.read_csv(root / "ground_truth" / "anomalies.csv", dtype=str)
    return set(truth.loc[truth["anomaly_type"].isin(types), "rrn"])


# --------------------------------------------------------------- tests


def test_no_row_is_lost(spark, built):
    root, results = built
    for source in ("app_transactions", "bank_debits", "settlements"):
        bronze = _read(spark, root / "bronze" / source).count()
        r = results[source]
        assert r.silver_rows + r.quarantined_rows + r.duplicates_removed == bronze


@pytest.mark.parametrize("source", ["app_transactions", "bank_debits"])
def test_quarantine_holds_exactly_the_unfixable_rows(spark, built, source):
    root, _ = built
    quarantined = _rrns(_read(spark, root / "quarantine" / source))
    assert quarantined == _truth(root, UNFIXABLE[source])


@pytest.mark.parametrize("source", ["app_transactions", "bank_debits"])
def test_fixable_rows_are_repaired_and_kept(spark, built, source):
    from pyspark.sql import functions as F

    root, _ = built
    silver = _read(spark, root / "silver" / source)
    for anomaly_type, fix_code in FIXABLE[source].items():
        expected = _truth(root, {anomaly_type})
        assert expected, f"generator produced no {anomaly_type} rows"
        fixed = silver.where(F.array_contains("_dq_fixes", fix_code))
        assert _rrns(fixed) == expected


def test_clean_sources_have_no_quarantine(built):
    _, results = built
    for source in ("settlements", "master/users", "master/merchants", "master/banks"):
        assert results[source].quarantined_rows == 0
        assert results[source].silver_rows > 0


def test_silver_columns_have_real_types(spark, built):
    from pyspark.sql.types import DateType, DecimalType, TimestampType

    root, _ = built
    app = _read(spark, root / "silver" / "app_transactions").schema
    assert isinstance(app["amount"].dataType, DecimalType)
    assert isinstance(app["txn_timestamp"].dataType, TimestampType)
    settlements = _read(spark, root / "silver" / "settlements").schema
    assert isinstance(settlements["settlement_date"].dataType, DateType)
    assert isinstance(settlements["gross_amount"].dataType, DecimalType)


def test_silver_values_are_clean(spark, built):
    from pyspark.sql import functions as F

    root, _ = built
    app = _read(spark, root / "silver" / "app_transactions")
    assert app.where(~F.col("status").isin("SUCCESS", "FAILED", "PENDING")).count() == 0
    assert app.where(F.col("amount") <= 0).count() == 0
    assert app.where(F.col("txn_timestamp").isNull()).count() == 0


def test_quarantine_keeps_original_raw_values(spark, built):
    from pyspark.sql import functions as F

    root, _ = built
    quarantine = _read(spark, root / "quarantine" / "app_transactions")
    bad_time = quarantine.where(F.array_contains("_dq_errors", "invalid_txn_timestamp"))
    values = {row["txn_timestamp"] for row in bad_time.collect()}
    assert values == {"not-a-valid-timestamp"}


def test_exact_duplicates_are_collapsed_but_remembered(spark, built):
    from pyspark.sql import functions as F

    root, results = built
    silver = _read(spark, root / "silver" / "app_transactions")
    duplicated = _rrns(silver.where(F.col("_duplicate_count") > 1))
    assert duplicated
    assert duplicated <= _truth(root, {"DUPLICATE_APP_TXN"})
    assert results["app_transactions"].duplicates_removed >= len(duplicated)


def test_incremental_runs(spark, tmp_path):
    from pyspark.sql import functions as F

    from src.pipeline.bronze import run_bronze
    from src.pipeline.silver import run_silver

    root = tmp_path / "data"
    _build(spark, root)

    # Nothing changed: silver does nothing.
    again = run_silver(spark, root / "bronze", root / "silver", root / "quarantine")
    assert all(not r.dates and r.silver_rows == 0 for r in again)

    # The bank re-sends day 1 with 10 fewer rows: only that day is rebuilt.
    path = sorted((root / "raw" / "bank_debits").glob("date=*/*.csv"))[0]
    pd.read_csv(path, dtype=str).iloc[:-10].to_csv(path, index=False)
    day = path.parent.name.split("=", 1)[1]
    run_bronze(spark, root / "raw", root / "bronze")

    results = {
        r.source: r
        for r in run_silver(spark, root / "bronze", root / "silver", root / "quarantine")
    }
    assert results["bank_debits"].dates == [day]
    assert results["app_transactions"].dates == []

    bronze_day = _read(spark, root / "bronze" / "bank_debits").where(F.col("date") == day).count()
    r = results["bank_debits"]
    assert r.silver_rows + r.quarantined_rows + r.duplicates_removed == bronze_day
