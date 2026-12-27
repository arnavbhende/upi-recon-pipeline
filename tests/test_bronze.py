"""Tests for the bronze layer: full load, incremental runs, idempotency, contracts.

The Spark tests need Java, so they run in the Codespace and are skipped on a
machine without Java (for example the Windows laptop).
"""

import shutil
from pathlib import Path

import pandas as pd
import pytest

from src.generator.config import GeneratorConfig
from src.generator.main import run as generate
from src.generator.transactions import APP_COLUMNS, BANK_COLUMNS, SETTLEMENT_COLUMNS
from src.pipeline.schemas import MASTER_SOURCES, PARTITIONED_SOURCES

needs_java = pytest.mark.skipif(shutil.which("java") is None, reason="Spark needs Java")


# ------------------------------------------------------------- fixtures


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    if shutil.which("java") is None:
        pytest.skip("Spark needs Java")
    from src.pipeline.spark import get_spark

    session = get_spark("bronze-tests")
    yield session
    session.stop()


@pytest.fixture()
def raw_data(tmp_path) -> Path:
    """A small generated data set: 2 days x 500 transactions."""
    root = tmp_path / "data"
    generate(GeneratorConfig(
        start_date=pd.Timestamp("2026-12-01").date(),
        num_days=2,
        txns_per_day=500,
        seed=7,
        output_dir=root,
    ))
    return root / "raw"


def _raw_rows(raw_dir: Path, source: str) -> int:
    return sum(len(pd.read_csv(p, dtype=str)) for p in (raw_dir / source).glob("date=*/*.csv"))


def _bronze(spark, bronze_dir: Path, source: str):
    return spark.read.parquet(str(bronze_dir / source))


def _results(results):
    return {r.source: r for r in results}


# ------------------------------------------------- contract (no Spark)


def test_pipeline_schemas_match_generator_columns():
    assert PARTITIONED_SOURCES["app_transactions"] == APP_COLUMNS
    assert PARTITIONED_SOURCES["bank_debits"] == BANK_COLUMNS
    assert PARTITIONED_SOURCES["settlements"] == SETTLEMENT_COLUMNS


def test_master_schemas_match_generated_headers(raw_data):
    for name, columns in MASTER_SOURCES.items():
        header = list(pd.read_csv(raw_data / "master" / f"{name}.csv", nrows=0).columns)
        assert tuple(header) == columns


# -------------------------------------------------------- Spark tests


@needs_java
def test_full_load_keeps_every_row_as_text(spark, raw_data, tmp_path):
    from pyspark.sql.types import StringType

    from src.pipeline.bronze import run_bronze

    bronze_dir = tmp_path / "bronze"
    results = _results(run_bronze(spark, raw_data, bronze_dir))

    for source, columns in PARTITIONED_SOURCES.items():
        df = _bronze(spark, bronze_dir, source)
        assert df.count() == _raw_rows(raw_data, source) == results[source].rows_written
        # every original column is still text, nothing was converted
        assert all(isinstance(df.schema[c].dataType, StringType) for c in columns)
        # lineage columns are filled on every row
        for column in ("_source_file", "_ingested_at", "_batch_id"):
            assert df.where(df[column].isNull()).count() == 0

    users = _bronze(spark, bronze_dir, "master/users")
    assert users.count() == len(pd.read_csv(raw_data / "master" / "users.csv"))


@needs_java
def test_bad_raw_values_survive_unchanged(spark, raw_data, tmp_path):
    from src.pipeline.bronze import run_bronze

    bronze_dir = tmp_path / "bronze"
    run_bronze(spark, raw_data, bronze_dir)

    raw = pd.concat(
        pd.read_csv(p, dtype=str) for p in (raw_data / "app_transactions").glob("date=*/*.csv")
    )
    raw_prefixed = raw["amount"].str.startswith("Rs.", na=False).sum()
    assert raw_prefixed > 0  # the generator injected some
    bronze = _bronze(spark, bronze_dir, "app_transactions")
    assert bronze.where(bronze.amount.startswith("Rs.")).count() == raw_prefixed


@needs_java
def test_second_run_loads_nothing_and_creates_no_duplicates(spark, raw_data, tmp_path):
    from src.pipeline.bronze import run_bronze

    bronze_dir = tmp_path / "bronze"
    run_bronze(spark, raw_data, bronze_dir)
    before = _bronze(spark, bronze_dir, "app_transactions").count()

    second = run_bronze(spark, raw_data, bronze_dir)
    assert all(r.rows_written == 0 for r in second)
    assert _bronze(spark, bronze_dir, "app_transactions").count() == before


@needs_java
def test_new_day_is_the_only_partition_loaded(spark, raw_data, tmp_path):
    from src.pipeline.bronze import run_bronze

    bronze_dir = tmp_path / "bronze"
    run_bronze(spark, raw_data, bronze_dir)
    before = _bronze(spark, bronze_dir, "bank_debits").count()

    # Simulate tomorrow's file arriving.
    source = raw_data / "bank_debits"
    first_file = sorted(source.glob("date=*/*.csv"))[0]
    new_dir = source / "date=2026-12-09"
    new_dir.mkdir()
    shutil.copy(first_file, new_dir / "bank_debits_20261209.csv")

    result = _results(run_bronze(spark, raw_data, bronze_dir))["bank_debits"]
    added = len(pd.read_csv(first_file, dtype=str))
    assert result.dates == ["2026-12-09"]
    assert result.rows_written == added
    assert _bronze(spark, bronze_dir, "bank_debits").count() == before + added


@needs_java
def test_changed_file_replaces_its_partition_without_duplicates(spark, raw_data, tmp_path):
    from pyspark.sql import functions as F

    from src.pipeline.bronze import run_bronze

    bronze_dir = tmp_path / "bronze"
    run_bronze(spark, raw_data, bronze_dir)

    # The source system re-sends day 1 with the last 10 rows removed.
    path = sorted((raw_data / "settlements").glob("date=*/*.csv"))[0]
    resent = pd.read_csv(path, dtype=str).iloc[:-10]
    resent.to_csv(path, index=False)
    day = path.parent.name.split("=", 1)[1]

    result = _results(run_bronze(spark, raw_data, bronze_dir))["settlements"]
    assert result.dates == [day]
    loaded = _bronze(spark, bronze_dir, "settlements").where(F.col("date") == day)
    assert loaded.count() == len(resent)


@needs_java
def test_wrong_header_fails_loudly(spark, raw_data, tmp_path):
    from src.pipeline.bronze import load_manifest, run_bronze

    bronze_dir = tmp_path / "bronze"
    run_bronze(spark, raw_data, bronze_dir)

    # A file arrives with two columns swapped in the header.
    path = sorted((raw_data / "bank_debits").glob("date=*/*.csv"))[0]
    bad_dir = raw_data / "bank_debits" / "date=2026-12-10"
    bad_dir.mkdir()
    frame = pd.read_csv(path, dtype=str)
    frame = frame[["payer_vpa", "rrn", *frame.columns[2:]]]
    frame.to_csv(bad_dir / "bank_debits_20261210.csv", index=False)

    with pytest.raises(Exception):
        run_bronze(spark, raw_data, bronze_dir)
    # The failed file was not recorded, so it will be retried after a fix.
    assert "bank_debits/date=2026-12-10/bank_debits_20261210.csv" not in load_manifest(
        bronze_dir, "bank_debits"
    )
