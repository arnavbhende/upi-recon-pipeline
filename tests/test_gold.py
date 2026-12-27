"""Tests for the gold layer: every check finds its planted problems.

Runs the whole pipeline (generator -> bronze -> silver -> gold -> evaluate) on
a small data set, then checks the scores. Needs Java, so it runs in the Codespace.
"""

import shutil
from pathlib import Path

import pandas as pd
import pytest

from src.generator.config import GeneratorConfig
from src.generator.main import run as generate
from src.pipeline.gold_checks import ALL_CHECKS

pytestmark = pytest.mark.skipif(shutil.which("java") is None, reason="Spark needs Java")

# Minimum precision/recall per rule on the small test data set.
DEFAULT_MINIMUM = (0.9, 0.9)
MINIMUM = {
    # Big payments are normal in travel/electronics, so this rule trades
    # recall for precision (see gold_checks.py).
    "HIGH_AMOUNT": (0.7, 0.5),
    "ODD_HOURS": (0.85, 0.9),
}


@pytest.fixture(scope="module")
def pipeline(tmp_path_factory):
    from src.pipeline.bronze import run_bronze
    from src.pipeline.evaluate import evaluate
    from src.pipeline.gold import run_gold
    from src.pipeline.silver import run_silver
    from src.pipeline.spark import get_spark

    root = tmp_path_factory.mktemp("gold") / "data"
    generate(GeneratorConfig(
        start_date=pd.Timestamp("2026-12-01").date(),
        num_days=2,
        txns_per_day=3_000,  # enough P2P payments to plant velocity and mule patterns
        seed=21,
        output_dir=root,
    ))
    spark = get_spark("gold-tests")
    run_bronze(spark, root / "raw", root / "bronze")
    run_silver(spark, root / "bronze", root / "silver", root / "quarantine")
    result = run_gold(spark, root / "silver", root / "quarantine", root / "gold")
    scores = evaluate(
        spark, root / "ground_truth" / "anomalies.csv", root / "gold", root / "quarantine",
        output=root / "gold" / "evaluation.csv",
    )
    yield spark, root, result, {row["anomaly_type"]: row for row in scores}
    spark.stop()


def test_every_check_flags_something(pipeline):
    _, _, result, _ = pipeline
    for check in ALL_CHECKS:
        assert result.flagged.get(check.anomaly_type, 0) > 0, check.anomaly_type


@pytest.mark.parametrize("anomaly_type", [check.anomaly_type for check in ALL_CHECKS])
def test_precision_and_recall(pipeline, anomaly_type):
    _, _, _, scores = pipeline
    score = scores[anomaly_type]
    min_precision, min_recall = MINIMUM.get(anomaly_type, DEFAULT_MINIMUM)
    assert score["precision"] >= min_precision, score
    assert score["recall"] >= min_recall, score


def test_quarantine_scores_perfectly(pipeline):
    _, _, _, scores = pipeline
    assert scores["DQ_QUARANTINE"]["precision"] == 1.0
    assert scores["DQ_QUARANTINE"]["recall"] == 1.0


def test_exceptions_table_shape(pipeline):
    from pyspark.sql import functions as F

    spark, root, _, _ = pipeline
    exceptions = spark.read.parquet(str(root / "gold" / "exceptions"))
    expected = {
        "rrn", "anomaly_category", "anomaly_type", "txn_date", "amount", "payer_vpa",
        "payee_vpa", "merchant_id", "amount_at_risk", "details", "detected_at",
    }
    assert expected <= set(exceptions.columns)
    # Never the same problem twice for one transaction.
    assert exceptions.count() == exceptions.dropDuplicates(["rrn", "anomaly_type"]).count()
    assert exceptions.where(F.col("amount_at_risk") < 0).count() == 0
    assert exceptions.where(F.col("details").isNull()).count() == 0


def test_daily_summary_matches_exceptions(pipeline):
    from pyspark.sql import functions as F

    spark, root, _, _ = pipeline
    summary = spark.read.parquet(str(root / "gold" / "daily_summary")).toPandas()
    app_days = (
        spark.read.parquet(str(root / "silver" / "app_transactions"))
        .select(F.to_date("txn_timestamp").alias("d")).distinct().count()
    )
    assert len(summary) == app_days

    exceptions = spark.read.parquet(str(root / "gold" / "exceptions"))
    in_summary_days = exceptions.where(F.col("txn_date").isin(list(summary["txn_date"])))
    recon = in_summary_days.where(F.col("anomaly_category") == "RECON").count()
    fraud = in_summary_days.where(F.col("anomaly_category") == "FRAUD").count()
    assert summary["recon_exceptions"].sum() == recon
    assert summary["fraud_alerts"].sum() == fraud
    assert summary["quarantined_rows"].sum() > 0


def test_evaluation_csv_is_written(pipeline):
    _, root, _, _ = pipeline
    saved = pd.read_csv(root / "gold" / "evaluation.csv")
    assert {"DQ_QUARANTINE", "ALL_RECON_AND_FRAUD"} <= set(saved["anomaly_type"])


def test_gold_never_reads_the_ground_truth():
    """Only evaluate.py may look at the answer key."""
    for module in ("gold.py", "gold_checks.py"):
        source = (Path("src/pipeline") / module).read_text(encoding="utf-8")
        assert "anomalies.csv" not in source
        assert "ground_truth" not in source


def test_evaluate_through_date_scores_only_earlier_days(pipeline):
    """The daily Airflow run scores only days whose data is complete."""
    from datetime import date

    from src.pipeline.evaluate import evaluate

    spark, root, _, full = pipeline
    truth = pd.read_csv(root / "ground_truth" / "anomalies.csv", dtype=str)
    planted = truth[
        truth["anomaly_category"].isin(["RECON", "FRAUD"]) & (truth["injected_date"] <= "2026-12-01")
    ]
    expected_real = len(planted.drop_duplicates(["rrn", "anomaly_type"]))

    scores = evaluate(
        spark, root / "ground_truth" / "anomalies.csv", root / "gold", root / "quarantine",
        through_date=date(2026, 12, 1),
    )
    by_type = {row["anomaly_type"]: row for row in scores}
    total = by_type["ALL_RECON_AND_FRAUD"]
    assert total["true_positives"] + total["false_negatives"] == expected_real
    assert total["true_positives"] < full["ALL_RECON_AND_FRAUD"]["true_positives"]
    # Reconciliation checks stay exact on a partial window.
    for row in scores:
        if row["anomaly_category"] == "RECON":
            assert row["false_positives"] == 0, row


def test_gold_runs_on_the_first_day_before_any_settlement(pipeline, tmp_path):
    """Day 1 of a daily run has no settlements yet (they arrive T+1)."""
    from datetime import date

    from src.pipeline.bronze import run_bronze
    from src.pipeline.gold import run_gold
    from src.pipeline.land import land_day
    from src.pipeline.silver import run_silver

    spark, root, _, _ = pipeline
    day1 = tmp_path / "data"
    land_day(date(2026, 12, 1), source_dir=root / "raw", raw_dir=day1 / "raw")
    run_bronze(spark, day1 / "raw", day1 / "bronze")
    run_silver(spark, day1 / "bronze", day1 / "silver", day1 / "quarantine")
    assert not any((day1 / "silver" / "settlements").rglob("*.parquet"))

    result = run_gold(spark, day1 / "silver", day1 / "quarantine", day1 / "gold")

    assert sum(result.flagged.values()) > 0
    summary = spark.read.parquet(str(day1 / "gold" / "daily_summary")).toPandas()
    assert len(summary) == 1
