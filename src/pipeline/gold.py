"""Gold layer: reconciliation exceptions, fraud alerts and a daily summary.

Reads the silver layer, runs every check in gold_checks.py (Spark SQL), and
writes two tables:
    data/gold/exceptions/      one row per flagged transaction and problem type
    data/gold/daily_summary/   per day: volume, exceptions, leakage, fraud exposure

Why gold is rebuilt in full every run (unlike bronze and silver):
reconciliation compares records across days. A payment made on Dec 1 is
settled on Dec 2, a refund can come days later, and a velocity burst can
cross midnight. Rebuilding everything from silver keeps those comparisons
correct, and at this size it takes seconds. At a much larger scale you would
rebuild only a sliding window of recent days instead.

The gold layer never reads the ground truth file. Scoring against it lives
in evaluate.py, which is kept separate on purpose.

Run from the repository root (inside the Codespace), after silver:
    python -m src.pipeline.gold
"""

import argparse
import logging
import shutil
from dataclasses import dataclass, field
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.pipeline.gold_checks import ALL_CHECKS, DAILY_SUMMARY_SQL
from src.pipeline.schemas import PARTITIONED_SOURCES
from src.pipeline.silver_rules import settlements as settlement_rules
from src.pipeline.spark import get_spark

LOGGER = logging.getLogger("gold")
EXCEPTION_COLUMNS = (
    "rrn", "anomaly_category", "anomaly_type", "txn_date", "amount",
    "payer_vpa", "payee_vpa", "merchant_id", "amount_at_risk", "details",
)


@dataclass
class GoldResult:
    """Counts and money per anomaly type, plus overall totals."""

    flagged: dict[str, int] = field(default_factory=dict)
    amount_at_risk: dict[str, float] = field(default_factory=dict)
    leakage_amount: float = 0.0
    fraud_exposure: float = 0.0


def _has_data(path: Path) -> bool:
    return path.exists() and any(path.rglob("*.parquet"))


def _read(spark: SparkSession, path: Path) -> DataFrame:
    if not _has_data(path):
        raise FileNotFoundError(f"{path} has no data; run the silver job first")
    return spark.read.parquet(str(path))


def _read_settlements(spark: SparkSession, path: Path) -> DataFrame:
    """Silver settlements, or an empty table with the same columns.

    Settlements arrive one day after the payment (T+1), so on the very first
    day of a daily run there are none yet. That is normal, not an error: every
    payment is simply unsettled so far, and the next day's rebuild sees them.
    """
    if _has_data(path):
        return spark.read.parquet(str(path))
    LOGGER.warning("%s has no data yet (settlements arrive T+1); using an empty table", path)
    raw = StructType(
        [StructField(name, StringType()) for name in PARTITIONED_SOURCES["settlements"]]
    )
    rules = settlement_rules()
    return spark.createDataFrame([], raw).select(
        *[expression.alias(name) for name, expression in rules.typed.items()]
    )


def register_views(spark: SparkSession, silver_dir: Path, quarantine_dir: Path) -> DataFrame:
    """Create the SQL views the checks use. Returns the (cached) app view."""
    app = _read(spark, silver_dir / "app_transactions").withColumn(
        "txn_date", F.to_date("txn_timestamp")
    )
    # Every check reads app, so keep it in memory instead of re-reading it 11 times.
    app = app.cache()
    app.createOrReplaceTempView("app")
    _read(spark, silver_dir / "bank_debits").createOrReplaceTempView("bank")
    _read_settlements(spark, silver_dir / "settlements").createOrReplaceTempView("settlements")
    _read(spark, silver_dir / "master" / "users").createOrReplaceTempView("users")
    _read(spark, silver_dir / "master" / "merchants").createOrReplaceTempView("merchants")

    known = app.select("rrn")
    quarantined_app = quarantine_dir / "app_transactions"
    if _has_data(quarantined_app):
        known = known.unionByName(spark.read.parquet(str(quarantined_app)).select("rrn"))
    known.distinct().createOrReplaceTempView("app_known")

    quarantine_dates = [
        spark.read.parquet(str(quarantine_dir / source)).select("date")
        for source in ("app_transactions", "bank_debits", "settlements")
        if _has_data(quarantine_dir / source)
    ]
    empty = spark.createDataFrame([], StructType([StructField("date", StringType())]))
    reduce(DataFrame.unionByName, quarantine_dates, empty).createOrReplaceTempView(
        "quarantine_rows"
    )
    return app


def run_checks(spark: SparkSession) -> DataFrame:
    """Run every check and stack the results into one exceptions table."""
    results = [
        spark.sql(check.sql)
        .withColumn("anomaly_category", F.lit(check.category))
        .withColumn("anomaly_type", F.lit(check.anomaly_type))
        .select(*EXCEPTION_COLUMNS)
        for check in ALL_CHECKS
    ]
    # A transaction can be flagged once per problem type, never twice for the same one.
    return reduce(DataFrame.unionByName, results).dropDuplicates(["rrn", "anomaly_type"])


def _summarise(exceptions: DataFrame) -> GoldResult:
    result = GoldResult()
    rows = (
        exceptions.groupBy("anomaly_category", "anomaly_type")
        .agg(F.count("*").alias("n"), F.sum("amount_at_risk").alias("risk"))
        .orderBy("anomaly_category", "anomaly_type")
        .collect()
    )
    for row in rows:
        risk = float(row["risk"] or 0)
        result.flagged[row["anomaly_type"]] = row["n"]
        result.amount_at_risk[row["anomaly_type"]] = risk
        if row["anomaly_category"] == "RECON":
            result.leakage_amount += risk
        else:
            result.fraud_exposure += risk
    return result


def run_gold(
    spark: SparkSession,
    silver_dir: Path = Path("data/silver"),
    quarantine_dir: Path = Path("data/quarantine"),
    gold_dir: Path = Path("data/gold"),
) -> GoldResult:
    """Rebuild the gold tables from silver and return the totals."""
    silver_dir, quarantine_dir, gold_dir = Path(silver_dir), Path(quarantine_dir), Path(gold_dir)
    app = register_views(spark, silver_dir, quarantine_dir)
    try:
        exceptions_path = gold_dir / "exceptions"
        shutil.rmtree(exceptions_path, ignore_errors=True)
        (
            run_checks(spark)
            .withColumn("detected_at", F.current_timestamp())
            .repartition("anomaly_type")
            .write.mode("overwrite")
            .partitionBy("anomaly_type")
            .parquet(str(exceptions_path))
        )

        exceptions = spark.read.parquet(str(exceptions_path))
        exceptions.createOrReplaceTempView("exceptions")
        summary_path = gold_dir / "daily_summary"
        shutil.rmtree(summary_path, ignore_errors=True)
        spark.sql(DAILY_SUMMARY_SQL).coalesce(1).write.mode("overwrite").parquet(str(summary_path))

        result = _summarise(exceptions)
    finally:
        app.unpersist()

    for anomaly_type, count in result.flagged.items():
        LOGGER.info(
            "%-22s %7d flagged, INR %14s at risk",
            anomaly_type, count, f"{result.amount_at_risk[anomaly_type]:,.2f}",
        )
    LOGGER.info("Revenue leakage (reconciliation): INR %s", f"{result.leakage_amount:,.2f}")
    LOGGER.info("Fraud exposure (fraud alerts):    INR %s", f"{result.fraud_exposure:,.2f}")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the gold layer from silver.")
    parser.add_argument("--silver-dir", type=Path, default=Path("data/silver"))
    parser.add_argument("--quarantine-dir", type=Path, default=Path("data/quarantine"))
    parser.add_argument("--gold-dir", type=Path, default=Path("data/gold"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    spark = get_spark("gold")
    try:
        run_gold(spark, args.silver_dir, args.quarantine_dir, args.gold_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
