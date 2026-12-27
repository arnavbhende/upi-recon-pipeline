"""Score the pipeline against the generator's ground truth.

This is the ONLY code that reads data/ground_truth/anomalies.csv. The
pipeline itself never sees it, so these scores are an honest measure of how
well the rules find problems they were not told about.

For every anomaly type:
    true positives   flagged, and really a problem
    false positives  flagged, but not a problem (a false alarm)
    false negatives  a real problem that was missed
    precision = TP / (TP + FP)   "when we raise an alert, how often are we right?"
    recall    = TP / (TP + FN)   "of all real problems, how many did we catch?"

The DQ_QUARANTINE row scores silver: did the rows that cannot be repaired end
up in quarantine?

--through-date scores only days the pipeline has fully seen. The daily Airflow
run uses it: after landing day D, the settlements for day D have not arrived
yet (they come on D+1), so the run scores everything up to D-1. A real problem
counts by the day it was planted; a false alarm by its transaction date.

Run from the repository root (inside the Codespace), after gold:
    python -m src.pipeline.evaluate
"""

import argparse
import logging
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.pipeline.spark import get_spark

LOGGER = logging.getLogger("evaluate")

# Injected data quality problems that silver cannot repair, so they must be quarantined.
UNFIXABLE_DQ_TYPES = (
    "APP_NULL_PAYER", "APP_NULL_AMOUNT", "APP_NEGATIVE_AMOUNT", "APP_MALFORMED_TIMESTAMP",
    "BANK_NULL_PAYER", "BANK_NULL_AMOUNT", "BANK_NEGATIVE_AMOUNT",
    "BANK_MALFORMED_TIMESTAMP", "BANK_WRONG-CASE_STATUS",
)

SCORE_SQL = """
WITH matched AS (
    SELECT coalesce(t.anomaly_category, f.anomaly_category) AS anomaly_category,
           coalesce(t.anomaly_type, f.anomaly_type) AS anomaly_type,
           t.rrn IS NOT NULL AS is_real,
           f.rrn IS NOT NULL AS is_flagged
    FROM truth t
    FULL OUTER JOIN flagged f
      ON t.rrn = f.rrn AND t.anomaly_type = f.anomaly_type
),
counts AS (
    SELECT anomaly_category, anomaly_type,
           count_if(is_real AND is_flagged) AS true_positives,
           count_if(is_flagged AND NOT is_real) AS false_positives,
           count_if(is_real AND NOT is_flagged) AS false_negatives
    FROM matched
    GROUP BY anomaly_category, anomaly_type
),
with_total AS (
    SELECT * FROM counts
    UNION ALL
    SELECT 'ALL', 'ALL_RECON_AND_FRAUD', sum(true_positives), sum(false_positives), sum(false_negatives)
    FROM counts
    WHERE anomaly_category IN ('RECON', 'FRAUD')
)
SELECT anomaly_category, anomaly_type, true_positives, false_positives, false_negatives,
       round(true_positives / nullif(true_positives + false_positives, 0), 3) AS precision,
       round(true_positives / nullif(true_positives + false_negatives, 0), 3) AS recall
FROM with_total
ORDER BY CASE anomaly_category WHEN 'RECON' THEN 1 WHEN 'FRAUD' THEN 2 WHEN 'DQ' THEN 3 ELSE 4 END,
         anomaly_type
"""


def evaluate(
    spark: SparkSession,
    ground_truth: Path = Path("data/ground_truth/anomalies.csv"),
    gold_dir: Path = Path("data/gold"),
    quarantine_dir: Path = Path("data/quarantine"),
    output: Path | None = None,
    through_date: date | None = None,
) -> list[dict]:
    """Return one score row per anomaly type, and optionally save them as CSV."""
    truth = spark.read.option("header", True).csv(str(ground_truth))
    exceptions = spark.read.parquet(str(Path(gold_dir) / "exceptions"))

    quarantined = None
    for source in ("app_transactions", "bank_debits"):
        path = Path(quarantine_dir) / source
        if path.exists() and any(path.rglob("*.parquet")):
            rrns = spark.read.parquet(str(path)).select("rrn", F.to_date("date").alias("seen_date"))
            quarantined = rrns if quarantined is None else quarantined.unionByName(rrns)

    dq_label = [F.lit("DQ").alias("anomaly_category"), F.lit("DQ_QUARANTINE").alias("anomaly_type")]
    planted = F.to_date("injected_date").alias("planted_date")
    real = truth.where(F.col("anomaly_category").isin("RECON", "FRAUD")).select(
        "rrn", "anomaly_category", "anomaly_type", planted
    ).unionByName(
        truth.where(F.col("anomaly_type").isin(*UNFIXABLE_DQ_TYPES)).select("rrn", *dq_label, planted)
    ).groupBy("rrn", "anomaly_category", "anomaly_type").agg(F.min("planted_date").alias("planted_date"))
    flagged = exceptions.select(
        "rrn", "anomaly_category", "anomaly_type", F.col("txn_date").alias("seen_date")
    )
    if quarantined is not None:
        flagged = flagged.unionByName(quarantined.select("rrn", *dq_label, "seen_date"))

    if through_date is not None:
        cutoff = F.lit(str(through_date)).cast("date")
        # A flagged real problem is dated by when it was planted, a false alarm by its own date.
        flagged = (
            flagged.alias("f")
            .join(real.alias("t"), ["rrn", "anomaly_type"], "left")
            .where(F.coalesce(F.col("t.planted_date"), F.col("f.seen_date")) <= cutoff)
            .select("rrn", F.col("f.anomaly_category").alias("anomaly_category"), "anomaly_type")
        )
        real = real.where(F.col("planted_date") <= cutoff)

    real.select("rrn", "anomaly_category", "anomaly_type").distinct().createOrReplaceTempView("truth")
    flagged.select("rrn", "anomaly_category", "anomaly_type").distinct().createOrReplaceTempView("flagged")
    scores = spark.sql(SCORE_SQL)
    scores.show(50, truncate=False)

    rows = [row.asDict() for row in scores.collect()]
    if output is not None:
        output.parent.mkdir(parents=True, exist_ok=True)
        scores.toPandas().to_csv(output, index=False)
        LOGGER.info("Saved scores to %s", output)
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Score the pipeline against the ground truth.")
    parser.add_argument("--ground-truth", type=Path, default=Path("data/ground_truth/anomalies.csv"))
    parser.add_argument("--gold-dir", type=Path, default=Path("data/gold"))
    parser.add_argument("--quarantine-dir", type=Path, default=Path("data/quarantine"))
    parser.add_argument("--output", type=Path, default=Path("data/gold/evaluation.csv"))
    parser.add_argument(
        "--through-date", type=date.fromisoformat, default=None,
        help="Score only problems up to this day (YYYY-MM-DD). Default: all days.",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    spark = get_spark("evaluate")
    try:
        evaluate(
            spark, args.ground_truth, args.gold_dir, args.quarantine_dir, args.output,
            through_date=args.through_date,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
