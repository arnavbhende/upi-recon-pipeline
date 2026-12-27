"""Silver layer: clean, typed, validated data, built from bronze.

For every source the job:
1. Reads only the bronze dates that changed since the last silver run.
2. Collapses exact duplicate rows into one, keeping how many copies there were
   in _duplicate_count. Nothing is lost: reconciliation later reports these
   as duplicate transactions.
3. Applies the rules in silver_rules.py: repairs what is safe to repair
   (listed in _dq_fixes) and finds what cannot be repaired (_dq_errors).
4. Writes valid rows, with real types, to data/silver/<source>/ and invalid
   rows, with their ORIGINAL raw values and the reasons, to
   data/quarantine/<source>/, so they can be inspected and fixed upstream.

How incremental loading works here:
For each bronze date we look at the latest _ingested_at (when bronze last
loaded that date). A state file per source remembers the value silver saw
last time. Dates where it differs are reprocessed; their silver and
quarantine partitions are replaced. The state is saved only after both writes
succeed, so a crash just means the date is processed again on the next run.

Run from the repository root (inside the Codespace), after the bronze job:
    python -m src.pipeline.silver
    python -m src.pipeline.silver --full-refresh
"""

import argparse
import json
import logging
import os
import shutil
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.pipeline.schemas import MASTER_SOURCES, PARTITIONED_SOURCES
from src.pipeline.silver_rules import MASTER_RULES, PARTITIONED_RULES, Rules
from src.pipeline.spark import get_spark

LOGGER = logging.getLogger("silver")
LINEAGE = ("_source_file", "_ingested_at", "_batch_id")
STATE_DIR = "_state"


@dataclass
class SilverResult:
    """What one silver run did for one source."""

    source: str
    dates: list[str] = field(default_factory=list)
    silver_rows: int = 0
    quarantined_rows: int = 0
    duplicates_removed: int = 0
    errors: dict[str, int] = field(default_factory=dict)
    fixes: dict[str, int] = field(default_factory=dict)


# ------------------------------------------------------- state helpers


def _state_path(silver_dir: Path, source: str) -> Path:
    return silver_dir / STATE_DIR / f"{source.replace('/', '_')}.json"


def load_state(silver_dir: Path, source: str) -> dict:
    """Bronze version (latest _ingested_at) already processed, per date."""
    path = _state_path(silver_dir, source)
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def save_state(silver_dir: Path, source: str, state: dict) -> None:
    path = _state_path(silver_dir, source)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".json.tmp")
    temp.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(temp, path)


def _has_data(path: Path) -> bool:
    return path.exists() and any(path.rglob("*.parquet"))


def _bronze_versions(bronze: DataFrame, by_date: bool) -> dict[str, str]:
    """{date: latest _ingested_at} for partitioned sources, {"all": ...} otherwise."""
    if not by_date:
        latest = bronze.agg(F.max("_ingested_at")).first()[0]
        return {"all": str(latest)}
    rows = bronze.groupBy("date").agg(F.max("_ingested_at").alias("v")).collect()
    return {row["date"]: str(row["v"]) for row in rows}


def _drop_partitions(path: Path, dates: list[str]) -> None:
    """Delete old date folders so they are fully replaced, even by zero rows."""
    for day in dates:
        shutil.rmtree(path / f"date={day}", ignore_errors=True)


# ---------------------------------------------------- transformations


def collapse_duplicates(df: DataFrame, columns: tuple[str, ...], by_date: bool) -> DataFrame:
    """Keep one row per group of identical rows, remembering how many there were."""
    keys = [*columns, "date"] if by_date else list(columns)
    return df.groupBy(*keys).agg(
        F.count(F.lit(1)).alias("_duplicate_count"),
        F.min("_source_file").alias("_source_file"),
        F.max("_ingested_at").alias("_ingested_at"),
        F.max("_batch_id").alias("_batch_id"),
    )


def _flags(checks: list[tuple]) -> Column:
    """Array with the code of every check that is true, e.g. ["missing_amount"]."""
    found = F.array(*[F.when(condition, F.lit(code)) for condition, code in checks])
    return F.filter(found, lambda value: value.isNotNull()).cast("array<string>")


def apply_rules(df: DataFrame, rules: Rules, extra_errors=()) -> DataFrame:
    return df.withColumn("_dq_errors", _flags([*rules.errors, *extra_errors])).withColumn(
        "_dq_fixes", _flags(rules.fixes)
    )


def split_valid_and_quarantine(
    checked: DataFrame, rules: Rules, raw_columns: tuple[str, ...], by_date: bool
) -> tuple[DataFrame, DataFrame]:
    """Valid rows get typed columns; invalid rows keep their raw text."""
    partition = ["date"] if by_date else []
    is_valid = F.size("_dq_errors") == 0
    valid = checked.where(is_valid).select(
        *[expression.alias(name) for name, expression in rules.typed.items()],
        "_dq_fixes", "_duplicate_count", *LINEAGE,
        F.current_timestamp().alias("_silver_processed_at"),
        *partition,
    )
    quarantine = checked.where(~is_valid).select(
        *raw_columns,
        "_dq_errors", "_duplicate_count", *LINEAGE,
        F.current_timestamp().alias("_quarantined_at"),
        *partition,
    )
    return valid, quarantine


# --------------------------------------------------------- reporting


def _count(spark: SparkSession, path: Path, dates=None) -> int:
    if not _has_data(path):
        return 0
    df = spark.read.parquet(str(path))
    return (df.where(F.col("date").isin(dates)) if dates else df).count()


def _reason_counts(spark: SparkSession, path: Path, column: str, dates=None) -> dict[str, int]:
    """How often each fix or error code appears, e.g. {"missing_amount": 5}."""
    if not _has_data(path):
        return {}
    df = spark.read.parquet(str(path))
    if dates:
        df = df.where(F.col("date").isin(dates))
    rows = df.select(F.explode(column).alias("code")).groupBy("code").count().collect()
    return dict(sorted((row["code"], row["count"]) for row in rows))


def _duplicates_removed(spark: SparkSession, paths: list[Path], dates=None) -> int:
    total = 0
    for path in paths:
        if _has_data(path):
            df = spark.read.parquet(str(path))
            if dates:
                df = df.where(F.col("date").isin(dates))
            total += df.agg(F.sum(F.col("_duplicate_count") - 1)).first()[0] or 0
    return int(total)


def _log(result: SilverResult) -> None:
    where = f" for dates {', '.join(result.dates)}" if result.dates else ""
    LOGGER.info(
        "%s%s: %d silver rows, %d quarantined, %d duplicate copies removed",
        result.source, where, result.silver_rows, result.quarantined_rows,
        result.duplicates_removed,
    )
    for label, counts in (("quarantine reason", result.errors), ("fix applied", result.fixes)):
        for code, number in counts.items():
            LOGGER.info("  %s %s: %d", label, code, number)


# ----------------------------------------------------------- loaders


def process_partitioned_source(
    spark: SparkSession, bronze_dir: Path, silver_dir: Path, quarantine_dir: Path, source: str
) -> SilverResult:
    result = SilverResult(source)
    bronze_path = bronze_dir / source
    if not _has_data(bronze_path):
        LOGGER.warning("%s: no bronze data at %s, skipping", source, bronze_path)
        return result

    bronze = spark.read.parquet(str(bronze_path))
    versions = _bronze_versions(bronze, by_date=True)
    state = load_state(silver_dir, source)
    result.dates = sorted(day for day, version in versions.items() if state.get(day) != version)
    if not result.dates:
        LOGGER.info("%s: nothing new to process", source)
        return result

    columns = PARTITIONED_SOURCES[source]
    rules = PARTITIONED_RULES[source]()
    changed = bronze.where(F.col("date").isin(result.dates))  # partition pruning
    checked = apply_rules(collapse_duplicates(changed, columns, by_date=True), rules)
    valid, quarantine = split_valid_and_quarantine(checked, rules, columns, by_date=True)

    silver_path, quarantine_path = silver_dir / source, quarantine_dir / source
    for path, df in ((silver_path, valid), (quarantine_path, quarantine)):
        _drop_partitions(path, result.dates)
        df.repartition("date").write.mode("overwrite").partitionBy("date").parquet(str(path))

    state.update({day: versions[day] for day in result.dates})
    save_state(silver_dir, source, state)

    result.silver_rows = _count(spark, silver_path, result.dates)
    result.quarantined_rows = _count(spark, quarantine_path, result.dates)
    result.duplicates_removed = _duplicates_removed(
        spark, [silver_path, quarantine_path], result.dates
    )
    result.errors = _reason_counts(spark, quarantine_path, "_dq_errors", result.dates)
    result.fixes = _reason_counts(spark, silver_path, "_dq_fixes", result.dates)
    _log(result)
    return result


def process_master_source(
    spark: SparkSession, bronze_dir: Path, silver_dir: Path, quarantine_dir: Path, name: str
) -> SilverResult:
    source = f"master/{name}"
    result = SilverResult(source)
    bronze_path = bronze_dir / source
    if not _has_data(bronze_path):
        LOGGER.warning("%s: no bronze data at %s, skipping", source, bronze_path)
        return result

    bronze = spark.read.parquet(str(bronze_path))
    versions = _bronze_versions(bronze, by_date=False)
    if load_state(silver_dir, source) == versions:
        LOGGER.info("%s: nothing new to process", source)
        return result

    rules_factory, key = MASTER_RULES[name]
    rules = rules_factory()
    columns = MASTER_SOURCES[name]
    deduped = collapse_duplicates(bronze, columns, by_date=False)
    # Two DIFFERENT rows with the same id: we can't know which is right,
    # so both go to quarantine.
    deduped = deduped.withColumn("_key_count", F.count(F.lit(1)).over(Window.partitionBy(key)))
    checked = apply_rules(deduped, rules, [(F.col("_key_count") > 1, f"duplicate_{key}")])
    valid, quarantine = split_valid_and_quarantine(checked, rules, columns, by_date=False)

    silver_path, quarantine_path = silver_dir / source, quarantine_dir / source
    for path, df in ((silver_path, valid), (quarantine_path, quarantine)):
        shutil.rmtree(path, ignore_errors=True)  # small snapshot: replace it whole
        df.coalesce(1).write.mode("overwrite").parquet(str(path))
    save_state(silver_dir, source, versions)

    result.silver_rows = _count(spark, silver_path)
    result.quarantined_rows = _count(spark, quarantine_path)
    result.duplicates_removed = _duplicates_removed(spark, [silver_path, quarantine_path])
    result.errors = _reason_counts(spark, quarantine_path, "_dq_errors")
    _log(result)
    return result


def run_silver(
    spark: SparkSession,
    bronze_dir: Path = Path("data/bronze"),
    silver_dir: Path = Path("data/silver"),
    quarantine_dir: Path = Path("data/quarantine"),
    full_refresh: bool = False,
) -> list[SilverResult]:
    """Build silver and quarantine for every source and return what was done."""
    bronze_dir, silver_dir, quarantine_dir = Path(bronze_dir), Path(silver_dir), Path(quarantine_dir)
    if full_refresh:
        LOGGER.info("Full refresh: deleting %s and %s", silver_dir, quarantine_dir)
        shutil.rmtree(silver_dir, ignore_errors=True)
        shutil.rmtree(quarantine_dir, ignore_errors=True)

    results = [
        process_master_source(spark, bronze_dir, silver_dir, quarantine_dir, name)
        for name in MASTER_RULES
    ]
    results += [
        process_partitioned_source(spark, bronze_dir, silver_dir, quarantine_dir, source)
        for source in PARTITIONED_RULES
    ]
    totals = Counter()
    for result in results:
        totals.update(silver=result.silver_rows, quarantined=result.quarantined_rows)
    LOGGER.info(
        "Silver run finished: %d silver rows, %d quarantined",
        totals["silver"], totals["quarantined"],
    )
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the silver layer from bronze.")
    parser.add_argument("--bronze-dir", type=Path, default=Path("data/bronze"))
    parser.add_argument("--silver-dir", type=Path, default=Path("data/silver"))
    parser.add_argument("--quarantine-dir", type=Path, default=Path("data/quarantine"))
    parser.add_argument(
        "--full-refresh", action="store_true",
        help="delete silver and quarantine and rebuild them from bronze",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    spark = get_spark("silver")
    try:
        run_silver(spark, args.bronze_dir, args.silver_dir, args.quarantine_dir, args.full_refresh)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
