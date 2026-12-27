"""Bronze layer: copy raw CSV files into Parquet, exactly as they arrived.

Rules of the bronze layer:
- Keep every row and every value unchanged. All columns are read as text, so
  bad values such as "Rs. 120" or " success " survive; cleaning them is the
  silver layer's job. Bronze is the safety copy we can always rebuild from.
- Add lineage columns: which file a row came from, when it was loaded, and in
  which run (_source_file, _ingested_at, _batch_id).
- Load incrementally: only files that are new or changed since the last run.
- Be idempotent: running the same day twice must not create duplicate rows.

How incremental loading works here:
A manifest (JSON file) per source remembers every raw file already loaded,
with its size and modification time. On each run we compare the raw folder
against the manifest. For every date that has a new or changed file, we read
ALL files of that date and overwrite that one date partition in bronze
(dynamic partition overwrite, set in spark.py). Other dates are untouched.
The manifest is saved only after the write succeeds, so if a run crashes
halfway, the next run simply processes those files again.

Run from the repository root (inside the Codespace):
    python -m src.pipeline.bronze
    python -m src.pipeline.bronze --full-refresh
"""

import argparse
import json
import logging
import os
import shutil
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.pipeline.schemas import MASTER_SOURCES, PARTITIONED_SOURCES
from src.pipeline.spark import get_spark

LOGGER = logging.getLogger("bronze")
MANIFEST_DIR = "_manifests"


@dataclass
class SourceResult:
    """What one bronze run did for one source."""

    source: str
    files_read: int = 0
    rows_written: int = 0
    dates: list[str] = field(default_factory=list)


# ---------------------------------------------------------------- helpers


def string_schema(columns: tuple[str, ...]) -> StructType:
    """Every column as text: bronze never guesses or converts types."""
    return StructType([StructField(name, StringType(), True) for name in columns])


def _signature(path: Path) -> dict:
    """Size + modification time: cheap way to notice a new or changed file."""
    stat = path.stat()
    return {"size": stat.st_size, "mtime_ns": stat.st_mtime_ns}


def _manifest_path(bronze_dir: Path, source: str) -> Path:
    return bronze_dir / MANIFEST_DIR / f"{source}.json"


def load_manifest(bronze_dir: Path, source: str) -> dict:
    """Files already loaded for this source, keyed by path relative to raw/."""
    path = _manifest_path(bronze_dir, source)
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def save_manifest(bronze_dir: Path, source: str, manifest: dict) -> None:
    """Write to a temp file, then rename, so a crash never leaves half a file."""
    path = _manifest_path(bronze_dir, source)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".json.tmp")
    temp.write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(temp, path)


def _is_changed(path: Path, raw_dir: Path, manifest: dict) -> bool:
    entry = manifest.get(path.relative_to(raw_dir).as_posix())
    return entry is None or {k: entry[k] for k in ("size", "mtime_ns")} != _signature(path)


def _date_of(path: Path) -> str:
    """raw/app_transactions/date=2026-12-01/x.csv -> "2026-12-01"."""
    return path.parent.name.split("=", 1)[1]


def _read_csv(spark: SparkSession, files: list[Path], columns, base_path=None) -> DataFrame:
    reader = (
        spark.read.schema(string_schema(columns))
        .option("header", True)
        # enforceSchema=false makes Spark compare each file's header with the
        # expected columns and fail loudly if they differ, instead of silently
        # putting values into the wrong columns.
        .option("enforceSchema", False)
    )
    if base_path is not None:
        # basePath tells Spark where partition folders start, so it still
        # adds the `date` column even though we pass individual files.
        reader = reader.option("basePath", str(base_path))
    return reader.csv([str(f) for f in files])


def _add_lineage(df: DataFrame, batch_id: str) -> DataFrame:
    return (
        df.withColumn("_source_file", F.col("_metadata.file_name"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id))
    )


def _rows_per_file(spark: SparkSession, target: Path, dates=None) -> dict[str, int]:
    """Read back what was just written: confirms the write and gives row counts."""
    written = spark.read.parquet(str(target))
    if dates is not None:
        written = written.where(F.col("date").isin(dates))
    return {r["_source_file"]: r["count"] for r in written.groupBy("_source_file").count().collect()}


def _record(manifest, files, raw_dir, counts, batch_id) -> None:
    loaded_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    for path in files:
        manifest[path.relative_to(raw_dir).as_posix()] = {
            **_signature(path),
            "rows": counts.get(path.name, 0),
            "batch_id": batch_id,
            "loaded_at": loaded_at,
        }


# ---------------------------------------------------------------- loaders


def ingest_partitioned_source(
    spark: SparkSession, raw_dir: Path, bronze_dir: Path, source: str, batch_id: str
) -> SourceResult:
    """Load new or changed daily files of one source into bronze Parquet."""
    result = SourceResult(source)
    source_dir = raw_dir / source
    if not source_dir.exists():
        LOGGER.warning("%s: no raw folder at %s, skipping", source, source_dir)
        return result

    manifest = load_manifest(bronze_dir, source)
    all_files = sorted(source_dir.glob("date=*/*.csv"))
    changed = [f for f in all_files if _is_changed(f, raw_dir, manifest)]
    if not changed:
        LOGGER.info("%s: nothing new to load", source)
        return result

    # Re-read every file of an affected date, so that date's partition is
    # rewritten completely and stays consistent with the raw folder.
    result.dates = sorted({_date_of(f) for f in changed})
    files = [f for f in all_files if _date_of(f) in result.dates]

    df = _add_lineage(_read_csv(spark, files, PARTITIONED_SOURCES[source], source_dir), batch_id)
    target = bronze_dir / source
    (
        # One output file per date: avoids the "many small files" problem.
        df.repartition("date")
        .write.mode("overwrite")  # dynamic: replaces only these dates
        .partitionBy("date")
        .parquet(str(target))
    )

    counts = _rows_per_file(spark, target, result.dates)
    _record(manifest, files, raw_dir, counts, batch_id)
    save_manifest(bronze_dir, source, manifest)

    result.files_read = len(files)
    result.rows_written = sum(counts.values())
    LOGGER.info(
        "%s: loaded %d rows from %d files for dates %s",
        source, result.rows_written, result.files_read, ", ".join(result.dates),
    )
    return result


def ingest_master_source(
    spark: SparkSession, raw_dir: Path, bronze_dir: Path, name: str, batch_id: str
) -> SourceResult:
    """Reload a reference file (users, merchants, banks) when it changes."""
    result = SourceResult(f"master/{name}")
    path = raw_dir / "master" / f"{name}.csv"
    if not path.exists():
        LOGGER.warning("%s: no raw file at %s, skipping", result.source, path)
        return result

    manifest = load_manifest(bronze_dir, f"master_{name}")
    if not _is_changed(path, raw_dir, manifest):
        LOGGER.info("%s: nothing new to load", result.source)
        return result

    target = bronze_dir / "master" / name
    df = _add_lineage(_read_csv(spark, [path], MASTER_SOURCES[name]), batch_id)
    # Not partitioned, so "overwrite" replaces the whole table: a full snapshot.
    df.coalesce(1).write.mode("overwrite").parquet(str(target))

    counts = _rows_per_file(spark, target)
    _record(manifest, [path], raw_dir, counts, batch_id)
    save_manifest(bronze_dir, f"master_{name}", manifest)

    result.files_read = 1
    result.rows_written = sum(counts.values())
    LOGGER.info("%s: loaded %d rows", result.source, result.rows_written)
    return result


def run_bronze(
    spark: SparkSession,
    raw_dir: Path = Path("data/raw"),
    bronze_dir: Path = Path("data/bronze"),
    full_refresh: bool = False,
) -> list[SourceResult]:
    """Load every source into bronze and return what was done."""
    raw_dir, bronze_dir = Path(raw_dir), Path(bronze_dir)
    if full_refresh and bronze_dir.exists():
        LOGGER.info("Full refresh: deleting %s and its manifests", bronze_dir)
        shutil.rmtree(bronze_dir)

    batch_id = uuid.uuid4().hex[:12]
    LOGGER.info("Bronze run started, batch_id=%s", batch_id)
    results = [
        ingest_master_source(spark, raw_dir, bronze_dir, name, batch_id)
        for name in MASTER_SOURCES
    ]
    results += [
        ingest_partitioned_source(spark, raw_dir, bronze_dir, source, batch_id)
        for source in PARTITIONED_SOURCES
    ]
    LOGGER.info(
        "Bronze run finished: %d rows written in total",
        sum(r.rows_written for r in results),
    )
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Load raw CSV files into the bronze layer.")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--bronze-dir", type=Path, default=Path("data/bronze"))
    parser.add_argument(
        "--full-refresh", action="store_true",
        help="delete bronze and reload everything from raw",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    spark = get_spark("bronze")
    try:
        run_bronze(spark, args.raw_dir, args.bronze_dir, args.full_refresh)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
