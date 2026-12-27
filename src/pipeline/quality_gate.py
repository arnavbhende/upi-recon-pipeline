"""Data quality gate: stop the daily run before gold if a day's data looks wrong.

Silver quarantines bad rows one by one. That is right for a few bad rows, but
if a large share of a day's file is bad (a broken export, a changed format),
the gold numbers for that day would be misleading. This gate fails the Airflow
run instead, so somebody looks at it before the reports go out.

Checks, for one day:
- the app file produced clean rows (an empty day means the data did not arrive)
- in each source, the share of quarantined rows is at most MAX_QUARANTINE_SHARE

It reads only Parquet metadata (row counts), so it takes well under a second.

Run from the repository root, after silver:
    python -m src.pipeline.quality_gate --date 2026-12-01
"""

import argparse
import logging
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq

from src.pipeline.schemas import PARTITIONED_SOURCES

LOGGER = logging.getLogger("quality_gate")
MAX_QUARANTINE_SHARE = 0.01  # 1% of a day's rows


class QualityGateError(RuntimeError):
    """The day's data failed the gate; gold should not be built from it."""


@dataclass
class SourceQuality:
    source: str
    clean_rows: int
    quarantined_rows: int

    @property
    def quarantine_share(self) -> float:
        total = self.clean_rows + self.quarantined_rows
        return self.quarantined_rows / total if total else 0.0


def _rows(folder: Path) -> int:
    # Spark's own files (_SUCCESS, .crc) are not data files.
    files = [f for f in folder.glob("*.parquet") if not f.name.startswith(("_", "."))]
    return sum(pq.ParquetFile(f).metadata.num_rows for f in files)


def check_day(day: date, silver_dir: Path = Path("data/silver"),
              quarantine_dir: Path = Path("data/quarantine"),
              max_share: float = MAX_QUARANTINE_SHARE) -> list[SourceQuality]:
    """Return the counts per source, or raise QualityGateError."""
    folder = f"date={day.isoformat()}"
    results = [
        SourceQuality(
            source,
            _rows(Path(silver_dir) / source / folder),
            _rows(Path(quarantine_dir) / source / folder),
        )
        for source in PARTITIONED_SOURCES
    ]
    for r in results:
        LOGGER.info("%-17s %s: %7d clean, %5d quarantined (%.2f%%)",
                    r.source, day, r.clean_rows, r.quarantined_rows, 100 * r.quarantine_share)

    problems = []
    app = next(r for r in results if r.source == "app_transactions")
    if app.clean_rows == 0:
        problems.append(f"no clean app transactions for {day}")
    problems += [
        f"{r.source}: {r.quarantine_share:.2%} of rows quarantined (limit {max_share:.2%})"
        for r in results
        if r.quarantine_share > max_share
    ]
    if problems:
        raise QualityGateError("Data quality gate failed: " + "; ".join(problems))
    LOGGER.info("Data quality gate passed for %s", day)
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Fail if one day's data quality is too poor.")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--silver-dir", type=Path, default=Path("data/silver"))
    parser.add_argument("--quarantine-dir", type=Path, default=Path("data/quarantine"))
    parser.add_argument("--max-share", type=float, default=MAX_QUARANTINE_SHARE)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    check_day(args.date, args.silver_dir, args.quarantine_dir, args.max_share)


if __name__ == "__main__":
    main()
