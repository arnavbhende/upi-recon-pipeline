"""Land one day of raw files, the way upstream systems would deliver them.

In real life the app, the bank and the settlement provider each drop a file
every day. Here the generator creates every day in advance under
data/source/, and this step copies one day into data/raw/, so the daily
Airflow run sees the data arrive one day at a time.

Master data (users, merchants, banks) is copied on every run. shutil.copy2
keeps the file's modification time, so bronze sees an unchanged file and does
not reload it.

Run from the repository root:
    python -m src.pipeline.land --date 2026-12-01
"""

import argparse
import logging
import shutil
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from src.pipeline.schemas import MASTER_SOURCES, PARTITIONED_SOURCES

LOGGER = logging.getLogger("land")


@dataclass
class LandResult:
    day: date
    files: dict[str, int] = field(default_factory=dict)  # source -> files copied


def land_day(day: date, source_dir: Path = Path("data/source/raw"),
             raw_dir: Path = Path("data/raw")) -> LandResult:
    """Copy one day's files from source_dir to raw_dir. Safe to run again."""
    source_dir, raw_dir = Path(source_dir), Path(raw_dir)
    if not source_dir.exists():
        raise FileNotFoundError(
            f"{source_dir} does not exist. Generate the source data first: "
            "python -m src.generator.main --output-dir data/source ..."
        )

    result = LandResult(day)
    for source in PARTITIONED_SOURCES:
        folder = f"date={day.isoformat()}"
        files = sorted((source_dir / source / folder).glob("*.csv"))
        target = raw_dir / source / folder
        for file in files:
            target.mkdir(parents=True, exist_ok=True)
            shutil.copy2(file, target / file.name)
        result.files[source] = len(files)

    for name in MASTER_SOURCES:
        file = source_dir / "master" / f"{name}.csv"
        if not file.exists():
            raise FileNotFoundError(f"master file {file} is missing")
        (raw_dir / "master").mkdir(parents=True, exist_ok=True)
        shutil.copy2(file, raw_dir / "master" / file.name)

    # Settlements may legitimately be missing (nothing settles on the first day),
    # but a day with no app transactions means the delivery did not arrive.
    if result.files.get("app_transactions", 0) == 0:
        raise FileNotFoundError(f"no app transaction file for {day} in {source_dir}")
    LOGGER.info("Landed %s: %s", day, result.files)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Copy one day of source files into data/raw.")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--source-dir", type=Path, default=Path("data/source/raw"))
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    land_day(args.date, args.source_dir, args.raw_dir)


if __name__ == "__main__":
    main()
