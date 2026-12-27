"""Command-line entry point for the synthetic UPI generator."""

import argparse
import logging
from collections import Counter
from datetime import date
from pathlib import Path

import numpy as np

from src.generator.anomalies import inject_anomalies
from src.generator.config import GeneratorConfig
from src.generator.entities import generate_entities
from src.generator.transactions import generate_transactions
from src.generator.writers import write_outputs

LOGGER = logging.getLogger("upi_generator")


def parse_args() -> argparse.Namespace:
    """Parse generator command-line options."""
    parser = argparse.ArgumentParser(description="Generate synthetic UPI source data.")
    parser.add_argument("--start-date", type=date.fromisoformat, default=date(2026, 12, 1))
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--txns-per-day", type=int, default=50_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output-dir", type=Path, default=Path("data"))
    return parser.parse_args()


def run(config: GeneratorConfig) -> Counter:
    """Generate, inject, write, and summarize the complete data set."""
    rng = np.random.default_rng(config.seed)
    users, merchants, banks = generate_entities(config, rng)
    LOGGER.info(
        "Created master data: %d users, %d merchants, %d banks",
        len(users), len(merchants), len(banks),
    )
    app, bank_debits, settlements = generate_transactions(config, users, merchants, rng)
    app, bank_debits, settlements, truth = inject_anomalies(
        app, bank_debits, settlements, users, config, rng
    )
    write_outputs(
        config.output_dir, users, merchants, banks, app, bank_debits, settlements,
        truth, config.seed,
    )
    for source, frame in (
        ("app_transactions", app),
        ("bank_debits", bank_debits),
        ("settlements", settlements),
    ):
        for day, rows in frame.groupby("_partition_date", sort=True):
            LOGGER.info("%s date=%s rows=%d", source, day, len(rows))
    counts = Counter(truth["anomaly_type"])
    LOGGER.info("Ground-truth anomaly counts:")
    for anomaly, number in sorted(counts.items()):
        LOGGER.info("  %s: %d", anomaly, number)
    LOGGER.info("Wrote ground truth: %d anomaly records", len(truth))
    return counts


def main() -> None:
    """Run the CLI with logging progress and a concise summary."""
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = parse_args()
    run(
        GeneratorConfig(
            start_date=args.start_date,
            num_days=args.days,
            txns_per_day=args.txns_per_day,
            seed=args.seed,
            output_dir=args.output_dir,
        )
    )


if __name__ == "__main__":
    main()
