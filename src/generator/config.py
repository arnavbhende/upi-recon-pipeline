"""Settings for reproducible synthetic data generation."""

from dataclasses import dataclass
from datetime import date
from pathlib import Path


@dataclass
class GeneratorConfig:
    """All inputs that affect generated data and anomaly rates."""

    start_date: date = date(2026, 12, 1)
    num_days: int = 7
    txns_per_day: int = 50_000
    num_users: int = 5_000
    num_merchants: int = 500
    num_banks: int = 8
    seed: int = 42
    output_dir: Path = Path("data")
    fee_percent: float = 0.0
    # Every rate below is a fraction of the rows ELIGIBLE for that anomaly,
    # not of all transactions. Most pools are large (all successful P2M rows),
    # but two are small, so they need higher rates to produce enough examples:
    # - DEBITED_BUT_FAILED only applies to FAILED rows (~3% of transactions)
    # - DUPLICATE_REFUND only applies to REFUND rows (~2% of successful P2M)
    rate_debited_but_failed: float = 0.12
    rate_missing_settlement: float = 0.005
    rate_amount_mismatch: float = 0.005
    rate_duplicate_app_txn: float = 0.005
    rate_duplicate_settlement: float = 0.005
    rate_duplicate_refund: float = 0.20
    rate_orphan_bank_debit: float = 0.005
    rate_velocity: float = 0.005
    rate_high_amount: float = 0.005
    rate_mule_account: float = 0.005
    rate_odd_hours: float = 0.005
    rate_data_quality: float = 0.003

    def __post_init__(self) -> None:
        """Reject settings that would make generation invalid."""
        if self.num_days < 1 or self.txns_per_day < 1:
            raise ValueError("num_days and txns_per_day must be positive")
        if min(self.num_users, self.num_merchants, self.num_banks) < 1:
            raise ValueError("master data counts must be positive")
        if self.fee_percent < 0:
            raise ValueError("fee_percent cannot be negative")
        for name, value in vars(self).items():
            if name.startswith("rate_") and not 0 <= value <= 1:
                raise ValueError(f"{name} must be between 0 and 1")
        self.output_dir = Path(self.output_dir)
