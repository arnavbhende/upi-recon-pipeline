"""Generate clean transaction rows for the app, bank, and settlement feeds."""

from uuid import UUID
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from src.generator.config import GeneratorConfig


TZ = ZoneInfo("Asia/Kolkata")
APP_COLUMNS = (
    "txn_id",
    "rrn",
    "txn_type",
    "payer_vpa",
    "payee_vpa",
    "merchant_id",
    "amount",
    "status",
    "txn_timestamp",
    "app_name",
    "original_rrn",
)
BANK_COLUMNS = (
    "rrn",
    "payer_vpa",
    "bank_code",
    "debit_amount",
    "debit_timestamp",
    "debit_status",
)
SETTLEMENT_COLUMNS = (
    "settlement_id",
    "rrn",
    "merchant_id",
    "gross_amount",
    "fee",
    "net_amount",
    "settlement_date",
    "settlement_status",
)
CATEGORY_MEDIANS = {
    "grocery": 450,
    "food": 650,
    "fuel": 1_000,
    "utilities": 1_200,
    "fashion": 2_500,
    "electronics": 12_000,
    "travel": 15_000,
    "p2p": 900,
}
CATEGORY_SIGMAS = {
    "grocery": 0.65,
    "food": 0.7,
    "fuel": 0.55,
    "utilities": 0.7,
    "fashion": 0.85,
    "electronics": 1.0,
    "travel": 1.0,
    "p2p": 0.9,
}


def new_rrn(rng: np.random.Generator) -> str:
    """Return a seeded, UPI-style 12-digit reference number."""
    return str(int(rng.integers(100_000_000_000, 1_000_000_000_000)))


def new_uuid(rng: np.random.Generator) -> str:
    """Return a deterministic UUID from the generator's random stream."""
    return str(UUID(bytes=rng.bytes(16)))


def generate_transactions(
    config: GeneratorConfig,
    users: pd.DataFrame,
    merchants: pd.DataFrame,
    rng: np.random.Generator,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Build the three clean transaction feeds and ordinary refunds."""
    total = config.num_days * config.txns_per_day
    user_rows = users.to_dict("records")
    merchant_rows = merchants.to_dict("records")
    user_indices = rng.integers(0, len(user_rows), size=total)
    merchant_indices = rng.integers(0, len(merchant_rows), size=total)
    p2m = rng.random(total) < 0.85
    txn_types = np.where(p2m, "P2M", "P2P")
    payee_user_indices = rng.integers(0, len(user_rows), size=total)
    same_user = ~p2m & (payee_user_indices == user_indices)
    payee_user_indices[same_user] = (payee_user_indices[same_user] + 1) % len(user_rows)

    user_vpas = users["vpa"].to_numpy()
    user_banks = users["bank_code"].to_numpy()
    user_ids = users["user_id"].to_numpy()
    merchant_ids = merchants["merchant_id"].to_numpy()
    merchant_vpas = merchants["merchant_vpa"].to_numpy()
    categories = merchants["category"].to_numpy()[merchant_indices]
    categories = np.where(p2m, categories, "p2p")
    medians = pd.Series(categories).map(CATEGORY_MEDIANS).to_numpy(dtype=float)
    sigmas = pd.Series(categories).map(CATEGORY_SIGMAS).to_numpy(dtype=float)
    amounts = np.minimum(
        rng.lognormal(np.log(medians), sigmas), 100_000.0
    ).round(2)
    statuses = rng.choice(["SUCCESS", "FAILED", "PENDING"], size=total, p=[0.96, 0.03, 0.01])

    # Keep row positions in each day contiguous for deterministic partitioning.
    day_offsets = np.repeat(np.arange(config.num_days), config.txns_per_day)
    seconds = _sample_seconds(total, rng)
    debit_delays = rng.integers(2, 31, size=total)
    rrns = _unique_rrns(total, rng)
    txn_dates = _dates_for_offsets(config, day_offsets)
    merchant_for_txn = merchant_ids[merchant_indices]
    app = pd.DataFrame(
        {
            "txn_id": _uuid_values(total, rng),
            "rrn": rrns,
            "txn_type": txn_types,
            "payer_vpa": user_vpas[user_indices],
            "payee_vpa": np.where(
                p2m, merchant_vpas[merchant_indices], user_vpas[payee_user_indices]
            ),
            "merchant_id": np.where(p2m, merchant_for_txn, None),
            "amount": amounts,
            "status": statuses,
            "txn_timestamp": _format_timestamps(txn_dates, seconds),
            "app_name": rng.choice(
                ["Tamarind Kite Pay", "Monsoon Pixel UPI", "Copper Mango Pay"],
                size=total,
            ),
            "original_rrn": None,
            "_partition_date": txn_dates,
            "_user_id": user_ids[user_indices],
            "_day_offset": day_offsets,
            "_seconds_after_midnight": seconds,
        }
    )
    bank = pd.DataFrame(
        {
            "rrn": rrns,
            "payer_vpa": user_vpas[user_indices],
            "bank_code": user_banks[user_indices],
            "debit_amount": amounts,
            "debit_timestamp": _format_timestamps(txn_dates, seconds + debit_delays),
            "debit_status": np.where(statuses == "SUCCESS", "DEBITED", "NOT_DEBITED"),
            "_partition_date": txn_dates,
        }
    )

    settled_mask = p2m & (statuses == "SUCCESS")
    settlements = _settlements(
        rrns[settled_mask],
        merchant_for_txn[settled_mask],
        amounts[settled_mask],
        day_offsets[settled_mask] + 1,
        config,
        config.fee_percent,
        rng,
    )

    # Refund timestamps are always after the original payment, including same-day refunds.
    refund_candidates = np.flatnonzero(settled_mask)
    refund_count = int(round(len(refund_candidates) * 0.02))
    if refund_count:
        chosen = rng.choice(refund_candidates, size=refund_count, replace=False)
        refund_day_offsets = day_offsets[chosen].copy()
        refund_seconds = np.empty(refund_count, dtype=np.int64)
        next_day = rng.random(refund_count) < 0.5
        seconds_left = 86_399 - seconds[chosen]
        next_day |= seconds_left <= 0
        for index in range(refund_count):
            if next_day[index]:
                refund_day_offsets[index] += 1
                refund_seconds[index] = int(rng.integers(0, 86_400))
            else:
                refund_seconds[index] = seconds[chosen[index]] + int(
                    rng.integers(1, seconds_left[index] + 1)
                )
        refund_amounts = (
            amounts[chosen] * rng.choice([0.5, 1.0], size=refund_count)
        ).round(2)
        refund_rrns = _unique_rrns(
            refund_count, rng, existing=set(rrns.astype(str))
        )
        refund_dates = _dates_for_offsets(config, refund_day_offsets)
        refund_rows = pd.DataFrame(
            {
                "txn_id": _uuid_values(refund_count, rng),
                "rrn": refund_rrns,
                "txn_type": "REFUND",
                "payer_vpa": app["payee_vpa"].to_numpy()[chosen],
                "payee_vpa": app["payer_vpa"].to_numpy()[chosen],
                "merchant_id": merchant_for_txn[chosen],
                "amount": refund_amounts,
                "status": "SUCCESS",
                "txn_timestamp": _format_timestamps(refund_dates, refund_seconds),
                "app_name": app["app_name"].to_numpy()[chosen],
                "original_rrn": rrns[chosen],
                "_partition_date": refund_dates,
                "_user_id": user_ids[user_indices[chosen]],
                "_day_offset": refund_day_offsets,
                "_seconds_after_midnight": refund_seconds,
            }
        )
        app = pd.concat([app, refund_rows], ignore_index=True)
        refund_settlements = _settlements(
            refund_rrns,
            merchant_for_txn[chosen],
            -refund_amounts,
            refund_day_offsets + 1,
            config,
            0.0,
            rng,
        )
        settlements = pd.concat([settlements, refund_settlements], ignore_index=True)

    app.drop(columns=["_day_offset", "_seconds_after_midnight"], inplace=True)
    return app, bank, settlements


def _sample_seconds(count: int, rng: np.random.Generator) -> np.ndarray:
    """Sample seconds within a day using a weighted hourly activity profile."""
    # One weight per hour, index 0 = 00:00-00:59. Traffic tapers off after
    # 10 PM, is near zero from 1-5 AM, and peaks around 1 PM and 8 PM.
    weights = np.array(
        [0.3, 0.05, 0.03, 0.03, 0.04, 0.1, 0.3, 0.7, 1, 1.2, 1.5, 1.8,
         2.2, 3.2, 2.2, 1.8, 1.6, 1.8, 2.2, 3.0, 3.5, 2.5, 1.4, 0.7],
        dtype=float,
    )
    hours = rng.choice(np.arange(24), size=count, p=weights / weights.sum())
    return hours * 3_600 + rng.integers(0, 3_600, size=count)


def _dates_for_offsets(config: GeneratorConfig, offsets: np.ndarray) -> np.ndarray:
    """Translate day offsets to stable ISO date strings."""
    start = np.datetime64(config.start_date.isoformat(), "D")
    return np.datetime_as_string(start + offsets.astype("timedelta64[D]"), unit="D")


def _format_timestamps(days: np.ndarray, seconds: np.ndarray) -> np.ndarray:
    """Format local wall-clock timestamps with an ISO 8601 UTC offset."""
    local = pd.DatetimeIndex(pd.to_datetime(days) + pd.to_timedelta(seconds, unit="s"))
    formatted = pd.Series(local.tz_localize(TZ).strftime("%Y-%m-%dT%H:%M:%S%z"))
    return formatted.str.replace(r"([+-]\d{2})(\d{2})$", r"\1:\2", regex=True).to_numpy()


def _uuid_values(count: int, rng: np.random.Generator) -> list[str]:
    """Create UUID strings from one batch of seeded random bytes."""
    raw = rng.bytes(count * 16)
    return [str(UUID(bytes=raw[offset:offset + 16])) for offset in range(0, len(raw), 16)]


def _unique_rrns(
    count: int, rng: np.random.Generator, existing: set[str] | None = None
) -> np.ndarray:
    """Create unique numeric references, checking the rare random collision."""
    values = np.char.zfill(
        rng.integers(100_000_000_000, 1_000_000_000_000, size=count).astype(str), 12
    )
    existing_values = set() if existing is None else existing
    while True:
        unique, frequencies = np.unique(values, return_counts=True)
        duplicates = unique[frequencies > 1]
        conflicts = np.isin(values, duplicates)
        if existing_values:
            conflicts |= np.isin(values, tuple(existing_values))
        if not conflicts.any():
            return values.astype(object)
        values[conflicts] = np.char.zfill(
            rng.integers(100_000_000_000, 1_000_000_000_000, size=int(conflicts.sum()))
            .astype(str),
            12,
        )


def _settlements(
    rrns: np.ndarray,
    merchant_ids: np.ndarray,
    gross_amounts: np.ndarray,
    settlement_day_offsets: np.ndarray,
    config: GeneratorConfig,
    fee_percent: float,
    rng: np.random.Generator,
) -> pd.DataFrame:
    """Build settlement rows for successful P2M payments and refunds."""
    fees = (gross_amounts * fee_percent / 100).round(2)
    return pd.DataFrame(
        {
            "settlement_id": _uuid_values(len(rrns), rng),
            "rrn": rrns,
            "merchant_id": merchant_ids,
            "gross_amount": gross_amounts.round(2),
            "fee": fees,
            "net_amount": (gross_amounts - fees).round(2),
            "settlement_date": _dates_for_offsets(config, settlement_day_offsets),
            "settlement_status": rng.choice(
                ["SETTLED", "ON_HOLD"], size=len(rrns), p=[0.98, 0.02]
            ),
            "_partition_date": _dates_for_offsets(config, settlement_day_offsets),
        }
    )


