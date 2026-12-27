"""Fictional users, merchants, and banks."""

from datetime import timedelta

import numpy as np
import pandas as pd
from faker import Faker

from src.generator.config import GeneratorConfig


BANK_NAMES = (
    "Sahyadri Bank",
    "Konkan Co-op Bank",
    "Vindhya Trust Bank",
    "Malabar Union Bank",
    "Aravali Finance Bank",
    "Godavari People's Bank",
    "Nilgiri Mercantile Bank",
    "Satpura Cooperative Bank",
)
PSP_HANDLES = ("paybnk", "quickupi", "neopay", "zipbank")
MERCHANT_CATEGORIES = (
    "grocery",
    "food",
    "electronics",
    "travel",
    "fuel",
    "utilities",
    "fashion",
)


def generate_entities(
    config: GeneratorConfig, rng: np.random.Generator
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Create seeded Indian-locale user and merchant master data."""
    fake = Faker("en_IN")
    fake.seed_instance(config.seed)
    start = config.start_date

    banks = pd.DataFrame(
        [
            {"bank_code": f"FIC{index + 1:03d}", "bank_name": name}
            for index, name in enumerate(BANK_NAMES[: config.num_banks])
        ]
    )
    if config.num_banks > len(BANK_NAMES):
        banks = pd.concat(
            [
                banks,
                pd.DataFrame(
                    [
                        {
                            "bank_code": f"FIC{index + 1:03d}",
                            "bank_name": f"Fictional Regional Bank {index + 1}",
                        }
                        for index in range(len(BANK_NAMES), config.num_banks)
                    ]
                ),
            ],
            ignore_index=True,
        )

    users = []
    for index in range(config.num_users):
        handle = PSP_HANDLES[int(rng.integers(0, len(PSP_HANDLES)))]
        username = fake.user_name().replace("_", ".").lower()
        signup_days_ago = (
            int(rng.integers(0, 30))
            if index < min(100, config.num_users)
            else int(rng.integers(30, 365 * 3))
        )
        users.append(
            {
                "user_id": f"U{index + 1:06d}",
                "name": fake.name(),
                "vpa": f"{username}{index % 100:02d}@{handle}",
                "bank_code": str(rng.choice(banks["bank_code"].to_numpy())),
                "city": fake.city(),
                "signup_date": (start - timedelta(days=signup_days_ago)).isoformat(),
                "avg_txn_amount": round(float(rng.uniform(300, 5_000)), 2),
                "usual_active_hours": str(rng.choice(["day", "night"], p=[0.8, 0.2])),
            }
        )

    merchants = []
    for index in range(config.num_merchants):
        handle = PSP_HANDLES[int(rng.integers(0, len(PSP_HANDLES)))]
        category = str(rng.choice(MERCHANT_CATEGORIES))
        merchants.append(
            {
                "merchant_id": f"M{index + 1:05d}",
                "merchant_name": (
                    f"{fake.first_name()} {category.title()} "
                    f"House {index + 1:04d}"
                ),
                "merchant_vpa": f"shop{index + 1:05d}@{handle}",
                "category": category,
                "city": fake.city(),
                "onboarded_date": (
                    start - timedelta(days=int(rng.integers(30, 365 * 5)))
                ).isoformat(),
            }
        )

    return pd.DataFrame(users), pd.DataFrame(merchants), banks
