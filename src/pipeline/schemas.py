"""Expected columns of every raw source: the "data contract" with the producers.

The pipeline keeps its own copy of these instead of importing them from the
generator, because in real life the pipeline and the systems that send the
files are separate. tests/test_bronze.py checks that the two copies agree.
"""

# Daily files, stored as raw/<source>/date=YYYY-MM-DD/*.csv
PARTITIONED_SOURCES: dict[str, tuple[str, ...]] = {
    "app_transactions": (
        "txn_id", "rrn", "txn_type", "payer_vpa", "payee_vpa", "merchant_id",
        "amount", "status", "txn_timestamp", "app_name", "original_rrn",
    ),
    "bank_debits": (
        "rrn", "payer_vpa", "bank_code", "debit_amount", "debit_timestamp",
        "debit_status",
    ),
    "settlements": (
        "settlement_id", "rrn", "merchant_id", "gross_amount", "fee",
        "net_amount", "settlement_date", "settlement_status",
    ),
}

# Reference data, stored as raw/master/<name>.csv and replaced as a whole.
MASTER_SOURCES: dict[str, tuple[str, ...]] = {
    "users": (
        "user_id", "name", "vpa", "bank_code", "city", "signup_date",
        "avg_txn_amount", "usual_active_hours",
    ),
    "merchants": (
        "merchant_id", "merchant_name", "merchant_vpa", "category", "city",
        "onboarded_date",
    ),
    "banks": ("bank_code", "bank_name"),
}
