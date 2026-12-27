"""Cleaning and validation rules for each source in the silver layer.

Every source gets three lists:
- typed:  the output columns, converted to their real types
- fixes:  problems we can repair safely, e.g. " success " -> "SUCCESS".
          The row is kept, and the fix is written into _dq_fixes.
- errors: problems we cannot repair, e.g. a missing amount. The row goes to
          quarantine with the reasons in _dq_errors, and never reaches silver.

Silver only checks that each row is technically valid on its own. Business
checks across sources (is this payment settled? do the amounts match?) belong
to the reconciliation step, so they are NOT done here.

Spark 4 runs in ANSI mode: a plain cast("decimal") of "Rs. 120" raises an
error and stops the job. We use try_cast / try_to_timestamp instead, which
return null for bad values, so we can catch them as data quality errors.
"""

from dataclasses import dataclass

from pyspark.sql import Column
from pyspark.sql import functions as F

AMOUNT_TYPE = "decimal(12,2)"
# Timestamps look like 2026-12-01T14:47:34+05:30
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ssXXX"
CURRENCY_PREFIX = r"^\s*Rs\.?\s*"

APP_TXN_TYPES = ("P2M", "P2P", "REFUND")
APP_STATUSES = ("SUCCESS", "FAILED", "PENDING")
BANK_STATUSES = ("DEBITED", "NOT_DEBITED", "REVERSED")
SETTLEMENT_STATUSES = ("SETTLED", "ON_HOLD")


@dataclass(frozen=True)
class Rules:
    """Typed output columns plus the fix and error checks for one source."""

    typed: dict[str, Column]
    fixes: list[tuple[Column, str]]
    errors: list[tuple[Column, str]]


# ------------------------------------------------------------ helpers


def text(name: str) -> Column:
    """Trimmed text; an empty string counts as missing (null)."""
    trimmed = F.trim(F.col(name))
    return F.when(trimmed == "", None).otherwise(trimmed)


def code(name: str) -> Column:
    """Trimmed and upper-cased, for status and type codes."""
    return F.upper(text(name))


def amount_text(name: str) -> Column:
    """Amount text with a leading "Rs." removed."""
    return F.regexp_replace(text(name), CURRENCY_PREFIX, "")


def amount(name: str) -> Column:
    return amount_text(name).try_cast(AMOUNT_TYPE)


def timestamp(name: str) -> Column:
    return F.try_to_timestamp(text(name), F.lit(TIMESTAMP_FORMAT))


def date(name: str) -> Column:
    return text(name).try_cast("date")


def missing(name: str) -> Column:
    return text(name).isNull()


def not_in(value: Column, allowed: tuple[str, ...]) -> Column:
    """True when the value is missing or not one of the allowed codes."""
    return ~F.coalesce(value.isin(*allowed), F.lit(False))


def bad_amount(name: str) -> Column:
    """Present, but not a number even after removing "Rs."."""
    return text(name).isNotNull() & amount(name).isNull()


def amount_checks(name: str, must_be_positive: bool) -> list[tuple[Column, str]]:
    checks = [(missing(name), f"missing_{name}"), (bad_amount(name), f"invalid_{name}")]
    if must_be_positive:
        checks.append((amount(name) <= 0, f"non_positive_{name}"))
    return checks


def amount_fix(name: str) -> tuple[Column, str]:
    return (text(name) != amount_text(name), f"{name}_currency_prefix_removed")


def code_fix(name: str) -> tuple[Column, str]:
    return (F.col(name) != code(name), f"{name}_normalized")


def valid_rrn(name: str = "rrn") -> Column:
    """UPI reference numbers are exactly 12 digits."""
    return F.coalesce(text(name).rlike(r"^\d{12}$"), F.lit(False))


# ------------------------------------------------------------ sources


def app_transactions() -> Rules:
    txn_type = code("txn_type")
    return Rules(
        typed={
            "txn_id": text("txn_id"),
            "rrn": text("rrn"),
            "txn_type": txn_type,
            "payer_vpa": text("payer_vpa"),
            "payee_vpa": text("payee_vpa"),
            "merchant_id": text("merchant_id"),
            "amount": amount("amount"),
            "status": code("status"),
            "txn_timestamp": timestamp("txn_timestamp"),
            "app_name": text("app_name"),
            "original_rrn": text("original_rrn"),
        },
        fixes=[code_fix("status"), amount_fix("amount")],
        errors=[
            (missing("txn_id"), "missing_txn_id"),
            (~valid_rrn(), "invalid_rrn"),
            (not_in(txn_type, APP_TXN_TYPES), "invalid_txn_type"),
            (missing("payer_vpa"), "missing_payer_vpa"),
            (missing("payee_vpa"), "missing_payee_vpa"),
            *amount_checks("amount", must_be_positive=True),
            (not_in(code("status"), APP_STATUSES), "invalid_status"),
            (timestamp("txn_timestamp").isNull(), "invalid_txn_timestamp"),
            ((txn_type == "P2M") & missing("merchant_id"), "missing_merchant_id"),
            ((txn_type == "REFUND") & missing("original_rrn"), "missing_original_rrn"),
        ],
    )


def bank_debits() -> Rules:
    return Rules(
        typed={
            "rrn": text("rrn"),
            "payer_vpa": text("payer_vpa"),
            "bank_code": text("bank_code"),
            "debit_amount": amount("debit_amount"),
            "debit_timestamp": timestamp("debit_timestamp"),
            "debit_status": code("debit_status"),
        },
        fixes=[code_fix("debit_status"), amount_fix("debit_amount")],
        errors=[
            (~valid_rrn(), "invalid_rrn"),
            (missing("payer_vpa"), "missing_payer_vpa"),
            (missing("bank_code"), "missing_bank_code"),
            *amount_checks("debit_amount", must_be_positive=True),
            # " success " is not a bank status at all, so trimming can't save it.
            (not_in(code("debit_status"), BANK_STATUSES), "invalid_debit_status"),
            (timestamp("debit_timestamp").isNull(), "invalid_debit_timestamp"),
        ],
    )


def settlements() -> Rules:
    # Refund settlements are deductions, so negative amounts are valid here.
    return Rules(
        typed={
            "settlement_id": text("settlement_id"),
            "rrn": text("rrn"),
            "merchant_id": text("merchant_id"),
            "gross_amount": amount("gross_amount"),
            "fee": amount("fee"),
            "net_amount": amount("net_amount"),
            "settlement_date": date("settlement_date"),
            "settlement_status": code("settlement_status"),
        },
        fixes=[code_fix("settlement_status")],
        errors=[
            (missing("settlement_id"), "missing_settlement_id"),
            (~valid_rrn(), "invalid_rrn"),
            (missing("merchant_id"), "missing_merchant_id"),
            *amount_checks("gross_amount", must_be_positive=False),
            *amount_checks("fee", must_be_positive=False),
            *amount_checks("net_amount", must_be_positive=False),
            (date("settlement_date").isNull(), "invalid_settlement_date"),
            (not_in(code("settlement_status"), SETTLEMENT_STATUSES), "invalid_settlement_status"),
        ],
    )


def users() -> Rules:
    return Rules(
        typed={
            "user_id": text("user_id"),
            "name": text("name"),
            "vpa": text("vpa"),
            "bank_code": text("bank_code"),
            "city": text("city"),
            "signup_date": date("signup_date"),
            "avg_txn_amount": amount("avg_txn_amount"),
            "usual_active_hours": F.lower(text("usual_active_hours")),
        },
        fixes=[],
        errors=[
            (missing("user_id"), "missing_user_id"),
            (missing("vpa"), "missing_vpa"),
            (date("signup_date").isNull(), "invalid_signup_date"),
            *amount_checks("avg_txn_amount", must_be_positive=True),
        ],
    )


def merchants() -> Rules:
    return Rules(
        typed={
            "merchant_id": text("merchant_id"),
            "merchant_name": text("merchant_name"),
            "merchant_vpa": text("merchant_vpa"),
            "category": F.lower(text("category")),
            "city": text("city"),
            "onboarded_date": date("onboarded_date"),
        },
        fixes=[],
        errors=[
            (missing("merchant_id"), "missing_merchant_id"),
            (missing("merchant_vpa"), "missing_merchant_vpa"),
            (date("onboarded_date").isNull(), "invalid_onboarded_date"),
        ],
    )


def banks() -> Rules:
    return Rules(
        typed={"bank_code": text("bank_code"), "bank_name": text("bank_name")},
        fixes=[],
        errors=[(missing("bank_code"), "missing_bank_code")],
    )


# Built lazily (as functions) because Spark columns need a running session.
PARTITIONED_RULES = {
    "app_transactions": app_transactions,
    "bank_debits": bank_debits,
    "settlements": settlements,
}
# Master tables with the business key used to remove duplicate records.
MASTER_RULES = {
    "users": (users, "user_id"),
    "merchants": (merchants, "merchant_id"),
    "banks": (banks, "bank_code"),
}
