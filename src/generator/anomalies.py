"""Inject seeded reconciliation, fraud, and data-quality anomalies."""

from datetime import datetime, time, timedelta

import numpy as np
import pandas as pd

from src.generator.config import GeneratorConfig
from src.generator.transactions import TZ, new_rrn, new_uuid

TRUTH_COLUMNS = (
    "rrn",
    "anomaly_category",
    "anomaly_type",
    "source_affected",
    "injected_date",
    "details",
)


def inject_anomalies(
    app: pd.DataFrame,
    bank: pd.DataFrame,
    settlements: pd.DataFrame,
    users: pd.DataFrame,
    config: GeneratorConfig,
    rng: np.random.Generator,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Mutate clean source feeds and return one truth record per affected RRN/type."""
    app = app.copy()
    bank = bank.copy()
    settlements = settlements.copy()
    truth: list[dict] = []
    affected: set[str] = set()

    def mark(rrn: str, category: str, anomaly: str, source: str, day: str, details: str) -> None:
        truth.append(
            {
                "rrn": rrn,
                "anomaly_category": category,
                "anomaly_type": anomaly,
                "source_affected": source,
                "injected_date": day,
                "details": details,
            }
        )
        affected.add(rrn)

    app, bank, settlements = _inject_reconciliation(
        app, bank, settlements, users, config, rng, mark, affected
    )
    app, bank, settlements = _inject_fraud_patterns(
        app, bank, settlements, users, config, rng, mark, affected
    )
    app = _inject_quality(app, "app", config.rate_data_quality, rng, mark)
    bank = _inject_quality(bank, "bank", config.rate_data_quality, rng, mark)
    return app, bank, settlements, pd.DataFrame(truth, columns=TRUTH_COLUMNS)


def _choose_indices(frame, mask, rate, affected, rng):
    """Select unique eligible rows while avoiding already injected anomalies."""
    candidates = frame.index[mask & ~frame["rrn"].isin(affected)].to_numpy()
    amount = _count(rate, len(candidates))
    return rng.choice(candidates, size=amount, replace=False).tolist() if amount else []


def _count(rate, eligible):
    """Convert a fraction to an eligible row count, keeping nonzero rates active."""
    return min(eligible, max(1, int(round(rate * eligible)))) if rate and eligible else 0


def _inject_reconciliation(app, bank, settlements, users, config, rng, mark, affected):
    """Apply the seven cross-source reconciliation anomalies."""
    app, bank, settlements = _inject_failed_and_missing(
        app, bank, settlements, config, rng, mark, affected
    )
    app, settlements = _inject_amount_and_duplicates(
        app, settlements, config, rng, mark, affected
    )
    app, bank, settlements = _inject_refund_duplicates_and_orphans(
        app, bank, settlements, users, config, rng, mark, affected
    )
    return app, bank, settlements


def _inject_failed_and_missing(app, bank, settlements, config, rng, mark, affected):
    """Inject conflicting bank status and absent settlement rows."""
    bank_rrn_index = dict(zip(bank["rrn"], bank.index))
    for index in _choose_indices(
        app, app["status"].eq("FAILED"), config.rate_debited_but_failed, affected, rng
    ):
        rrn = str(app.at[index, "rrn"])
        bank.at[bank_rrn_index[rrn], "debit_status"] = "DEBITED"
        mark(rrn, "RECON", "DEBITED_BUT_FAILED", "app_transactions,bank_debits",
             app.at[index, "_partition_date"], "App failed while the bank reports a debit.")

    debit_rrns = set(bank.loc[bank["debit_status"].eq("DEBITED"), "rrn"])
    settlement_rrns = set(settlements["rrn"])
    eligible = (
        app["txn_type"].eq("P2M")
        & app["status"].eq("SUCCESS")
        & app["rrn"].isin(debit_rrns & settlement_rrns)
    )
    indices = _choose_indices(
        app, eligible, config.rate_missing_settlement, affected, rng
    )
    missing_rrns = set()
    for index in indices:
        rrn = str(app.at[index, "rrn"])
        missing_rrns.add(rrn)
        mark(rrn, "RECON", "MISSING_SETTLEMENT", "settlements",
             app.at[index, "_partition_date"], "Successful debited P2M has no settlement row.")
    if missing_rrns:
        settlements = settlements.loc[~settlements["rrn"].isin(missing_rrns)].copy()
    return app, bank, settlements


def _inject_amount_and_duplicates(app, settlements, config, rng, mark, affected):
    """Create amount discrepancies and duplicate app/settlement rows."""
    settlement_index = {
        rrn: indices.tolist() for rrn, indices in settlements.groupby("rrn").groups.items()
    }
    eligible = app["txn_type"].eq("P2M") & app["status"].eq("SUCCESS")
    for index in _choose_indices(
        app, eligible, config.rate_amount_mismatch, affected, rng
    ):
        rrn = str(app.at[index, "rrn"])
        matching = settlement_index.get(rrn, [])
        if not matching:
            continue
        settlement_row = matching[0]
        delta = round(float(rng.uniform(1, 50)), 2)
        gross = round(float(settlements.at[settlement_row, "gross_amount"]) + delta, 2)
        fee = float(settlements.at[settlement_row, "fee"])
        settlements.at[settlement_row, "gross_amount"] = gross
        settlements.at[settlement_row, "net_amount"] = round(gross - fee, 2)
        mark(rrn, "RECON", "AMOUNT_MISMATCH", "app_transactions,settlements",
             app.at[index, "_partition_date"], f"Settlement gross differs by INR {delta:.2f}.")

    app_indices = _choose_indices(
        app, pd.Series(True, index=app.index), config.rate_duplicate_app_txn, affected, rng
    )
    if app_indices:
        duplicates = app.loc[app_indices].copy()
        for index in app_indices:
            mark(str(app.at[index, "rrn"]), "RECON", "DUPLICATE_APP_TXN",
                 "app_transactions", str(app.at[index, "_partition_date"]),
                 "Exact duplicate app row appended.")
        app = pd.concat([app, duplicates], ignore_index=True)

    settlement_rows = _choose_indices(
        settlements, pd.Series(True, index=settlements.index),
        config.rate_duplicate_settlement, affected, rng,
    )
    if settlement_rows:
        duplicates = settlements.loc[settlement_rows].copy()
        duplicates["settlement_id"] = [new_uuid(rng) for _ in settlement_rows]
        for index in settlement_rows:
            mark(str(settlements.at[index, "rrn"]), "RECON", "DUPLICATE_SETTLEMENT",
                 "settlements", str(settlements.at[index, "_partition_date"]),
                 "The same RRN is settled a second time.")
        settlements = pd.concat([settlements, duplicates], ignore_index=True)
    return app, settlements


def _inject_refund_duplicates_and_orphans(
    app, bank, settlements, users, config, rng, mark, affected
):
    """Add repeated refunds and bank-only debit rows."""
    settlement_index = {
        rrn: indices.tolist() for rrn, indices in settlements.groupby("rrn").groups.items()
    }
    refund_indices = app.index[app["txn_type"].eq("REFUND")].to_numpy()
    refund_count = _count(config.rate_duplicate_refund, len(refund_indices))
    refund_rows = []
    refund_settlement_rows = []
    existing_rrns = set(app["rrn"]) | set(bank["rrn"])
    if refund_count:
        for index in rng.choice(refund_indices, size=refund_count, replace=False):
            original_rrn = str(app.at[index, "original_rrn"])
            refund_rrn = str(app.at[index, "rrn"])
            duplicate = app.loc[index].copy()
            duplicate["rrn"] = _unique_rrn(rng, existing_rrns)
            duplicate["txn_id"] = new_uuid(rng)
            duplicate_rrn = str(duplicate["rrn"])
            existing_rrns.add(duplicate_rrn)
            refund_rows.append(duplicate)
            mark(refund_rrn, "RECON", "DUPLICATE_REFUND", "app_transactions",
                 str(duplicate["_partition_date"]), f"Refund for original RRN {original_rrn} repeated.")
            mark(duplicate_rrn, "RECON", "DUPLICATE_REFUND", "app_transactions",
                 str(duplicate["_partition_date"]), f"Second refund for original RRN {original_rrn}.")
            matching = settlement_index.get(refund_rrn, [])
            if matching:
                settlement = settlements.loc[matching[0]].copy()
                settlement["settlement_id"] = new_uuid(rng)
                settlement["rrn"] = duplicate_rrn
                refund_settlement_rows.append(settlement)
    if refund_rows:
        app = pd.concat([app, pd.DataFrame(refund_rows)], ignore_index=True)
    if refund_settlement_rows:
        settlements = pd.concat(
            [settlements, pd.DataFrame(refund_settlement_rows)], ignore_index=True
        )

    orphan_count = _count(config.rate_orphan_bank_debit, len(bank))
    orphan_rows = []
    for _ in range(orphan_count):
        rrn = _unique_rrn(rng, existing_rrns)
        existing_rrns.add(rrn)
        user = users.iloc[int(rng.integers(0, len(users)))]
        day = config.start_date + timedelta(days=int(rng.integers(0, config.num_days)))
        txn_time = datetime.combine(day, time(12, 0), tzinfo=TZ)
        orphan_rows.append(
            {
                "rrn": rrn,
                "payer_vpa": user["vpa"],
                "bank_code": user["bank_code"],
                "debit_amount": round(float(rng.uniform(100, 5_000)), 2),
                "debit_timestamp": txn_time.isoformat(),
                "debit_status": "DEBITED",
                "_partition_date": day.isoformat(),
            }
        )
        mark(rrn, "RECON", "ORPHAN_BANK_DEBIT", "bank_debits", day.isoformat(),
             "Bank debit has no matching app transaction.")
    if orphan_rows:
        bank = pd.concat([bank, pd.DataFrame(orphan_rows)], ignore_index=True)
    return app, bank, settlements


def _inject_fraud_patterns(app, bank, settlements, users, config, rng, mark, affected):
    """Inject behavioral fraud patterns into otherwise unrelated transactions."""
    bank_index = dict(zip(bank["rrn"], bank.index))
    app, bank = _inject_velocity(
        app, bank, users, config, rng, mark, affected, bank_index
    )
    app, bank = _inject_mule(
        app, bank, users, config, rng, mark, affected, bank_index
    )
    app_index = dict(zip(app["rrn"], app.index))
    settlement_indices = {
        rrn: indices.tolist() for rrn, indices in settlements.groupby("rrn").groups.items()
    }
    app, bank, settlements = _inject_high_amount(
        app, bank, settlements, users, config, rng, mark, affected,
        app_index, bank_index, settlement_indices,
    )
    return _inject_odd_hours(
        app, bank, settlements, users, config, rng, mark, affected,
        app_index, bank_index, settlement_indices,
    )


def _unique_rrn(rng: np.random.Generator, existing: set[str]) -> str:
    """Choose an unused reference number within generated source data."""
    rrn = new_rrn(rng)
    while rrn in existing:
        rrn = new_rrn(rng)
    return rrn


def _sync_amount(
    rrn: str, amount: float, app: pd.DataFrame, bank: pd.DataFrame,
    settlements: pd.DataFrame, app_rrn_index: dict, bank_rrn_index: dict,
    settlement_rrn_indices: dict,
) -> None:
    """Keep normal counterpart amounts aligned when a fraud amount is raised."""
    app.at[app_rrn_index[rrn], "amount"] = amount
    bank.at[bank_rrn_index[rrn], "debit_amount"] = amount
    for index in settlement_rrn_indices.get(rrn, []):
        fee = float(settlements.at[index, "fee"])
        settlements.at[index, "gross_amount"] = amount
        settlements.at[index, "net_amount"] = amount - fee


def _inject_velocity(app, bank, users, config, rng, mark, affected, bank_rrn_index):
    p2p = app["txn_type"].eq("P2P")
    days = app.loc[p2p, "_partition_date"].drop_duplicates().tolist()
    pattern_count = max(1, int(round(len(app) * config.rate_velocity / 20))) if config.rate_velocity else 0
    used = set(affected)
    available = {
        day: app.index[
            p2p & app["_partition_date"].eq(day) & ~app["rrn"].isin(used)
        ].to_numpy()
        for day in days
    }
    for pattern in range(pattern_count):
        day = days[pattern % len(days)] if days else None
        candidates = available.get(day, np.array([], dtype=int))
        size = min(int(rng.integers(15, 26)), len(candidates))
        if size < 2:
            continue
        indices = rng.choice(candidates, size=size, replace=False)
        available[day] = candidates[~np.isin(candidates, indices)]
        user = users.iloc[int(rng.integers(0, len(users)))]
        start = datetime.fromisoformat(f"{day}T12:00:00+05:30")
        for offset, index in enumerate(indices):
            rrn = str(app.at[index, "rrn"])
            stamp = start + timedelta(seconds=int(offset * 600 / size))
            app.at[index, "payer_vpa"] = user["vpa"]
            app.at[index, "_user_id"] = user["user_id"]
            app.at[index, "txn_timestamp"] = stamp.isoformat()
            bank_index = bank_rrn_index.get(rrn)
            if bank_index is not None:
                bank.at[bank_index, "payer_vpa"] = user["vpa"]
                bank.at[bank_index, "debit_timestamp"] = (
                    stamp + timedelta(seconds=int(rng.integers(2, 31)))
                ).isoformat()
            mark(rrn, "FRAUD", "VELOCITY", "app_transactions,bank_debits",
                 str(day), f"Transaction {offset + 1} of a {size}-payment burst.")
            used.add(rrn)
    return app, bank


def _inject_mule(app, bank, users, config, rng, mark, affected, bank_rrn_index):
    p2p = app["txn_type"].eq("P2P") & app["status"].eq("SUCCESS")
    days = app.loc[p2p, "_partition_date"].drop_duplicates().tolist()
    pattern_count = max(1, int(round(len(app) * config.rate_mule_account / 21))) if config.rate_mule_account else 0
    recent = users.loc[
        pd.to_datetime(users["signup_date"]).ge(
            pd.Timestamp(config.start_date - timedelta(days=30))
        )
    ]
    if len(recent) < 21:
        return app, bank
    recipient = str(users.iloc[int(rng.integers(0, len(users)))]["vpa"])
    used = set(affected)
    available = {
        day: app.index[
            p2p & app["_partition_date"].eq(day) & ~app["rrn"].isin(used)
        ].to_numpy()
        for day in days
    }
    for pattern in range(pattern_count):
        day = days[pattern % len(days)] if days else None
        candidates = available.get(day, np.array([], dtype=int))
        size = min(21, len(candidates))
        if size < 21:
            continue
        indices = rng.choice(candidates, size=size, replace=False)
        available[day] = candidates[~np.isin(candidates, indices)]
        senders = recent.sample(n=size, random_state=int(rng.integers(0, 2**31 - 1)))
        for index, (_, sender) in zip(indices, senders.iterrows()):
            rrn = str(app.at[index, "rrn"])
            app.at[index, "payer_vpa"] = sender["vpa"]
            app.at[index, "_user_id"] = sender["user_id"]
            app.at[index, "payee_vpa"] = recipient
            bank_index = bank_rrn_index.get(rrn)
            if bank_index is not None:
                bank.at[bank_index, "payer_vpa"] = sender["vpa"]
            mark(rrn, "FRAUD", "MULE_ACCOUNT", "app_transactions,bank_debits",
                 str(day), "Recent user sent P2P funds to a shared receiving VPA.")
            used.add(rrn)
    return app, bank


def _inject_high_amount(
    app, bank, settlements, users, config, rng, mark, affected,
    app_rrn_index, bank_rrn_index, settlement_rrn_indices,
):
    averages = users.set_index("vpa")["avg_txn_amount"].to_dict()
    candidates = app.index[
        app["status"].eq("SUCCESS")
        & app["txn_type"].isin(["P2M", "P2P"])
        & ~app["rrn"].astype(str).isin(affected)
    ].to_numpy()
    amount = min(int(round(len(candidates) * config.rate_high_amount)), len(candidates))
    if amount:
        for index in rng.choice(candidates, size=amount, replace=False):
            rrn = str(app.at[index, "rrn"])
            average = float(averages[app.at[index, "payer_vpa"]])
            value = round(min(max(float(app.at[index, "amount"]), average * 10.5), 100_000), 2)
            _sync_amount(
                rrn, value, app, bank, settlements, app_rrn_index, bank_rrn_index,
                settlement_rrn_indices,
            )
            mark(rrn, "FRAUD", "HIGH_AMOUNT", "app_transactions,bank_debits,settlements",
                 app.at[index, "_partition_date"], f"Amount INR {value:.2f} exceeds 10x user average.")
    return app, bank, settlements


def _inject_odd_hours(
    app, bank, settlements, users, config, rng, mark, affected,
    app_rrn_index, bank_rrn_index, settlement_rrn_indices,
):
    day_users = set(users.loc[users["usual_active_hours"].eq("day"), "vpa"])
    candidates = app.index[
        app["status"].eq("SUCCESS")
        & app["txn_type"].isin(["P2M", "P2P"])
        & app["payer_vpa"].isin(day_users)
        & ~app["rrn"].astype(str).isin(affected)
    ].to_numpy()
    amount = min(int(round(len(candidates) * config.rate_odd_hours)), len(candidates))
    averages = users.set_index("vpa")["avg_txn_amount"].to_dict()
    if amount:
        for index in rng.choice(candidates, size=amount, replace=False):
            rrn = str(app.at[index, "rrn"])
            day = datetime.fromisoformat(str(app.at[index, "_partition_date"])).date()
            stamp = datetime.combine(
                day, time(int(rng.integers(1, 5)), int(rng.integers(0, 60))), tzinfo=TZ
            )
            app.at[index, "txn_timestamp"] = stamp.isoformat()
            bank_index = bank_rrn_index.get(rrn)
            if bank_index is not None:
                bank.at[bank_index, "debit_timestamp"] = (
                    stamp + timedelta(seconds=int(rng.integers(2, 31)))
                ).isoformat()
            average = float(averages[app.at[index, "payer_vpa"]])
            value = round(min(max(float(app.at[index, "amount"]), 25_000, average * 10.5), 100_000), 2)
            _sync_amount(
                rrn, value, app, bank, settlements, app_rrn_index, bank_rrn_index,
                settlement_rrn_indices,
            )
            mark(rrn, "FRAUD", "ODD_HOURS", "app_transactions,bank_debits",
                 str(day), f"Large payment at {stamp.strftime('%H:%M')} by a day-active user.")
            if value > average * 10:
                mark(rrn, "FRAUD", "HIGH_AMOUNT", "app_transactions,bank_debits,settlements",
                     str(day), f"Amount INR {value:.2f} exceeds 10x user average.")
    return app, bank, settlements


def _inject_quality(frame, source, rate, rng, mark):
    if frame.empty or not rate:
        return frame
    count = min(len(frame), max(1, int(round(len(frame) * rate))))
    candidates = rng.choice(frame.index.to_numpy(), size=count, replace=False)
    issues = (
        ["null payer", "null amount", "negative amount", "wrong-case status",
         "malformed timestamp", "currency-prefixed amount"]
        if source == "app"
        else ["null payer", "null amount", "negative amount", "wrong-case status",
              "malformed timestamp", "currency-prefixed amount"]
    )
    amount_column = "amount" if source == "app" else "debit_amount"
    frame[amount_column] = frame[amount_column].astype(object)
    status_column = "status" if source == "app" else "debit_status"
    timestamp_column = "txn_timestamp" if source == "app" else "debit_timestamp"
    source_name = "app_transactions" if source == "app" else "bank_debits"
    for position, index in enumerate(candidates):
        issue = issues[position % len(issues)]
        rrn = str(frame.at[index, "rrn"])
        day = str(frame.at[index, "_partition_date"])
        if issue == "null payer":
            frame.at[index, "payer_vpa"] = None
        elif issue == "null amount":
            frame.at[index, amount_column] = np.nan
        elif issue == "negative amount":
            frame.at[index, amount_column] = -abs(float(frame.at[index, amount_column]))
        elif issue == "wrong-case status":
            frame.at[index, status_column] = " success "
        elif issue == "malformed timestamp":
            frame.at[index, timestamp_column] = "not-a-valid-timestamp"
        else:
            frame.at[index, amount_column] = f"Rs. {float(frame.at[index, amount_column]):.2f}"
        mark(rrn, "DQ", f"{source.upper()}_{issue.upper().replace(' ', '_')}",
             source_name, day, f"Injected {issue} in {source_name}.")
    return frame
