"""Reconciliation checks and fraud rules, written as Spark SQL.

Every check is one SQL query over these views (created in gold.py):
    app            silver app transactions, plus txn_date
    bank           silver bank debits
    settlements    silver settlements
    users          silver users (master)
    merchants      silver merchants (master)
    app_known      every rrn the app knows, including quarantined app rows

Every query returns the same columns, so the results can be stacked:
    rrn, txn_date, amount, payer_vpa, payee_vpa, merchant_id,
    amount_at_risk, details

amount_at_risk is the money involved:
- for reconciliation: the leakage (money paid, owed or missing)
- for fraud rules: the exposure (the suspicious payment's amount)
"""

from dataclasses import dataclass

# Thresholds, in one place so they are easy to explain and tune.
VELOCITY_MIN_PAYMENTS = 15        # payments by one user ...
VELOCITY_WINDOW_SECONDS = 600     # ... within 10 minutes
HIGH_AMOUNT_MULTIPLE = 10         # payment > 10x the user's average ...
HIGH_AMOUNT_PERCENTILE = 0.99     # ... AND in the top 1% for its category
ODD_HOURS_FROM, ODD_HOURS_TO = 1, 4   # 01:00-04:59
ODD_HOURS_MIN_AMOUNT = 25_000     # "large" payment
NEW_ACCOUNT_MAX_AGE_DAYS = 45
MULE_MIN_NEW_SENDERS = 20         # distinct new accounts paying one VPA in a day

MONEY = "DECIMAL(14,2)"


@dataclass(frozen=True)
class Check:
    anomaly_type: str
    category: str  # RECON or FRAUD
    description: str
    sql: str


RECON_CHECKS = [
    Check(
        "DEBITED_BUT_FAILED", "RECON",
        "The app says the payment failed, but the bank took the money.",
        f"""
        SELECT a.rrn, a.txn_date, a.amount, a.payer_vpa, a.payee_vpa, a.merchant_id,
               CAST(b.debit_amount AS {MONEY}) AS amount_at_risk,
               concat('App status FAILED, but the bank debited INR ', CAST(b.debit_amount AS STRING)) AS details
        FROM app a
        JOIN bank b ON a.rrn = b.rrn
        WHERE a.status = 'FAILED' AND b.debit_status = 'DEBITED'
        """,
    ),
    Check(
        "MISSING_SETTLEMENT", "RECON",
        "A successful, debited merchant payment was never settled to the merchant.",
        # Payments settle the next day (T+1), so only check payments whose
        # settlement file should already have arrived.
        f"""
        WITH cutoff AS (SELECT max(settlement_date) AS last_settlement_date FROM settlements)
        SELECT a.rrn, a.txn_date, a.amount, a.payer_vpa, a.payee_vpa, a.merchant_id,
               CAST(a.amount AS {MONEY}) AS amount_at_risk,
               'Successful, debited P2M payment has no settlement record' AS details
        FROM app a
        JOIN bank b ON a.rrn = b.rrn AND b.debit_status = 'DEBITED'
        CROSS JOIN cutoff c
        LEFT ANTI JOIN settlements s ON a.rrn = s.rrn
        WHERE a.txn_type = 'P2M'
          AND a.status = 'SUCCESS'
          AND date_add(a.txn_date, 1) <= c.last_settlement_date
        """,
    ),
    Check(
        "AMOUNT_MISMATCH", "RECON",
        "The settled amount differs from the payment amount.",
        # Refunds are settled as deductions, so a refund of 500 settles as -500.
        f"""
        WITH expected AS (
            SELECT a.*, s.gross_amount,
                   CASE WHEN a.txn_type = 'REFUND' THEN -a.amount ELSE a.amount END AS expected_gross
            FROM app a
            JOIN settlements s ON a.rrn = s.rrn
            WHERE a.txn_type IN ('P2M', 'REFUND')
        )
        SELECT rrn, txn_date, amount, payer_vpa, payee_vpa, merchant_id,
               CAST(abs(gross_amount - expected_gross) AS {MONEY}) AS amount_at_risk,
               concat('Expected settlement INR ', CAST(expected_gross AS STRING),
                      ', settled INR ', CAST(gross_amount AS STRING)) AS details
        FROM expected
        WHERE gross_amount <> expected_gross
        """,
    ),
    Check(
        "DUPLICATE_APP_TXN", "RECON",
        "The app sent the same transaction record more than once.",
        # Silver collapsed the copies and kept the count in _duplicate_count.
        f"""
        SELECT rrn, txn_date, amount, payer_vpa, payee_vpa, merchant_id,
               CAST(0 AS {MONEY}) AS amount_at_risk,
               concat('Record received ', CAST(_duplicate_count AS STRING), ' times') AS details
        FROM app
        WHERE _duplicate_count > 1
        """,
    ),
    Check(
        "DUPLICATE_SETTLEMENT", "RECON",
        "The same payment was settled to the merchant more than once.",
        f"""
        WITH repeated AS (
            SELECT rrn, count(*) AS times, max(abs(gross_amount)) AS gross,
                   min(settlement_date) AS first_settlement_date
            FROM settlements
            GROUP BY rrn
            HAVING count(*) > 1
        )
        SELECT r.rrn, coalesce(a.txn_date, date_sub(r.first_settlement_date, 1)) AS txn_date,
               a.amount, a.payer_vpa, a.payee_vpa, a.merchant_id,
               CAST((r.times - 1) * r.gross AS {MONEY}) AS amount_at_risk,
               concat('Settled ', CAST(r.times AS STRING), ' times') AS details
        FROM repeated r
        LEFT JOIN app a ON r.rrn = a.rrn
        """,
    ),
    Check(
        "DUPLICATE_REFUND", "RECON",
        "The same payment was refunded more than once.",
        # Every refund in the group is reported; the at-risk amount is split
        # so that the total equals the extra refunds paid out.
        f"""
        WITH refunds AS (
            SELECT *, count(*) OVER (PARTITION BY original_rrn) AS refunds_for_payment
            FROM app
            WHERE txn_type = 'REFUND'
        )
        SELECT rrn, txn_date, amount, payer_vpa, payee_vpa, merchant_id,
               CAST(amount * (refunds_for_payment - 1) / refunds_for_payment AS {MONEY}) AS amount_at_risk,
               concat('One of ', CAST(refunds_for_payment AS STRING), ' refunds for payment ', original_rrn) AS details
        FROM refunds
        WHERE refunds_for_payment > 1
        """,
    ),
    Check(
        "ORPHAN_BANK_DEBIT", "RECON",
        "The bank took money for a payment the app has no record of.",
        # app_known includes quarantined app rows: a bad app record still
        # proves the app knew about the payment, so it is not an orphan.
        f"""
        SELECT b.rrn, to_date(b.debit_timestamp) AS txn_date, b.debit_amount AS amount,
               b.payer_vpa, CAST(NULL AS STRING) AS payee_vpa, CAST(NULL AS STRING) AS merchant_id,
               CAST(b.debit_amount AS {MONEY}) AS amount_at_risk,
               'Bank debit with no matching app transaction' AS details
        FROM bank b
        LEFT ANTI JOIN app_known k ON b.rrn = k.rrn
        WHERE b.debit_status = 'DEBITED'
        """,
    ),
]

FRAUD_CHECKS = [
    Check(
        "VELOCITY", "FRAUD",
        f"One user made {VELOCITY_MIN_PAYMENTS}+ payments within {VELOCITY_WINDOW_SECONDS // 60} minutes.",
        # Step 1: for each payment, count the user's payments in the 10 minutes
        #         up to it (a sliding RANGE window over seconds).
        # Step 2: a payment is part of a burst if any window that ends within
        #         the next 10 minutes reached the threshold.
        f"""
        WITH timed AS (
            SELECT *, unix_seconds(txn_timestamp) AS ts FROM app
        ),
        counted AS (
            SELECT *, count(*) OVER (
                PARTITION BY payer_vpa ORDER BY ts
                RANGE BETWEEN {VELOCITY_WINDOW_SECONDS} PRECEDING AND CURRENT ROW
            ) AS payments_last_10_min
            FROM timed
        ),
        bursts AS (
            SELECT *, max(payments_last_10_min) OVER (
                PARTITION BY payer_vpa ORDER BY ts
                RANGE BETWEEN CURRENT ROW AND {VELOCITY_WINDOW_SECONDS} FOLLOWING
            ) AS burst_size
            FROM counted
        )
        SELECT rrn, txn_date, amount, payer_vpa, payee_vpa, merchant_id,
               CAST(amount AS {MONEY}) AS amount_at_risk,
               concat('Part of a burst of ', CAST(burst_size AS STRING), ' payments within 10 minutes') AS details
        FROM bursts
        WHERE burst_size >= {VELOCITY_MIN_PAYMENTS}
        """,
    ),
    Check(
        "HIGH_AMOUNT", "FRAUD",
        "A payment far above the user's normal spend and unusual for its category.",
        # Big payments are normal for travel or electronics, so the amount
        # must ALSO be in the top 1% for its merchant category (P2P counts as
        # its own category). Checking only "10x the user's average" flagged
        # thousands of normal flight and phone purchases.
        f"""
        WITH payments AS (
            SELECT a.*, u.avg_txn_amount, coalesce(m.category, 'p2p') AS category
            FROM app a
            JOIN users u ON a.payer_vpa = u.vpa
            LEFT JOIN merchants m ON a.merchant_id = m.merchant_id
            WHERE a.status = 'SUCCESS' AND a.txn_type IN ('P2M', 'P2P')
        ),
        category_limits AS (
            SELECT category, percentile(amount, {HIGH_AMOUNT_PERCENTILE}) AS top_1_percent
            FROM payments
            GROUP BY category
        )
        SELECT p.rrn, p.txn_date, p.amount, p.payer_vpa, p.payee_vpa, p.merchant_id,
               CAST(p.amount AS {MONEY}) AS amount_at_risk,
               concat('INR ', CAST(p.amount AS STRING), ' is ',
                      CAST(round(p.amount / p.avg_txn_amount, 1) AS STRING),
                      'x the user average and above the ', p.category, ' top-1% limit') AS details
        FROM payments p
        JOIN category_limits c ON p.category = c.category
        WHERE p.amount > {HIGH_AMOUNT_MULTIPLE} * p.avg_txn_amount
          AND p.amount > c.top_1_percent
        """,
    ),
    Check(
        "ODD_HOURS", "FRAUD",
        "A large payment in the middle of the night by a user who is normally active by day.",
        f"""
        SELECT a.rrn, a.txn_date, a.amount, a.payer_vpa, a.payee_vpa, a.merchant_id,
               CAST(a.amount AS {MONEY}) AS amount_at_risk,
               concat('INR ', CAST(a.amount AS STRING), ' at ', date_format(a.txn_timestamp, 'HH:mm'),
                      ' by a day-active user') AS details
        FROM app a
        JOIN users u ON a.payer_vpa = u.vpa
        WHERE a.status = 'SUCCESS'
          AND a.txn_type IN ('P2M', 'P2P')
          AND hour(a.txn_timestamp) BETWEEN {ODD_HOURS_FROM} AND {ODD_HOURS_TO}
          AND u.usual_active_hours = 'day'
          AND a.amount >= {ODD_HOURS_MIN_AMOUNT}
        """,
    ),
    Check(
        "MULE_ACCOUNT", "FRAUD",
        f"{MULE_MIN_NEW_SENDERS}+ brand-new accounts sent money to the same person on one day.",
        # A "money mule" collects funds from many freshly created accounts.
        f"""
        WITH new_account_transfers AS (
            SELECT a.*
            FROM app a
            JOIN users u ON a.payer_vpa = u.vpa
            WHERE a.txn_type = 'P2P'
              AND a.status = 'SUCCESS'
              AND datediff(a.txn_date, u.signup_date) <= {NEW_ACCOUNT_MAX_AGE_DAYS}
        ),
        collectors AS (
            SELECT payee_vpa, txn_date, count(DISTINCT payer_vpa) AS new_senders
            FROM new_account_transfers
            GROUP BY payee_vpa, txn_date
            HAVING count(DISTINCT payer_vpa) >= {MULE_MIN_NEW_SENDERS}
        )
        SELECT t.rrn, t.txn_date, t.amount, t.payer_vpa, t.payee_vpa, t.merchant_id,
               CAST(t.amount AS {MONEY}) AS amount_at_risk,
               concat(CAST(c.new_senders AS STRING), ' new accounts paid ', t.payee_vpa, ' on this day') AS details
        FROM new_account_transfers t
        JOIN collectors c ON t.payee_vpa = c.payee_vpa AND t.txn_date = c.txn_date
        """,
    ),
]

ALL_CHECKS = RECON_CHECKS + FRAUD_CHECKS


DAILY_SUMMARY_SQL = """
WITH volume AS (
    SELECT txn_date,
           count(*) AS transactions,
           count_if(status = 'SUCCESS') AS successful_transactions,
           sum(CASE WHEN status = 'SUCCESS' THEN amount ELSE 0 END) AS successful_amount
    FROM app
    GROUP BY txn_date
),
flags AS (
    SELECT txn_date,
           count_if(anomaly_category = 'RECON') AS recon_exceptions,
           count_if(anomaly_category = 'FRAUD') AS fraud_alerts,
           sum(CASE WHEN anomaly_category = 'RECON' THEN amount_at_risk ELSE 0 END) AS leakage_amount,
           sum(CASE WHEN anomaly_category = 'FRAUD' THEN amount_at_risk ELSE 0 END) AS fraud_exposure
    FROM exceptions
    GROUP BY txn_date
),
quality AS (
    SELECT CAST(date AS DATE) AS txn_date, count(*) AS quarantined_rows
    FROM quarantine_rows
    GROUP BY date
)
SELECT v.txn_date, v.transactions, v.successful_transactions, v.successful_amount,
       coalesce(f.recon_exceptions, 0) AS recon_exceptions,
       coalesce(f.fraud_alerts, 0) AS fraud_alerts,
       coalesce(f.leakage_amount, 0) AS leakage_amount,
       coalesce(f.fraud_exposure, 0) AS fraud_exposure,
       coalesce(q.quarantined_rows, 0) AS quarantined_rows
FROM volume v
LEFT JOIN flags f ON v.txn_date = f.txn_date
LEFT JOIN quality q ON v.txn_date = q.txn_date
ORDER BY v.txn_date
"""
