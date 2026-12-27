"""Tests for reproducibility, output schemas, and anomaly ground truth."""

from collections import Counter

import numpy as np
import pandas as pd

from src.generator.anomalies import inject_anomalies
from src.generator.config import GeneratorConfig
from src.generator.entities import generate_entities
from src.generator.main import run
from src.generator.transactions import APP_COLUMNS, BANK_COLUMNS, SETTLEMENT_COLUMNS
from src.generator.transactions import generate_transactions


def _generate(output_dir, seed=314):
    config = GeneratorConfig(
        start_date=pd.Timestamp("2026-12-01").date(),
        num_days=2,
        txns_per_day=1_000,
        seed=seed,
        output_dir=output_dir,
    )
    run(config)


def _files(root):
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in root.rglob("*.csv")
    }


def test_same_seed_writes_identical_files(tmp_path):
    first = tmp_path / "first"
    second = tmp_path / "second"
    _generate(first)
    _generate(second)
    assert _files(first) == _files(second)


def test_all_source_files_have_expected_columns(tmp_path):
    _generate(tmp_path / "data")
    expected = {
        "app_transactions": list(APP_COLUMNS),
        "bank_debits": list(BANK_COLUMNS),
        "settlements": list(SETTLEMENT_COLUMNS),
    }
    for source, columns in expected.items():
        files = list((tmp_path / "data" / "raw" / source).rglob("*.csv"))
        assert files
        assert all(list(pd.read_csv(path, nrows=0).columns) == columns for path in files)


def test_ground_truth_rrns_exist_in_a_raw_source(tmp_path):
    root = tmp_path / "data"
    _generate(root)
    truth = pd.read_csv(root / "ground_truth" / "anomalies.csv")
    raw_rrns = set()
    for source in ("app_transactions", "bank_debits", "settlements"):
        for path in (root / "raw" / source).rglob("*.csv"):
            raw_rrns.update(pd.read_csv(path, dtype={"rrn": str})["rrn"].dropna())
    assert set(truth["rrn"].astype(str)) <= raw_rrns


def test_summary_counts_match_ground_truth(tmp_path):
    root = tmp_path / "data"
    counts = run(
        GeneratorConfig(
            num_days=2,
            txns_per_day=1_000,
            seed=314,
            output_dir=root,
        )
    )
    truth = pd.read_csv(root / "ground_truth" / "anomalies.csv")
    assert counts == Counter(truth["anomaly_type"])


def test_one_day_generation_and_refund_timestamps(tmp_path):
    root = tmp_path / "one_day"
    config = GeneratorConfig(
        num_days=1,
        txns_per_day=1_000,
        seed=72,
        output_dir=root,
    )
    run(config)

    app_files = list((root / "raw" / "app_transactions").rglob("*.csv"))
    assert app_files
    app = pd.concat([pd.read_csv(path) for path in app_files], ignore_index=True)
    originals = (
        app.loc[app["txn_type"].ne("REFUND")]
        .drop_duplicates("rrn")
        .set_index("rrn")["txn_timestamp"]
    )
    refunds = app.loc[app["txn_type"].eq("REFUND")]
    assert not refunds.empty
    for refund in refunds.itertuples():
        original_time = pd.Timestamp(originals[refund.original_rrn])
        refund_time = pd.Timestamp(refund.txn_timestamp)
        assert refund_time > original_time
        assert (refund_time.date() - original_time.date()).days in (0, 1)


def test_clean_successful_p2m_amounts_match_sources():
    config = GeneratorConfig(num_days=2, txns_per_day=1_000, seed=51)
    rng = np.random.default_rng(config.seed)
    users, merchants, _ = generate_entities(config, rng)
    app, bank, settlements = generate_transactions(config, users, merchants, rng)
    app, bank, settlements, truth = inject_anomalies(
        app, bank, settlements, users, config, rng
    )
    anomalous_rrns = set(truth["rrn"].astype(str))
    clean = app.loc[
        app["txn_type"].eq("P2M")
        & app["status"].eq("SUCCESS")
        & ~app["rrn"].astype(str).isin(anomalous_rrns)
    ]
    bank_amounts = bank.set_index("rrn")["debit_amount"]
    settlement_amounts = settlements.set_index("rrn")["gross_amount"]
    assert not clean.empty
    for row in clean.itertuples():
        assert row.rrn in bank_amounts.index
        assert row.rrn in settlement_amounts.index
        assert row.amount == bank_amounts[row.rrn] == settlement_amounts[row.rrn]
