"""Tests for the Airflow DAG. They need Airflow, so they run inside the Airflow
container:  docker compose exec airflow python -m pytest tests/test_dag.py -v
"""

from pathlib import Path

import pytest

# The repository's own airflow/ folder also looks like a package named "airflow",
# so check for a module only the real Airflow has.
pytest.importorskip("airflow.sdk", reason="Airflow is installed only in the Airflow container")

DAG_FOLDER = Path(__file__).resolve().parents[1] / "airflow" / "dags"


@pytest.fixture(scope="module")
def dag():
    from airflow.dag_processing.dagbag import DagBag

    # Example DAGs are off through AIRFLOW__CORE__LOAD_EXAMPLES in compose.yaml.
    bag = DagBag(dag_folder=str(DAG_FOLDER))
    assert bag.import_errors == {}
    return bag.get_dag("upi_recon_daily")


def test_steps_run_in_order(dag):
    order = ["land_files", "bronze", "silver", "quality_gate", "gold", "evaluate"]
    assert [t.task_id for t in dag.topological_sort()] == order
    for first, second in zip(order, order[1:]):
        assert dag.get_task(second).upstream_task_ids == {first}


def test_runs_one_day_at_a_time(dag):
    assert dag.max_active_runs == 1
    assert dag.catchup is True
    assert dag.start_date.date().isoformat() == "2026-12-01"
    assert dag.end_date.date().isoformat() == "2026-12-08"


def test_quality_gate_is_not_retried(dag):
    assert dag.get_task("quality_gate").retries == 0
    assert dag.get_task("gold").retries == 1


def test_commands_use_the_run_date(dag):
    assert "--date {{ ds }}" in dag.get_task("land_files").bash_command
    assert "--through-date {{ macros.ds_add(ds, -1) }}" in dag.get_task("evaluate").bash_command
