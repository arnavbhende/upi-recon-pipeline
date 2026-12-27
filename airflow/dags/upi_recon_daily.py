"""
### UPI reconciliation: daily pipeline

One run per day of data. Each run:

1. **land_files**: copies that day's files from `data/source/` into `data/raw/`,
   the way upstream systems would deliver them
2. **bronze**: loads only the new files into Parquet
3. **silver**: types, repairs and quarantines the new day
4. **quality_gate**: stops the run if too much of the day was quarantined
5. **gold**: runs the 11 reconciliation and fraud checks
6. **evaluate**: scores the checks against the answer key, up to the previous
   day (today's settlements only arrive tomorrow)

Every step is a CLI command of this project, so each Spark job runs in its own
process and frees its memory when it ends. Runs happen one at a time
(`max_active_runs=1`), because each day builds on the previous one.

The data is synthetic. The schedule covers the generated days, 1 to 8 December
2026, so Airflow backfills them one by one when the DAG is switched on.
"""

import os
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag
from airflow.timetables.trigger import CronTriggerTimetable

PROJECT_DIR = os.environ.get("PROJECT_DIR", "/opt/project")
SOURCE_DIR = "data/source"

# Every day at midnight UTC; the logical date ({{ ds }}) is the day being processed.
DAILY = CronTriggerTimetable("0 0 * * *", timezone="UTC")


def step(task_id: str, command: str, **kwargs) -> BashOperator:
    """One pipeline step: a project CLI command run from the repository root."""
    return BashOperator(task_id=task_id, bash_command=command, cwd=PROJECT_DIR, **kwargs)


@dag(
    dag_id="upi_recon_daily",
    schedule=DAILY,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 12, 8, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["upi", "reconciliation", "pyspark"],
    doc_md=__doc__,
)
def upi_recon_daily():
    land = step(
        "land_files",
        f"python -m src.pipeline.land --date {{{{ ds }}}} --source-dir {SOURCE_DIR}/raw --raw-dir data/raw",
    )
    bronze = step("bronze", "python -m src.pipeline.bronze")
    silver = step("silver", "python -m src.pipeline.silver")
    # A failed gate means bad input, not a flaky machine: retrying will not help.
    gate = step("quality_gate", "python -m src.pipeline.quality_gate --date {{ ds }}", retries=0)
    gold = step("gold", "python -m src.pipeline.gold")
    evaluate = step(
        "evaluate",
        f"python -m src.pipeline.evaluate --ground-truth {SOURCE_DIR}/ground_truth/anomalies.csv "
        "--through-date {{ macros.ds_add(ds, -1) }}",
    )

    land >> bronze >> silver >> gate >> gold >> evaluate


upi_recon_daily()
