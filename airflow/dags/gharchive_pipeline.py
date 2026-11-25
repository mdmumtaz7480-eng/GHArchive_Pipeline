"""GH Archive batch pipeline: one DAG run = one day of hourly files.

ingest -> to_parquet -> load_duckdb -> dbt_run -> dbt_test -> export_marts

* Each Python task loops over the day's hours. (Dynamic task mapping per hour was tried
  first but `airflow dags backfill` deadlocks on mapped tasks in Airflow 2.10.)
* Loading is serial anyway, because DuckDB allows a single writer at a time.
* max_active_runs=1 so two days never write to DuckDB concurrently.
* Which hours are loaded is controlled by the Airflow Variable `gharchive_hours`
  ("0-23", "0-2" or "0,6,12"). Default: all 24.
* Every step is idempotent, so retries and re-runs/backfills never duplicate data.
"""
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context

DBT = (
    "/opt/dbt-venv/bin/dbt {cmd} "
    "--project-dir /opt/airflow/dbt_project --profiles-dir /opt/airflow/dbt_project"
)


def parse_hours(spec: str) -> list[int]:
    """'0-23' -> [0..23]; '0,6,12' -> [0, 6, 12]; '0-2,12' also works."""
    hours = set()
    for part in str(spec).split(","):
        part = part.strip()
        if "-" in part:
            lo, hi = part.split("-")
            hours.update(range(int(lo), int(hi) + 1))
        elif part:
            hours.add(int(part))
    bad = [h for h in hours if not 0 <= h <= 23]
    if bad:
        raise ValueError(f"hours must be 0-23, got {bad}")
    return sorted(hours)


@dag(
    dag_id="gharchive_pipeline",
    description="GH Archive hourly files -> MinIO raw -> Parquet -> DuckDB -> dbt",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,                 # history is loaded explicitly with `make run` (backfill)
    is_paused_upon_creation=True,  # nothing runs until someone unpauses or backfills
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["gharchive"],
)
def gharchive_pipeline():
    def hours() -> list[int]:
        return parse_hours(Variable.get("gharchive_hours", default_var="0-23"))

    @task
    def ingest() -> int:
        """Steps 1+2: download each hourly file and upload it untouched to MinIO raw/."""
        from ingestion.ingest import ingest_hour
        ds = get_current_context()["ds"]
        return len([ingest_hour(ds, h) for h in hours()])

    @task
    def to_parquet() -> int:
        """Step 3: convert each raw hour to cleaned Parquet in MinIO processed/."""
        from processing.to_parquet import process_hour
        ds = get_current_context()["ds"]
        return len([process_hour(ds, h) for h in hours()])

    @task
    def load_duckdb() -> int:
        """Step 4: load the day's Parquet files into raw.events (serial: single DuckDB writer)."""
        from processing.load_duckdb import load_hour
        ds = get_current_context()["ds"]
        return sum(load_hour(ds, h) for h in hours())

    dbt_run = BashOperator(task_id="dbt_run", bash_command=DBT.format(cmd="run"))
    dbt_test = BashOperator(task_id="dbt_test", bash_command=DBT.format(cmd="test"))

    @task
    def export_marts() -> dict:
        """Step 7: publish the marts to the Postgres serving layer that Metabase reads."""
        from processing.export_marts import export
        return export()

    ingest() >> to_parquet() >> load_duckdb() >> dbt_run >> dbt_test >> export_marts()


gharchive_pipeline()
