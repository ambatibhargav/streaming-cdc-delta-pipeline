"""Airflow DAG example: orchestrate the CDC pipeline from Airflow.

TEMPLATE -- not executed in this repo's tests or CI (Airflow is not a
dependency here).  It shows the pattern used when Airflow is the
orchestrator and Databricks does the compute:

    generate/land events -> trigger Databricks job -> quality gate -> notify

Key ideas worth talking about in an interview:
* Airflow orchestrates, Spark/Databricks computes.  No data processing in
  the DAG file itself.
* The Databricks job is idempotent (dedup + version-guarded MERGE +
  checkpoint), so Airflow retries are safe -- a retry replays, it does not
  double-apply.
* ``catchup=False`` + an availableNow trigger means a missed schedule is
  healed by the next run draining everything available, rather than by
  replaying every missed interval.
* Connection details come from Airflow Connections / environment, never
  from code.  No secrets in this file.

Requires (in a real Airflow environment): apache-airflow and
apache-airflow-providers-databricks.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.databricks.operators.databricks import (
    DatabricksRunNowOperator,
)

# Job id of the Databricks job defined in config/databricks_job.yaml.
# In production this comes from an Airflow Variable / environment config.
DATABRICKS_JOB_ID = "{{ var.value.cdc_databricks_job_id }}"


def check_reconciliation(**context) -> None:
    """Quality gate placeholder.

    In production this queries the reconciliation output written by the
    Databricks quality task (source entities vs silver active+tombstoned)
    and raises -- failing the DAG run and alerting -- if they disagree.
    Failing loudly beats publishing quietly-wrong data.
    """
    # e.g. read a Delta/warehouse table via a hook and assert reconciled.
    print("Reconciliation gate: see notebooks/databricks_streaming_cdc.py "
          "(mode=quality) for the checks this asserts on.")


with DAG(
    dag_id="streaming_cdc_delta_pipeline",
    description="CDC bronze -> silver Delta MERGE, orchestrated by Airflow",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 12, 18),
    catchup=False,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        # Safe because the downstream MERGE is idempotent (see docstring).
    },
    tags=["cdc", "delta-lake", "databricks", "synthetic-data"],
) as dag:
    run_cdc_merge = DatabricksRunNowOperator(
        task_id="run_cdc_merge",
        databricks_conn_id="databricks_default",  # Airflow Connection, no secrets here
        job_id=DATABRICKS_JOB_ID,
    )

    reconciliation_gate = PythonOperator(
        task_id="reconciliation_gate",
        python_callable=check_reconciliation,
    )

    run_cdc_merge >> reconciliation_gate
