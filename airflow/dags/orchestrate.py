"""Pipeline quotidien : ingestion Databricks, puis transformations et tests dbt.

Un test dbt en échec arrête la chaîne : les couches suivantes ne sont pas mises à jour.
"""

import os
import time
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

DBT_DIR = "/opt/airflow/walmart_project"


def dbt_task(task_id: str, command: str) -> BashOperator:
    # --warn-error-options : une sélection vide fait échouer la tâche au lieu de passer au vert
    return BashOperator(
        task_id=task_id,
        cwd=DBT_DIR,
        bash_command=(
            "dbt --warn-error-options "
            "'{\"error\": [\"NoNodesForSelectionCriteria\"]}' "
            f"{command}"
        ),
    )


@dag(
    dag_id="orchestrate",
    schedule="0 11 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,
    tags=["walmart", "dbt", "databricks"],
)
def orchestrate():
    @task(execution_timeout=timedelta(minutes=30))
    def ingest_bronze() -> int:
        """Lance le job Databricks d'ingestion et attend son résultat."""
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState

        ws = WorkspaceClient()
        run_id = ws.jobs.run_now(job_id=int(os.environ["DATABRICKS_JOB_ID"])).run_id

        finished = {
            RunLifeCycleState.TERMINATED,
            RunLifeCycleState.SKIPPED,
            RunLifeCycleState.INTERNAL_ERROR,
        }
        while True:
            state = ws.jobs.get_run(run_id=run_id).state
            print(f"Run {run_id} : {state.life_cycle_state}, résultat : {state.result_state}")
            if state.life_cycle_state in finished:
                break
            time.sleep(10)

        if state.result_state != RunResultState.SUCCESS:
            raise RuntimeError(f"Ingestion en échec : {state.result_state} {state.state_message}")
        return run_id

    (
        ingest_bronze()
        >> dbt_task("source_freshness", "source freshness")
        >> dbt_task("silver_technical", "run --select path:models/silver_t")
        >> dbt_task("silver_technical_tests", "test --indirect-selection cautious --select path:models/silver_t")
        >> dbt_task("silver_business", "run --select path:models/silver_b")
        >> dbt_task("silver_business_tests", "test --indirect-selection cautious --select path:models/silver_b")
        >> dbt_task("gold_dimensions", "snapshot")
        >> dbt_task("gold_facts", "run --select path:models/gold/fact")
        >> dbt_task("gold_tests", "test --select path:models/gold path:snapshots path:tests")
    )


orchestrate()
