from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

RUN_PYTHON = "uv run --project /opt/taxi --no-sync python"
BRONZE_TRIP_DATE = "{{ ti.xcom_pull(task_ids='ingest_one_day') }}"

with DAG(
    dag_id="chicago_taxi_bronze",
    description="Publish daily and monthly Chicago taxi KPIs",
    schedule=None,
    catchup=False,
    max_active_runs=1,
):
    bronze = BashOperator(
        task_id="ingest_one_day",
        env={"REQUESTED_DATE": "{{ dag_run.conf.get('trip_date', '') }}"},
        append_env=True,
        bash_command=f"""
set -e
args=()
if [[ -n "$REQUESTED_DATE" ]]; then
    args=(--date "$REQUESTED_DATE")
fi
trip_date="$({RUN_PYTHON} -m taxi_lakehouse.ingestion "${{args[@]}}")"
printf '%s\\n' "$trip_date"
""",
        do_xcom_push=True,
    )

    silver = BashOperator(
        task_id="build_silver",
        bash_command=(
            f"exec {RUN_PYTHON} -m taxi_lakehouse.transformations.silver_job "
            '--date "$TRIP_DATE"'
        ),
        env={"TRIP_DATE": BRONZE_TRIP_DATE},
        append_env=True,
        do_xcom_push=False,
    )

    gold = BashOperator(
        task_id="build_gold",
        bash_command=(
            f"exec {RUN_PYTHON} -m taxi_lakehouse.transformations.gold_job "
            '--date "$TRIP_DATE"'
        ),
        env={"TRIP_DATE": BRONZE_TRIP_DATE},
        append_env=True,
        do_xcom_push=False,
    )

    monthly_gold = BashOperator(
        task_id="build_monthly_gold",
        bash_command=(
            f"exec {RUN_PYTHON} -m taxi_lakehouse.transformations.monthly_gold_job "
            '--month "${TRIP_DATE:0:7}"'
        ),
        env={"TRIP_DATE": BRONZE_TRIP_DATE},
        append_env=True,
        do_xcom_push=False,
    )

    bronze >> silver >> gold >> monthly_gold