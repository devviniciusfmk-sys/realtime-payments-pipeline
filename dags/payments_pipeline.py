from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG, Asset, task
from cosmos import (
    DbtTaskGroup,
    ExecutionConfig,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
)

from cosmos.constants import InvocationMode

project = Path("/opt/airflow/dbt")
binary = "/opt/airflow/warehouse/bin/dbt"
with DAG(
    "payments_pipeline",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=15)},
) as dag:

    @task.bash
    def load_committed():
        return "cd /opt/airflow && /opt/airflow/warehouse/bin/python -m payments.load"

    models = DbtTaskGroup(
        group_id="analytics",
        project_config=ProjectConfig(project),
        profile_config=ProfileConfig(
            profile_name="payments",
            target_name="local",
            profiles_yml_filepath=project / "profiles.yml",
        ),
        render_config=RenderConfig(
            dbt_executable_path=binary, invocation_mode=InvocationMode.SUBPROCESS
        ),
        execution_config=ExecutionConfig(
            dbt_executable_path=binary, invocation_mode=InvocationMode.SUBPROCESS
        ),
    )

    @task(outlets=[Asset("payments_daily_gateway_metrics")])
    def publish_asset():
        print("Gateway metrics ready")

    load_committed() >> models >> publish_asset()
