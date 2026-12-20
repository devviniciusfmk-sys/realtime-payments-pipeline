"""Check the rendered Cosmos graph in the same image that runs the DAG."""

from runpy import run_path

dag = run_path("/opt/airflow/dags/payments_pipeline.py")["dag"]
assert dag.dag_id == "payments_pipeline"
assert dag.max_active_runs == 1
assert [task.task_id for task in dag.roots] == ["load_committed"]
assert [task.task_id for task in dag.leaves] == ["publish_asset"]
assert any(task.task_id.startswith("analytics.") for task in dag.tasks)
assert all(task.retries == 2 for task in dag.tasks)
assert [asset.name for asset in dag.get_task("publish_asset").outlets] == [
    "payments_daily_gateway_metrics"
]
print("DAG structure verified:", len(dag.tasks), "tasks")
