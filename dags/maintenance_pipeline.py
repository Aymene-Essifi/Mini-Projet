"""DAG d'intégration CDC, contrôles qualité, Gold et apprentissage MLlib."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.python import PythonSensor


DATA_ROOT = Path(os.environ.get("DATA_ROOT", "/data"))
RUN_SIZE = int(os.environ.get("HISTORICAL_EVENT_COUNT", "10000"))


def batch_arrived(run_id: str, expected_count: int) -> bool:
    metrics_file = DATA_ROOT / "monitoring" / "stream_metrics.json"
    if not metrics_file.exists():
        return False
    metrics = json.loads(metrics_file.read_text(encoding="utf-8"))
    return int(metrics.get("events_by_run", {}).get(run_id, 0)) >= expected_count


with DAG(
    dag_id="maintenance_pipeline",
    description="Génération → CDC Debezium → Delta → qualité → MLlib → MLflow",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["bigdata", "iot", "cdc", "mllib"],
    default_args={"owner": "binome-maintipredict", "retries": 1},
) as dag:
    publish_batch = BashOperator(
        task_id="generate_and_publish_batch",
        bash_command=(
            "python -m maintpredict.generator --mode batch "
            f"--count {RUN_SIZE} --run-id '{{{{ run_id }}}}'"
        ),
    )

    wait_for_cdc = PythonSensor(
        task_id="wait_for_debezium_and_bronze",
        python_callable=batch_arrived,
        op_kwargs={"run_id": "{{ run_id }}", "expected_count": RUN_SIZE},
        poke_interval=10,
        timeout=1800,
        mode="reschedule",
    )

    transform_and_train = BashOperator(
        task_id="quality_gold_and_mllib",
        bash_command=(
            "spark-submit --master \"$SPARK_MASTER\" "
            "--conf spark.driver.host=airflow-scheduler "
            "--conf spark.driver.bindAddress=0.0.0.0 "
            "--conf spark.driver.port=7078 "
            "--conf spark.blockManager.port=7079 "
            "/opt/project/app/maintpredict/batch_pipeline.py"
        ),
        execution_timeout=pendulum.duration(hours=2),
    )

    publish_batch >> wait_for_cdc >> transform_and_train
