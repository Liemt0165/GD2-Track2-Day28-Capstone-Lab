from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000").rstrip("/")
PIPELINE_TOKEN = os.environ.get("PIPELINE_TOKEN", "")


def _call_pipeline(step: str, airflow_run_id: str, fail_fast_on_422: bool = False) -> dict:
    url = f"{PIPELINE_URL}/steps/{step}"
    body = json.dumps({"airflow_run_id": airflow_run_id}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {PIPELINE_TOKEN}",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=180) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422 and fail_fast_on_422:
            raise AirflowFailException(f"Data contract violation (HTTP 422) at {step}: {err_body}") from exc
        raise RuntimeError(f"Pipeline step '{step}' failed with HTTP {exc.code}: {err_body}") from exc


def run_bronze(**context) -> bool:
    result = _call_pipeline("bronze", context["run_id"])
    return bool(result.get("changed", False))


def run_silver(**context) -> dict:
    return _call_pipeline("silver", context["run_id"])


def run_contract(**context) -> dict:
    return _call_pipeline("contract", context["run_id"], fail_fast_on_422=True)


def run_gold(**context) -> dict:
    return _call_pipeline("gold", context["run_id"])


def run_publish(**context) -> dict:
    return _call_pipeline("publish", context["run_id"])


default_args = {
    "owner": "data-lakehouse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
}

with DAG(
    dag_id="cdc_lakehouse",
    description="CDC -> Bronze -> Silver -> Contract -> Gold -> Publish (every 1 minute)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["day28", "cdc", "lakehouse"],
) as dag:
    cdc_to_bronze = ShortCircuitOperator(
        task_id="cdc_to_bronze",
        python_callable=run_bronze,
    )

    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=run_silver,
    )

    contract_check = PythonOperator(
        task_id="contract_check",
        python_callable=run_contract,
        retries=0,  # Never retry on HTTP 422 contract violations
    )

    silver_to_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=run_gold,
    )

    publish = PythonOperator(
        task_id="publish",
        python_callable=run_publish,
    )

    cdc_to_bronze >> bronze_to_silver >> contract_check >> silver_to_gold >> publish
