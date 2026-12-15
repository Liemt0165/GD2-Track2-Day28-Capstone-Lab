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
        with urllib.request.urlopen(req, timeout=300) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422 and fail_fast_on_422:
            raise AirflowFailException(f"Document contract violation (HTTP 422) at {step}: {err_body}") from exc
        raise RuntimeError(f"Pipeline step '{step}' failed with HTTP {exc.code}: {err_body}") from exc


def run_docs_bronze(**context) -> bool:
    result = _call_pipeline("docs_bronze", context["run_id"])
    return bool(result.get("changed", False))


def run_docs_silver(**context) -> dict:
    return _call_pipeline("docs_silver", context["run_id"])


def run_docs_contract(**context) -> dict:
    return _call_pipeline("docs_contract", context["run_id"], fail_fast_on_422=True)


def run_docs_embed(**context) -> dict:
    return _call_pipeline("docs_embed", context["run_id"])


default_args = {
    "owner": "data-lakehouse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=20),
}

with DAG(
    dag_id="documents_qdrant",
    description="Policy Documents JSON -> Bronze -> Silver -> Contract -> Embed (LiteLLM) -> Qdrant (every 10 minutes)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["day28", "documents", "qdrant"],
) as dag:
    docs_bronze = ShortCircuitOperator(
        task_id="docs_bronze",
        python_callable=run_docs_bronze,
    )

    docs_silver = PythonOperator(
        task_id="docs_silver",
        python_callable=run_docs_silver,
    )

    docs_contract = PythonOperator(
        task_id="docs_contract",
        python_callable=run_docs_contract,
        retries=0,
    )

    docs_embed = PythonOperator(
        task_id="docs_embed",
        python_callable=run_docs_embed,
    )

    docs_bronze >> docs_silver >> docs_contract >> docs_embed
