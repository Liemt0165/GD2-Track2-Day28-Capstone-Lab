from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from .storage import get_json, list_json_keys, put_json

OPENLINEAGE_PRODUCER = "https://github.com/vin-day28/pipeline"
OPENLINEAGE_SCHEMA = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
JOB_NAMESPACE = "vin-day28-lakehouse"


def new_ol_run_id(airflow_run_id: str, step: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"{JOB_NAMESPACE}:{step}:{airflow_run_id}"))


def emit_lineage(
    *,
    event_type: str,
    step: str,
    airflow_run_id: str,
    inputs: list[dict[str, Any]] | None = None,
    outputs: list[dict[str, Any]] | None = None,
    row_count: int | None = None,
    error_message: str | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    run_id = new_ol_run_id(airflow_run_id, step)

    run_facets: dict[str, Any] = {
        "airflow": {
            "airflow_run_id": airflow_run_id,
        }
    }
    if error_message:
        run_facets["errorMessage"] = {
            "message": error_message,
            "programmingLanguage": "PYTHON",
        }
    if extra:
        run_facets["custom"] = extra

    out_datasets: list[dict[str, Any]] = []
    for ds in outputs or []:
        entry = {
            "namespace": ds.get("namespace", JOB_NAMESPACE),
            "name": ds["name"],
            "facets": dict(ds.get("facets", {})),
        }
        if row_count is not None:
            entry["facets"]["outputStatistics"] = {"rowCount": int(row_count)}
        out_datasets.append(entry)

    in_datasets = [
        {
            "namespace": ds.get("namespace", JOB_NAMESPACE),
            "name": ds["name"],
            "facets": dict(ds.get("facets", {})),
        }
        for ds in (inputs or [])
    ]

    event: dict[str, Any] = {
        "eventType": event_type,
        "eventTime": now.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "producer": OPENLINEAGE_PRODUCER,
        "schemaURL": OPENLINEAGE_SCHEMA,
        "run": {
            "runId": run_id,
            "facets": run_facets,
        },
        "job": {
            "namespace": JOB_NAMESPACE,
            "name": f"pipeline.{step}",
        },
        "inputs": in_datasets,
        "outputs": out_datasets,
    }

    day_folder = now.strftime("%Y%m%d")
    ts_prefix = now.strftime("%Y%m%dT%H%M%S_%f")
    safe_run = "".join(c if c.isalnum() or c in "-_" else "_" for c in airflow_run_id)[:48]
    key = f"lineage/{day_folder}/{ts_prefix}_{step}_{safe_run}_{event_type}.json"
    put_json(key, event)
    return event


def list_lineage_events(limit: int = 20) -> list[dict[str, Any]]:
    keys = list_json_keys("lineage/", limit=max(1, min(limit, 200)))
    events: list[dict[str, Any]] = []
    for key in keys:
        ev = get_json(key)
        if ev is not None:
            events.append(ev)
    return events
