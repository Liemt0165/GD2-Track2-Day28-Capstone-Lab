from __future__ import annotations

import hmac
from typing import Any, Callable

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel

from .cdc_steps import (
    ContractViolationError,
    get_account_fact,
    get_publication,
    get_region_summary,
    step_bronze,
    step_contract,
    step_gold,
    step_publish,
    step_silver,
)
from .config import settings
from .docs_steps import (
    step_docs_bronze,
    step_docs_contract,
    step_docs_embed,
    step_docs_silver,
)
from .lineage import list_lineage_events
from .metrics import PIPELINE_STEPS_TOTAL
from .storage import ensure_buckets, get_table_summary

app = FastAPI(title="Capstone Day 28 Lakehouse Pipeline", version="1.0.0")


@app.on_event("startup")
def _startup_ensure_buckets() -> None:
    try:
        ensure_buckets((settings.lake_bucket, "artifacts", "langfuse"))
    except Exception:
        # MinIO may still be warming up; subsequent calls will retry
        pass

DELTA_TABLES = [
    "bronze/cdc",
    "bronze/documents",
    "silver/accounts",
    "silver/orders",
    "silver/credit_requests",
    "silver/documents",
    "gold/account_facts",
    "gold/region_summary",
]


class StepRequest(BaseModel):
    airflow_run_id: str = "manual"


def require_pipeline_auth(authorization: str | None = Header(default=None)) -> None:
    if not settings.pipeline_token:
        raise HTTPException(status_code=500, detail="PIPELINE_TOKEN is not configured")
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing Bearer token")
    token = authorization.removeprefix("Bearer ").strip()
    if not hmac.compare_digest(token, settings.pipeline_token):
        raise HTTPException(status_code=401, detail="Invalid Bearer token")


def _execute_step(step_name: str, fn: Callable[[str], dict[str, Any]], req: StepRequest) -> Any:
    try:
        result = fn(req.airflow_run_id)
        PIPELINE_STEPS_TOTAL.labels(step=step_name, outcome="ok").inc()
        return result
    except ContractViolationError as exc:
        PIPELINE_STEPS_TOTAL.labels(step=step_name, outcome="failed").inc()
        return JSONResponse(
            status_code=422,
            content={
                "step": step_name,
                "message": exc.message,
                "failed": exc.failed,
                "report_uri": exc.report_uri,
                "quarantine_uri": exc.quarantine_uri,
            },
        )
    except Exception as exc:
        PIPELINE_STEPS_TOTAL.labels(step=step_name, outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


# --- CDC Lakehouse Steps ---
@app.post("/steps/bronze", dependencies=[Depends(require_pipeline_auth)])
def run_bronze(req: StepRequest) -> Any:
    return _execute_step("bronze", step_bronze, req)


@app.post("/steps/silver", dependencies=[Depends(require_pipeline_auth)])
def run_silver(req: StepRequest) -> Any:
    return _execute_step("silver", step_silver, req)


@app.post("/steps/contract", dependencies=[Depends(require_pipeline_auth)])
def run_contract(req: StepRequest) -> Any:
    return _execute_step("contract", step_contract, req)


@app.post("/steps/gold", dependencies=[Depends(require_pipeline_auth)])
def run_gold(req: StepRequest) -> Any:
    return _execute_step("gold", step_gold, req)


@app.post("/steps/publish", dependencies=[Depends(require_pipeline_auth)])
def run_publish(req: StepRequest) -> Any:
    return _execute_step("publish", step_publish, req)


# --- Documents -> Qdrant Steps ---
@app.post("/steps/docs_bronze", dependencies=[Depends(require_pipeline_auth)])
def run_docs_bronze(req: StepRequest) -> Any:
    return _execute_step("docs_bronze", step_docs_bronze, req)


@app.post("/steps/docs_silver", dependencies=[Depends(require_pipeline_auth)])
def run_docs_silver(req: StepRequest) -> Any:
    return _execute_step("docs_silver", step_docs_silver, req)


@app.post("/steps/docs_contract", dependencies=[Depends(require_pipeline_auth)])
def run_docs_contract(req: StepRequest) -> Any:
    return _execute_step("docs_contract", step_docs_contract, req)


@app.post("/steps/docs_embed", dependencies=[Depends(require_pipeline_auth)])
def run_docs_embed(req: StepRequest) -> Any:
    return _execute_step("docs_embed", step_docs_embed, req)


# --- Read / Serving APIs ---
@app.get("/publication", dependencies=[Depends(require_pipeline_auth)])
def read_publication() -> dict[str, Any]:
    return get_publication()


@app.get("/facts/{account_id}", dependencies=[Depends(require_pipeline_auth)])
def read_facts(account_id: str) -> dict[str, Any]:
    fact = get_account_fact(account_id)
    if fact is None:
        raise HTTPException(status_code=404, detail=f"Account {account_id} not found in Gold")
    return fact


@app.get("/gold/region_summary", dependencies=[Depends(require_pipeline_auth)])
def read_region_summary() -> dict[str, Any]:
    return get_region_summary()


@app.get("/tables", dependencies=[Depends(require_pipeline_auth)])
def read_tables() -> dict[str, Any]:
    return {"tables": [get_table_summary(t) for t in DELTA_TABLES]}


@app.get("/lineage/events", dependencies=[Depends(require_pipeline_auth)])
def read_lineage_events(limit: int = Query(default=20, ge=1, le=200)) -> dict[str, Any]:
    return {"events": list_lineage_events(limit=limit)}
