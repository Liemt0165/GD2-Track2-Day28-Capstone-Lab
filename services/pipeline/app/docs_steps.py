from __future__ import annotations

import hashlib
import json
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import duckdb
import httpx
import pyarrow as pa
import yaml
from qdrant_client import QdrantClient
from qdrant_client.http import models as qmodels

from .cdc_steps import ContractViolationError
from .config import settings
from .lineage import emit_lineage
from .metrics import PIPELINE_CONTRACT_FAILURES_TOTAL
from .storage import put_json, read_delta_arrow, write_delta_arrow

EMBED_DIM = 384
EMBED_BATCH_SIZE = 16
QDRANT_COLLECTION = "docs"

BRONZE_DOCS_SCHEMA = pa.schema([
    ("doc_id", pa.string()),
    ("revision", pa.string()),
    ("title", pa.string()),
    ("category", pa.string()),
    ("min_role", pa.string()),
    ("content", pa.string()),
    ("ingested_at", pa.string()),
])

SILVER_DOCS_SCHEMA = pa.schema([
    ("doc_id", pa.string()),
    ("revision", pa.string()),
    ("title", pa.string()),
    ("category", pa.string()),
    ("min_role", pa.string()),
    ("content", pa.string()),
    ("updated_at", pa.string()),
])


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _doc_revision(doc: dict[str, Any]) -> str:
    canonical = json.dumps(
        {
            "id": str(doc.get("id", "")),
            "title": str(doc.get("title", "")),
            "category": str(doc.get("category", "")),
            "min_role": str(doc.get("min_role", "")),
            "content": str(doc.get("content", "")),
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _point_id_for_doc(doc_id: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"vin-day28:doc:{doc_id}"))


def _read_source_docs() -> list[dict[str, Any]]:
    if not settings.docs_path.exists():
        raise FileNotFoundError(f"Documents JSON not found at {settings.docs_path}")
    data = json.loads(settings.docs_path.read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise ValueError("documents.json must be a JSON array")
    return data


def step_docs_bronze(airflow_run_id: str) -> dict[str, Any]:
    emit_lineage(
        event_type="START",
        step="docs_bronze",
        airflow_run_id=airflow_run_id,
        inputs=[{"name": f"file://{settings.docs_path}"}],
        outputs=[{"name": "delta://lake/bronze/documents"}],
    )

    try:
        source_docs = _read_source_docs()
        existing_tbl, _ = read_delta_arrow("bronze/documents")
        seen_pairs: set[tuple[str, str]] = set()
        if existing_tbl is not None and existing_tbl.num_rows > 0:
            for r in existing_tbl.to_pylist():
                seen_pairs.add((str(r["doc_id"]), str(r["revision"])))

        silver_tbl, _ = read_delta_arrow("silver/documents")
        silver_ids = {str(r["doc_id"]) for r in silver_tbl.to_pylist()} if silver_tbl is not None else set()
        source_ids = {str(d.get("id", "")) for d in source_docs}
        removed_ids = silver_ids - source_ids

        now_iso = _utc_now_iso()
        new_rows: list[dict[str, Any]] = []
        for doc in source_docs:
            doc_id = str(doc.get("id", ""))
            rev = _doc_revision(doc)
            if (doc_id, rev) not in seen_pairs:
                new_rows.append({
                    "doc_id": doc_id,
                    "revision": rev,
                    "title": str(doc.get("title", "")),
                    "category": str(doc.get("category", "")),
                    "min_role": str(doc.get("min_role", "")),
                    "content": str(doc.get("content", "")),
                    "ingested_at": now_iso,
                })

        if not new_rows and not removed_ids:
            emit_lineage(
                event_type="COMPLETE",
                step="docs_bronze",
                airflow_run_id=airflow_run_id,
                outputs=[{"name": "delta://lake/bronze/documents"}],
                row_count=0,
                extra={"changed": False},
            )
            return {"step": "docs_bronze", "changed": False, "rows": 0}

        version = None
        if new_rows:
            arrow_tbl = pa.Table.from_pylist(new_rows, schema=BRONZE_DOCS_SCHEMA)
            version = write_delta_arrow("bronze/documents", arrow_tbl, mode="append")

        emit_lineage(
            event_type="COMPLETE",
            step="docs_bronze",
            airflow_run_id=airflow_run_id,
            outputs=[{"name": "delta://lake/bronze/documents"}],
            row_count=len(new_rows),
            extra={"changed": True, "removed_count": len(removed_ids), "bronze_version": version},
        )
        return {
            "step": "docs_bronze",
            "changed": True,
            "rows": len(new_rows),
            "removed_count": len(removed_ids),
            "bronze_version": version,
        }
    except Exception as exc:
        emit_lineage(
            event_type="FAIL",
            step="docs_bronze",
            airflow_run_id=airflow_run_id,
            error_message=str(exc),
        )
        raise


def step_docs_silver(airflow_run_id: str) -> dict[str, Any]:
    emit_lineage(
        event_type="START",
        step="docs_silver",
        airflow_run_id=airflow_run_id,
        inputs=[{"name": "delta://lake/bronze/documents"}],
        outputs=[{"name": "delta://lake/silver/documents"}],
    )

    try:
        bronze_tbl, _ = read_delta_arrow("bronze/documents")
        if bronze_tbl is None or bronze_tbl.num_rows == 0:
            raise ValueError("bronze/documents is empty or does not exist")

        # Keep only doc_ids present in current source file, taking latest revision from bronze
        source_docs = _read_source_docs()
        active_ids = {str(d.get("id", "")) for d in source_docs}

        con = duckdb.connect()
        con.register("bronze_docs", bronze_tbl)
        latest = con.execute(
            """
            WITH numbered AS (
                SELECT
                    doc_id, revision, title, category, min_role, content, ingested_at,
                    ROW_NUMBER() OVER (PARTITION BY doc_id ORDER BY ingested_at DESC) AS rn
                FROM bronze_docs
            )
            SELECT doc_id, revision, title, category, min_role, content, ingested_at AS updated_at
            FROM numbered
            WHERE rn = 1
            ORDER BY doc_id
            """
        ).fetchall()
        con.close()

        rows = [
            {
                "doc_id": r[0],
                "revision": r[1],
                "title": r[2],
                "category": r[3],
                "min_role": r[4],
                "content": r[5],
                "updated_at": r[6],
            }
            for r in latest
            if r[0] in active_ids
        ]

        arrow_tbl = pa.Table.from_pylist(rows, schema=SILVER_DOCS_SCHEMA)
        ver = write_delta_arrow("silver/documents", arrow_tbl, mode="overwrite")

        emit_lineage(
            event_type="COMPLETE",
            step="docs_silver",
            airflow_run_id=airflow_run_id,
            outputs=[{"name": "delta://lake/silver/documents"}],
            row_count=len(rows),
            extra={"silver_version": ver},
        )
        return {"step": "docs_silver", "changed": True, "rows": len(rows), "silver_version": ver}
    except Exception as exc:
        emit_lineage(
            event_type="FAIL",
            step="docs_silver",
            airflow_run_id=airflow_run_id,
            error_message=str(exc),
        )
        raise


def step_docs_contract(airflow_run_id: str) -> dict[str, Any]:
    emit_lineage(
        event_type="START",
        step="docs_contract",
        airflow_run_id=airflow_run_id,
        inputs=[{"name": "delta://lake/silver/documents"}],
    )

    try:
        contract = yaml.safe_load(settings.contract_path.read_text(encoding="utf-8"))
        checks = contract.get("documents_checks", [])

        docs_tbl, _ = read_delta_arrow("silver/documents")
        if docs_tbl is None:
            raise ValueError("Missing silver/documents table")

        con = duckdb.connect()
        con.register("documents", docs_tbl)

        results: list[dict[str, Any]] = []
        failed: list[dict[str, Any]] = []
        for chk in checks:
            violations = int(con.execute(chk["sql"]).fetchone()[0])
            entry = {
                "name": chk["name"],
                "dataset": chk["dataset"],
                "description": chk.get("description", ""),
                "violations": violations,
                "passed": violations == 0,
            }
            results.append(entry)
            if violations > 0:
                failed.append(entry)
        con.close()

        safe_run = "".join(c if c.isalnum() or c in "-_" else "_" for c in airflow_run_id)[:48]
        ts_int = int(time.time())
        report = {
            "contract_id": contract.get("id", "vin-day28-silver-contract"),
            "airflow_run_id": airflow_run_id,
            "checked_at": _utc_now_iso(),
            "ok": len(failed) == 0,
            "total_checks": len(results),
            "failed_count": len(failed),
            "results": results,
        }
        report_uri = put_json(f"contracts/docs_{safe_run}_{ts_int}.json", report)

        if failed:
            PIPELINE_CONTRACT_FAILURES_TOTAL.labels(step="docs_contract").inc(len(failed))
            quarantine_uri = put_json(
                f"quarantine/docs_contract_{safe_run}_{ts_int}.json",
                {
                    "airflow_run_id": airflow_run_id,
                    "failed_at": _utc_now_iso(),
                    "report_uri": report_uri,
                    "failed": failed,
                },
            )
            emit_lineage(
                event_type="FAIL",
                step="docs_contract",
                airflow_run_id=airflow_run_id,
                error_message=f"Documents contract failed with {len(failed)} violations",
                extra={"failed": failed, "quarantine_uri": quarantine_uri},
            )
            raise ContractViolationError(
                message=f"Documents contract failed ({len(failed)}/{len(results)} checks violated)",
                failed=failed,
                report_uri=report_uri,
                quarantine_uri=quarantine_uri,
            )

        emit_lineage(
            event_type="COMPLETE",
            step="docs_contract",
            airflow_run_id=airflow_run_id,
            row_count=len(results),
            extra={"ok": True, "checks": len(results), "report_uri": report_uri},
        )
        return {"step": "docs_contract", "ok": True, "changed": True, "checks": len(results), "report_uri": report_uri}
    except ContractViolationError:
        raise
    except Exception as exc:
        emit_lineage(
            event_type="FAIL",
            step="docs_contract",
            airflow_run_id=airflow_run_id,
            error_message=str(exc),
        )
        raise


def _embed_batch(texts: list[str]) -> list[list[float]]:
    headers = {"Content-Type": "application/json"}
    if settings.litellm_api_key:
        headers["Authorization"] = f"Bearer {settings.litellm_api_key}"

    with httpx.Client(timeout=60.0) as client:
        resp = client.post(
            f"{settings.litellm_url}/v1/embeddings",
            headers=headers,
            json={"model": "embed", "input": texts},
        )
        resp.raise_for_status()
        payload = resp.json()

    data = sorted(payload.get("data", []), key=lambda item: item.get("index", 0))
    if len(data) != len(texts):
        raise ValueError(f"Expected {len(texts)} embeddings, got {len(data)}")

    vectors: list[list[float]] = []
    for item in data:
        vec = item["embedding"]
        if len(vec) != EMBED_DIM:
            raise ValueError(f"Expected embedding dim {EMBED_DIM}, got {len(vec)}")
        vectors.append(vec)
    return vectors


def _ensure_qdrant_collection(client: QdrantClient) -> None:
    collections = {c.name for c in client.get_collections().collections}
    if QDRANT_COLLECTION not in collections:
        client.create_collection(
            collection_name=QDRANT_COLLECTION,
            vectors_config=qmodels.VectorParams(
                size=EMBED_DIM,
                distance=qmodels.Distance.COSINE,
            ),
        )

    for field in ("doc_id", "category", "min_role"):
        client.create_payload_index(
            collection_name=QDRANT_COLLECTION,
            field_name=field,
            field_schema=qmodels.PayloadSchemaType.KEYWORD,
        )


def step_docs_embed(airflow_run_id: str) -> dict[str, Any]:
    emit_lineage(
        event_type="START",
        step="docs_embed",
        airflow_run_id=airflow_run_id,
        inputs=[{"name": "delta://lake/silver/documents"}],
        outputs=[{"name": f"qdrant://{QDRANT_COLLECTION}"}],
    )

    try:
        docs_tbl, _ = read_delta_arrow("silver/documents")
        if docs_tbl is None or docs_tbl.num_rows == 0:
            raise ValueError("silver/documents is empty or does not exist")

        docs = docs_tbl.to_pylist()
        qclient = QdrantClient(
            url=settings.qdrant_url,
            api_key=settings.qdrant_api_key or None,
            timeout=30.0,
        )
        _ensure_qdrant_collection(qclient)

        points: list[qmodels.PointStruct] = []
        valid_point_ids: set[str] = set()

        for start in range(0, len(docs), EMBED_BATCH_SIZE):
            batch = docs[start : start + EMBED_BATCH_SIZE]
            texts = [f"{d['title']}\n\n{d['content']}" for d in batch]
            vectors = _embed_batch(texts)

            for doc, vec in zip(batch, vectors):
                pid = _point_id_for_doc(doc["doc_id"])
                valid_point_ids.add(pid)
                points.append(
                    qmodels.PointStruct(
                        id=pid,
                        vector=vec,
                        payload={
                            "id": doc["doc_id"],
                            "doc_id": doc["doc_id"],
                            "title": doc["title"],
                            "category": doc["category"],
                            "min_role": doc["min_role"],
                            "content": doc["content"],
                            "revision": doc["revision"],
                            "updated_at": doc["updated_at"],
                        },
                    )
                )

        if points:
            qclient.upsert(collection_name=QDRANT_COLLECTION, points=points, wait=True)

        # Delete stale points no longer in silver/documents
        stale_ids: list[str] = []
        next_offset = None
        while True:
            scrolled, next_offset = qclient.scroll(
                collection_name=QDRANT_COLLECTION,
                limit=100,
                with_payload=False,
                with_vectors=False,
                offset=next_offset,
            )
            for pt in scrolled:
                if str(pt.id) not in valid_point_ids:
                    stale_ids.append(str(pt.id))
            if next_offset is None:
                break

        if stale_ids:
            qclient.delete(
                collection_name=QDRANT_COLLECTION,
                points_selector=qmodels.PointIdsList(points=stale_ids),
                wait=True,
            )

        emit_lineage(
            event_type="COMPLETE",
            step="docs_embed",
            airflow_run_id=airflow_run_id,
            outputs=[{"name": f"qdrant://{QDRANT_COLLECTION}"}],
            row_count=len(points),
            extra={"upserted": len(points), "deleted_stale": len(stale_ids), "dim": EMBED_DIM},
        )
        return {
            "step": "docs_embed",
            "changed": True,
            "upserted": len(points),
            "deleted_stale": len(stale_ids),
            "dim": EMBED_DIM,
        }
    except Exception as exc:
        emit_lineage(
            event_type="FAIL",
            step="docs_embed",
            airflow_run_id=airflow_run_id,
            error_message=str(exc),
        )
        raise
