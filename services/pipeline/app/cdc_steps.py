from __future__ import annotations

import json
import re
import time
from datetime import datetime, timezone
from typing import Any

import duckdb
import psycopg
import pyarrow as pa
import yaml
from confluent_kafka import Consumer, TopicPartition

from .config import settings
from .lineage import emit_lineage
from .metrics import (
    PIPELINE_CDC_DELAY_SECONDS,
    PIPELINE_CONTRACT_FAILURES_TOTAL,
    PIPELINE_GOLD_VERSION,
    PIPELINE_PUBLISHED_SECONDS,
)
from .storage import (
    get_json,
    put_json,
    read_delta_arrow,
    write_delta_arrow,
)

TOPIC_TO_TABLE = {
    "vin.crm.accounts": "accounts",
    "vin.erp.orders": "orders",
    "vin.erp.credit_requests": "credit_requests",
}

TOPIC_ID_REGEX = {
    "vin.crm.accounts": re.compile(r"^C-[0-9]+$"),
    "vin.erp.orders": re.compile(r"^O-[0-9]+$"),
    "vin.erp.credit_requests": re.compile(r"^R-[0-9]+$"),
}

VALID_OPS = {"c", "u", "d", "r"}

BRONZE_CDC_SCHEMA = pa.schema([
    ("topic", pa.string()),
    ("partition", pa.int32()),
    ("offset_id", pa.int64()),
    ("key_id", pa.string()),
    ("op", pa.string()),
    ("after_json", pa.string()),
    ("source_ms", pa.int64()),
    ("ingested_at", pa.string()),
])

SILVER_ACCOUNTS_SCHEMA = pa.schema([
    ("id", pa.string()),
    ("display_name", pa.string()),
    ("region", pa.string()),
    ("segment", pa.string()),
    ("status", pa.string()),
    ("credit_vnd", pa.int64()),
    ("updated_at", pa.string()),
])

SILVER_ORDERS_SCHEMA = pa.schema([
    ("id", pa.string()),
    ("account_id", pa.string()),
    ("amount_vnd", pa.int64()),
    ("status", pa.string()),
    ("updated_at", pa.string()),
])

SILVER_CREDIT_REQUESTS_SCHEMA = pa.schema([
    ("id", pa.string()),
    ("account_id", pa.string()),
    ("requested_vnd", pa.int64()),
    ("reason", pa.string()),
    ("status", pa.string()),
    ("idempotency_key", pa.string()),
    ("updated_at", pa.string()),
])


class ContractViolationError(Exception):
    def __init__(self, message: str, failed: list[dict[str, Any]], report_uri: str, quarantine_uri: str):
        super().__init__(message)
        self.message = message
        self.failed = failed
        self.report_uri = report_uri
        self.quarantine_uri = quarantine_uri


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _normalize_ts(val: Any) -> str:
    if val is None:
        return _utc_now_iso()
    if isinstance(val, (int, float)):
        # Debezium may send epoch milliseconds or microseconds
        ts_sec = val / 1_000_000.0 if val > 10**14 else (val / 1_000.0 if val > 10**11 else float(val))
        return datetime.fromtimestamp(ts_sec, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return str(val)


def _load_max_offsets() -> dict[tuple[str, int], int]:
    tbl, _ = read_delta_arrow("bronze/cdc")
    if tbl is None or tbl.num_rows == 0:
        return {}
    con = duckdb.connect()
    con.register("bronze_cdc", tbl)
    rows = con.execute(
        "SELECT topic, partition, MAX(offset_id) AS max_off FROM bronze_cdc GROUP BY topic, partition"
    ).fetchall()
    con.close()
    return {(str(t), int(p)): int(m) for t, p, m in rows}


def step_bronze(airflow_run_id: str) -> dict[str, Any]:
    emit_lineage(
        event_type="START",
        step="bronze",
        airflow_run_id=airflow_run_id,
        inputs=[{"name": f"kafka://{t}"} for t in TOPIC_TO_TABLE],
        outputs=[{"name": "delta://lake/bronze/cdc"}],
    )

    try:
        max_offsets = _load_max_offsets()
        consumer = Consumer({
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": "vin-day28-pipeline-bronze",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "session.timeout.ms": 10000,
        })

        records: list[dict[str, Any]] = []
        quarantined: list[dict[str, Any]] = []
        now_iso = _utc_now_iso()

        try:
            meta = consumer.list_topics(timeout=10.0)
            target_tps: list[tuple[TopicPartition, int]] = []

            for topic in TOPIC_TO_TABLE:
                tmeta = meta.topics.get(topic)
                if tmeta is None or tmeta.error is not None:
                    continue
                for part_id in sorted(tmeta.partitions.keys()):
                    tp_query = TopicPartition(topic, part_id)
                    low, high = consumer.get_watermark_offsets(tp_query, timeout=5.0)
                    last_seen = max_offsets.get((topic, part_id), -1)
                    start_off = max(low, last_seen + 1)
                    if start_off < high:
                        target_tps.append((TopicPartition(topic, part_id, start_off), high))

            if target_tps:
                consumer.assign([tp for tp, _ in target_tps])
                high_map = {(tp.topic, tp.partition): hi for tp, hi in target_tps}
                done_parts: set[tuple[str, int]] = set()
                idle_polls = 0
                max_idle = 3

                while len(records) + len(quarantined) < settings.kafka_max_batch and len(done_parts) < len(target_tps):
                    msg = consumer.poll(timeout=settings.kafka_poll_timeout_s)
                    if msg is None:
                        idle_polls += 1
                        if idle_polls >= max_idle:
                            break
                        continue
                    idle_polls = 0
                    if msg.error():
                        continue

                    topic = msg.topic()
                    part = msg.partition()
                    offset = msg.offset()
                    if offset + 1 >= high_map.get((topic, part), 0):
                        done_parts.add((topic, part))

                    # Parse key
                    raw_key = msg.key()
                    key_id = ""
                    try:
                        if raw_key is not None:
                            key_obj = json.loads(raw_key.decode("utf-8"))
                            if isinstance(key_obj, dict):
                                key_id = str(key_obj.get("id", ""))
                            else:
                                key_id = str(key_obj)
                    except Exception:
                        key_id = ""

                    id_pattern = TOPIC_ID_REGEX.get(topic)
                    if not key_id or (id_pattern and not id_pattern.match(key_id)):
                        quarantined.append({
                            "topic": topic,
                            "partition": part,
                            "offset_id": offset,
                            "reason": "invalid_key_id",
                            "raw_key": raw_key.decode("utf-8", errors="replace") if raw_key else None,
                        })
                        PIPELINE_CONTRACT_FAILURES_TOTAL.labels(step="bronze").inc()
                        continue

                    raw_val = msg.value()
                    # Debezium tombstone after delete
                    if raw_val is None:
                        records.append({
                            "topic": topic,
                            "partition": part,
                            "offset_id": offset,
                            "key_id": key_id,
                            "op": "t",
                            "after_json": "",
                            "source_ms": int(time.time() * 1000),
                            "ingested_at": now_iso,
                        })
                        continue

                    try:
                        val_obj = json.loads(raw_val.decode("utf-8"))
                        if isinstance(val_obj, dict) and "payload" in val_obj and isinstance(val_obj["payload"], dict):
                            val_obj = val_obj["payload"]
                        op = str(val_obj.get("op", ""))
                        if op not in VALID_OPS:
                            raise ValueError(f"Unsupported op: {op}")
                        after = val_obj.get("after")
                        source = val_obj.get("source") or {}
                        source_ms = int(source.get("ts_ms") or val_obj.get("ts_ms") or int(time.time() * 1000))
                        after_json = json.dumps(after, ensure_ascii=False) if after is not None else ""
                        if op in ("c", "u", "r") and not after_json:
                            raise ValueError(f"Missing 'after' payload for op={op}")
                    except Exception as exc:
                        quarantined.append({
                            "topic": topic,
                            "partition": part,
                            "offset_id": offset,
                            "key_id": key_id,
                            "reason": f"invalid_envelope: {exc}",
                        })
                        PIPELINE_CONTRACT_FAILURES_TOTAL.labels(step="bronze").inc()
                        continue

                    records.append({
                        "topic": topic,
                        "partition": part,
                        "offset_id": offset,
                        "key_id": key_id,
                        "op": op,
                        "after_json": after_json,
                        "source_ms": source_ms,
                        "ingested_at": now_iso,
                    })
        finally:
            consumer.close()

        quarantine_uri = None
        if quarantined:
            safe_run = "".join(c if c.isalnum() or c in "-_" else "_" for c in airflow_run_id)[:48]
            quarantine_uri = put_json(
                f"quarantine/bronze_{safe_run}_{int(time.time())}.json",
                {"step": "bronze", "airflow_run_id": airflow_run_id, "records": quarantined},
            )

        if not records:
            emit_lineage(
                event_type="COMPLETE",
                step="bronze",
                airflow_run_id=airflow_run_id,
                outputs=[{"name": "delta://lake/bronze/cdc"}],
                row_count=0,
                extra={"changed": False, "quarantined": len(quarantined)},
            )
            return {
                "step": "bronze",
                "changed": False,
                "rows": 0,
                "quarantined": len(quarantined),
                "quarantine_uri": quarantine_uri,
            }

        arrow_tbl = pa.Table.from_pylist(records, schema=BRONZE_CDC_SCHEMA)
        version = write_delta_arrow("bronze/cdc", arrow_tbl, mode="append")

        emit_lineage(
            event_type="COMPLETE",
            step="bronze",
            airflow_run_id=airflow_run_id,
            outputs=[{"name": "delta://lake/bronze/cdc"}],
            row_count=len(records),
            extra={"changed": True, "bronze_version": version, "quarantined": len(quarantined)},
        )
        return {
            "step": "bronze",
            "changed": True,
            "rows": len(records),
            "bronze_version": version,
            "quarantined": len(quarantined),
            "quarantine_uri": quarantine_uri,
        }
    except Exception as exc:
        emit_lineage(
            event_type="FAIL",
            step="bronze",
            airflow_run_id=airflow_run_id,
            error_message=str(exc),
        )
        raise


def step_silver(airflow_run_id: str) -> dict[str, Any]:
    emit_lineage(
        event_type="START",
        step="silver",
        airflow_run_id=airflow_run_id,
        inputs=[{"name": "delta://lake/bronze/cdc"}],
        outputs=[
            {"name": "delta://lake/silver/accounts"},
            {"name": "delta://lake/silver/orders"},
            {"name": "delta://lake/silver/credit_requests"},
        ],
    )

    try:
        bronze_tbl, _ = read_delta_arrow("bronze/cdc")
        if bronze_tbl is None or bronze_tbl.num_rows == 0:
            raise ValueError("bronze/cdc is empty or does not exist")

        con = duckdb.connect()
        con.register("bronze_cdc", bronze_tbl)

        counts: dict[str, int] = {}
        versions: dict[str, int] = {}

        for topic, table_name in TOPIC_TO_TABLE.items():
            latest_rows = con.execute(
                """
                WITH ranked AS (
                    SELECT
                        key_id,
                        op,
                        after_json,
                        ROW_NUMBER() OVER (PARTITION BY key_id ORDER BY offset_id DESC) AS rn
                    FROM bronze_cdc
                    WHERE topic = ?
                )
                SELECT key_id, op, after_json
                FROM ranked
                WHERE rn = 1 AND op NOT IN ('d', 't') AND after_json IS NOT NULL AND after_json <> ''
                """,
                [topic],
            ).fetchall()

            parsed: list[dict[str, Any]] = []
            for key_id, _op, after_json in latest_rows:
                rec = json.loads(after_json)
                if table_name == "accounts":
                    parsed.append({
                        "id": str(rec.get("id", key_id)),
                        "display_name": str(rec.get("display_name", "")),
                        "region": str(rec.get("region", "")),
                        "segment": str(rec.get("segment", "")),
                        "status": str(rec.get("status", "")),
                        "credit_vnd": int(rec["credit_vnd"]) if rec.get("credit_vnd") is not None else 0,
                        "updated_at": _normalize_ts(rec.get("updated_at")),
                    })
                elif table_name == "orders":
                    parsed.append({
                        "id": str(rec.get("id", key_id)),
                        "account_id": str(rec.get("account_id", "")),
                        "amount_vnd": int(rec["amount_vnd"]) if rec.get("amount_vnd") is not None else 0,
                        "status": str(rec.get("status", "")),
                        "updated_at": _normalize_ts(rec.get("updated_at")),
                    })
                elif table_name == "credit_requests":
                    parsed.append({
                        "id": str(rec.get("id", key_id)),
                        "account_id": str(rec.get("account_id", "")),
                        "requested_vnd": int(rec["requested_vnd"]) if rec.get("requested_vnd") is not None else 0,
                        "reason": str(rec.get("reason", "")),
                        "status": str(rec.get("status", "")),
                        "idempotency_key": str(rec.get("idempotency_key", "")),
                        "updated_at": _normalize_ts(rec.get("updated_at")),
                    })

            schema_map = {
                "accounts": SILVER_ACCOUNTS_SCHEMA,
                "orders": SILVER_ORDERS_SCHEMA,
                "credit_requests": SILVER_CREDIT_REQUESTS_SCHEMA,
            }
            arrow_tbl = pa.Table.from_pylist(parsed, schema=schema_map[table_name])
            ver = write_delta_arrow(f"silver/{table_name}", arrow_tbl, mode="overwrite")
            counts[table_name] = len(parsed)
            versions[table_name] = ver

        con.close()
        total_rows = sum(counts.values())
        emit_lineage(
            event_type="COMPLETE",
            step="silver",
            airflow_run_id=airflow_run_id,
            outputs=[
                {"name": "delta://lake/silver/accounts"},
                {"name": "delta://lake/silver/orders"},
                {"name": "delta://lake/silver/credit_requests"},
            ],
            row_count=total_rows,
            extra={"counts": counts, "versions": versions},
        )
        return {"step": "silver", "changed": True, "counts": counts, "versions": versions}
    except Exception as exc:
        emit_lineage(
            event_type="FAIL",
            step="silver",
            airflow_run_id=airflow_run_id,
            error_message=str(exc),
        )
        raise


def step_contract(airflow_run_id: str) -> dict[str, Any]:
    emit_lineage(
        event_type="START",
        step="contract",
        airflow_run_id=airflow_run_id,
        inputs=[
            {"name": "delta://lake/silver/accounts"},
            {"name": "delta://lake/silver/orders"},
            {"name": "delta://lake/silver/credit_requests"},
        ],
    )

    try:
        contract = yaml.safe_load(settings.contract_path.read_text(encoding="utf-8"))
        checks = contract.get("cdc_checks", [])

        con = duckdb.connect()
        for tbl_name in ("accounts", "orders", "credit_requests"):
            tbl, _ = read_delta_arrow(f"silver/{tbl_name}")
            if tbl is None:
                raise ValueError(f"Missing silver table: silver/{tbl_name}")
            con.register(tbl_name, tbl)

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
        report_uri = put_json(f"contracts/cdc_{safe_run}_{ts_int}.json", report)

        if failed:
            PIPELINE_CONTRACT_FAILURES_TOTAL.labels(step="contract").inc(len(failed))
            quarantine_uri = put_json(
                f"quarantine/cdc_contract_{safe_run}_{ts_int}.json",
                {
                    "airflow_run_id": airflow_run_id,
                    "failed_at": _utc_now_iso(),
                    "report_uri": report_uri,
                    "failed": failed,
                },
            )
            emit_lineage(
                event_type="FAIL",
                step="contract",
                airflow_run_id=airflow_run_id,
                error_message=f"Contract failed with {len(failed)} violations",
                extra={"failed": failed, "quarantine_uri": quarantine_uri},
            )
            raise ContractViolationError(
                message=f"Silver data contract failed ({len(failed)}/{len(results)} checks violated)",
                failed=failed,
                report_uri=report_uri,
                quarantine_uri=quarantine_uri,
            )

        emit_lineage(
            event_type="COMPLETE",
            step="contract",
            airflow_run_id=airflow_run_id,
            row_count=len(results),
            extra={"ok": True, "checks": len(results), "report_uri": report_uri},
        )
        return {
            "step": "contract",
            "ok": True,
            "changed": True,
            "checks": len(results),
            "report_uri": report_uri,
        }
    except ContractViolationError:
        raise
    except Exception as exc:
        emit_lineage(
            event_type="FAIL",
            step="contract",
            airflow_run_id=airflow_run_id,
            error_message=str(exc),
        )
        raise


def step_gold(airflow_run_id: str) -> dict[str, Any]:
    emit_lineage(
        event_type="START",
        step="gold",
        airflow_run_id=airflow_run_id,
        inputs=[
            {"name": "delta://lake/silver/accounts"},
            {"name": "delta://lake/silver/orders"},
            {"name": "delta://lake/silver/credit_requests"},
        ],
        outputs=[
            {"name": "delta://lake/gold/account_facts"},
            {"name": "delta://lake/gold/region_summary"},
        ],
    )

    try:
        con = duckdb.connect()
        for tbl_name in ("accounts", "orders", "credit_requests"):
            tbl, _ = read_delta_arrow(f"silver/{tbl_name}")
            if tbl is None:
                raise ValueError(f"Missing silver table: silver/{tbl_name}")
            con.register(tbl_name, tbl)

        # Definition (documented in docs/DATA-DEFINITIONS.md):
        # confirmed_order_count & confirmed_total_vnd include orders with status IN ('confirmed', 'paid').
        # open_credit_requests counts credit_requests with status = 'submitted'.
        account_facts_tbl = con.execute(
            """
            WITH order_agg AS (
                SELECT
                    account_id,
                    CAST(COUNT(*) FILTER (WHERE status IN ('confirmed', 'paid')) AS INTEGER) AS confirmed_order_count,
                    CAST(COALESCE(SUM(amount_vnd) FILTER (WHERE status IN ('confirmed', 'paid')), 0) AS BIGINT) AS confirmed_total_vnd
                FROM orders
                GROUP BY account_id
            ),
            cr_agg AS (
                SELECT
                    account_id,
                    CAST(COUNT(*) FILTER (WHERE status = 'submitted') AS INTEGER) AS open_credit_requests
                FROM credit_requests
                GROUP BY account_id
            )
            SELECT
                a.id AS account_id,
                a.display_name,
                a.region,
                a.segment,
                a.status,
                CAST(a.credit_vnd AS BIGINT) AS credit_vnd,
                CAST(COALESCE(o.confirmed_order_count, 0) AS INTEGER) AS confirmed_order_count,
                CAST(COALESCE(o.confirmed_total_vnd, 0) AS BIGINT) AS confirmed_total_vnd,
                CAST(COALESCE(c.open_credit_requests, 0) AS INTEGER) AS open_credit_requests,
                a.updated_at
            FROM accounts a
            LEFT JOIN order_agg o ON a.id = o.account_id
            LEFT JOIN cr_agg c ON a.id = c.account_id
            ORDER BY a.id
            """
        ).fetch_arrow_table()

        con.register("account_facts", account_facts_tbl)

        region_summary_tbl = con.execute(
            """
            SELECT
                region,
                CAST(COUNT(*) AS INTEGER) AS account_count,
                CAST(COUNT(*) FILTER (WHERE status = 'active') AS INTEGER) AS active_account_count,
                CAST(COALESCE(SUM(credit_vnd), 0) AS BIGINT) AS total_credit_vnd,
                CAST(COALESCE(SUM(confirmed_order_count), 0) AS INTEGER) AS confirmed_order_count,
                CAST(COALESCE(SUM(confirmed_total_vnd), 0) AS BIGINT) AS confirmed_total_vnd,
                CAST(COALESCE(SUM(open_credit_requests), 0) AS INTEGER) AS open_credit_requests
            FROM account_facts
            GROUP BY region
            ORDER BY region
            """
        ).fetch_arrow_table()

        con.close()

        af_ver = write_delta_arrow("gold/account_facts", account_facts_tbl, mode="overwrite")
        rs_ver = write_delta_arrow("gold/region_summary", region_summary_tbl, mode="overwrite")

        emit_lineage(
            event_type="COMPLETE",
            step="gold",
            airflow_run_id=airflow_run_id,
            outputs=[
                {"name": "delta://lake/gold/account_facts", "facets": {"deltaVersion": af_ver}},
                {"name": "delta://lake/gold/region_summary", "facets": {"deltaVersion": rs_ver}},
            ],
            row_count=account_facts_tbl.num_rows,
            extra={
                "account_facts_rows": account_facts_tbl.num_rows,
                "account_facts_version": af_ver,
                "region_summary_rows": region_summary_tbl.num_rows,
                "region_summary_version": rs_ver,
            },
        )
        return {
            "step": "gold",
            "changed": True,
            "gold_version": af_ver,
            "account_facts_rows": account_facts_tbl.num_rows,
            "region_summary_rows": region_summary_tbl.num_rows,
        }
    except Exception as exc:
        emit_lineage(
            event_type="FAIL",
            step="gold",
            airflow_run_id=airflow_run_id,
            error_message=str(exc),
        )
        raise


def step_publish(airflow_run_id: str) -> dict[str, Any]:
    emit_lineage(
        event_type="START",
        step="publish",
        airflow_run_id=airflow_run_id,
        inputs=[{"name": "delta://lake/gold/account_facts"}],
        outputs=[
            {"name": "postgres://capstone/serving.account_features"},
            {"name": "s3://lake/manifests/latest.json"},
        ],
    )

    try:
        af_tbl, af_ver = read_delta_arrow("gold/account_facts")
        if af_tbl is None or af_ver is None:
            raise ValueError("gold/account_facts does not exist")

        rows = af_tbl.to_pylist()
        now_ts = time.time()
        now_iso = _utc_now_iso()

        # Estimate CDC delay from latest bronze source_ms
        cdc_delay_seconds = 0.0
        bronze_tbl, _ = read_delta_arrow("bronze/cdc")
        if bronze_tbl is not None and bronze_tbl.num_rows > 0:
            con = duckdb.connect()
            con.register("bronze_cdc", bronze_tbl)
            max_source_ms = con.execute("SELECT MAX(source_ms) FROM bronze_cdc").fetchone()[0]
            con.close()
            if max_source_ms is not None:
                cdc_delay_seconds = max(0.0, round(now_ts - (float(max_source_ms) / 1000.0), 3))

        # Single Postgres transaction: sync serving.account_features (upsert active + delete removed)
        with psycopg.connect(settings.ingest_db_dsn) as conn:
            with conn.cursor() as cur:
                current_ids = [r["account_id"] for r in rows]
                if current_ids:
                    cur.execute(
                        "DELETE FROM serving.account_features WHERE NOT (account_id = ANY(%s))",
                        (current_ids,),
                    )
                else:
                    cur.execute("DELETE FROM serving.account_features")

                cur.executemany(
                    """
                    INSERT INTO serving.account_features (
                        account_id, display_name, region, segment, status, credit_vnd,
                        confirmed_order_count, confirmed_total_vnd, open_credit_requests,
                        gold_version, updated_at
                    ) VALUES (
                        %(account_id)s, %(display_name)s, %(region)s, %(segment)s, %(status)s, %(credit_vnd)s,
                        %(confirmed_order_count)s, %(confirmed_total_vnd)s, %(open_credit_requests)s,
                        %(gold_version)s, %(updated_at)s
                    )
                    ON CONFLICT (account_id) DO UPDATE SET
                        display_name = EXCLUDED.display_name,
                        region = EXCLUDED.region,
                        segment = EXCLUDED.segment,
                        status = EXCLUDED.status,
                        credit_vnd = EXCLUDED.credit_vnd,
                        confirmed_order_count = EXCLUDED.confirmed_order_count,
                        confirmed_total_vnd = EXCLUDED.confirmed_total_vnd,
                        open_credit_requests = EXCLUDED.open_credit_requests,
                        gold_version = EXCLUDED.gold_version,
                        updated_at = EXCLUDED.updated_at
                    """,
                    [{**r, "gold_version": af_ver, "updated_at": now_iso} for r in rows],
                )
            conn.commit()

        manifest = {
            "gold_version": af_ver,
            "published_at": now_iso,
            "published_seconds": round(now_ts, 3),
            "cdc_delay_seconds": cdc_delay_seconds,
            "account_count": len(rows),
            "airflow_run_id": airflow_run_id,
        }
        put_json("manifests/latest.json", manifest)

        PIPELINE_GOLD_VERSION.set(af_ver)
        PIPELINE_PUBLISHED_SECONDS.set(now_ts)
        PIPELINE_CDC_DELAY_SECONDS.set(cdc_delay_seconds)

        emit_lineage(
            event_type="COMPLETE",
            step="publish",
            airflow_run_id=airflow_run_id,
            outputs=[
                {"name": "postgres://capstone/serving.account_features"},
                {"name": "s3://lake/manifests/latest.json"},
            ],
            row_count=len(rows),
            extra=manifest,
        )
        return {"step": "publish", "changed": True, **manifest}
    except Exception as exc:
        emit_lineage(
            event_type="FAIL",
            step="publish",
            airflow_run_id=airflow_run_id,
            error_message=str(exc),
        )
        raise


def get_publication() -> dict[str, Any]:
    manifest = get_json("manifests/latest.json")
    if manifest is None:
        return {
            "gold_version": None,
            "published_at": None,
            "cdc_delay_seconds": None,
            "account_count": 0,
        }
    return manifest


def get_account_fact(account_id: str) -> dict[str, Any] | None:
    manifest = get_publication()
    gold_version = manifest.get("gold_version")
    af_tbl, af_ver = read_delta_arrow("gold/account_facts")
    if af_tbl is None:
        return None
    con = duckdb.connect()
    con.register("account_facts", af_tbl)
    row = con.execute("SELECT * FROM account_facts WHERE account_id = ?", [account_id]).fetchone()
    cols = [d[0] for d in con.description] if con.description else []
    con.close()
    if row is None:
        return None
    rec = dict(zip(cols, row))
    rec["gold_version"] = gold_version if gold_version is not None else af_ver
    return rec


def get_region_summary() -> dict[str, Any]:
    manifest = get_publication()
    rs_tbl, rs_ver = read_delta_arrow("gold/region_summary")
    rows = rs_tbl.to_pylist() if rs_tbl is not None else []
    return {
        "gold_version": manifest.get("gold_version") if manifest.get("gold_version") is not None else rs_ver,
        "regions": rows,
    }
