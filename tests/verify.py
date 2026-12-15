#!/usr/bin/env python3
"""Checkpoint verification script (CP1-CP6) matching guides/PHASES.md."""

from __future__ import annotations

import argparse
import base64
import subprocess
import sys
from typing import Callable

from _common import ROOT, http_json, load_env, login, psql_query


def check_cp1(env: dict[str, str]) -> list[str]:
    errors: list[str] = []

    # Postgres + pgvector
    try:
        pg_user = env.get("PG_ADMIN_USER", "postgres")
        subprocess.run(
            ["docker", "compose", "exec", "-T", "postgres", "pg_isready", "-U", pg_user],
            cwd=ROOT,
            check=True,
            capture_output=True,
        )
        ext = psql_query("SELECT extname FROM pg_extension WHERE extname='vector';", env=env)
        if ext != "vector":
            errors.append(f"CP1: pgvector extension missing (got {ext!r})")
    except Exception as exc:
        errors.append(f"CP1: postgres check failed: {exc}")

    # MinIO live
    status, _ = http_json("GET", "http://127.0.0.1:28103/minio/health/live")
    if status != 200:
        errors.append(f"CP1: MinIO health expected 200, got {status}")

    # Qdrant auth required + collections reachable with api-key
    status_no_key, _ = http_json("GET", "http://127.0.0.1:28107/collections")
    if status_no_key not in (401, 403):
        errors.append(f"CP1: Qdrant without api-key should reject (401/403), got {status_no_key}")
    qdrant_key = env.get("QDRANT_API_KEY", "")
    status_key, _ = http_json(
        "GET",
        "http://127.0.0.1:28107/collections",
        headers={"api-key": qdrant_key},
    )
    if status_key != 200:
        errors.append(f"CP1: Qdrant with api-key expected 200, got {status_key}")

    # LiteLLM liveliness, metrics, bad key 401, embed 384d, llm chat
    status_live, _ = http_json("GET", "http://127.0.0.1:28108/health/liveliness")
    if status_live != 200:
        errors.append(f"CP1: LiteLLM liveliness expected 200, got {status_live}")

    litellm_key = env.get("LITELLM_MASTER_KEY", "")
    status_bad, _ = http_json(
        "POST",
        "http://127.0.0.1:28108/v1/embeddings",
        {"model": "embed", "input": ["ping"]},
        headers={"Authorization": "Bearer invalid-key"},
    )
    if status_bad != 401:
        errors.append(f"CP1: LiteLLM bad key expected 401, got {status_bad}")

    status_metrics, metrics_body = http_json(
        "GET",
        "http://127.0.0.1:28108/metrics/",
        headers={"Authorization": f"Bearer {litellm_key}"},
    )
    if status_metrics != 200 or "litellm_" not in str(metrics_body):
        errors.append(f"CP1: LiteLLM /metrics/ check failed (status={status_metrics})")

    status_emb, emb_data = http_json(
        "POST",
        "http://127.0.0.1:28108/v1/embeddings",
        {"model": "embed", "input": ["kiem tra embedding"]},
        headers={"Authorization": f"Bearer {litellm_key}"},
        timeout=60,
    )
    if status_emb != 200 or not isinstance(emb_data, dict):
        errors.append(f"CP1: LiteLLM embed failed (status={status_emb}, body={emb_data})")
    else:
        vec = emb_data.get("data", [{}])[0].get("embedding", [])
        if len(vec) != 384:
            errors.append(f"CP1: embed dimension expected 384, got {len(vec)}")

    return errors


def check_cp2(env: dict[str, str]) -> list[str]:
    errors: list[str] = []
    try:
        acc = int(psql_query("SELECT count(*) FROM crm.accounts;", env=env))
        orders = int(psql_query("SELECT count(*) FROM erp.orders;", env=env))
        reqs = int(psql_query("SELECT count(*) FROM erp.credit_requests;", env=env))
        if acc < 200 or orders < 2000 or reqs < 300:
            errors.append(
                f"CP2: row counts below spec (accounts={acc}, orders={orders}, credit_requests={reqs})"
            )
    except Exception as exc:
        errors.append(f"CP2: DB row count check failed: {exc}")

    status, conns = http_json("GET", "http://127.0.0.1:28115/connectors")
    if status != 200 or not isinstance(conns, list) or not conns:
        errors.append(f"CP2: Debezium connectors missing (status={status}, body={conns})")
    else:
        c_status, c_info = http_json("GET", f"http://127.0.0.1:28115/connectors/{conns[0]}/status")
        state = (c_info or {}).get("connector", {}).get("state") if isinstance(c_info, dict) else None
        if c_status != 200 or state != "RUNNING":
            errors.append(f"CP2: Debezium connector not RUNNING (status={c_status}, info={c_info})")

    return errors


def check_cp3(env: dict[str, str]) -> list[str]:
    errors: list[str] = []
    headers = {"Authorization": f"Bearer {env.get('PIPELINE_TOKEN', '')}"}

    for path in ("/health", "/publication", "/tables", "/lineage/events?limit=5"):
        st, body = http_json("GET", f"http://127.0.0.1:28116{path}", headers=headers)
        if st != 200:
            errors.append(f"CP3: pipeline {path} expected 200, got {st} ({body})")
        elif path == "/publication" and (
            not isinstance(body, dict)
            or body.get("gold_version") is None
            or int(body.get("gold_version")) < 0
        ):
            errors.append(f"CP3: gold_version invalid in /publication: {body}")

    st_af, _ = http_json("GET", "http://127.0.0.1:28102/health")
    if st_af != 200:
        errors.append(f"CP3: Airflow /health expected 200, got {st_af}")

    st_qd, qd_body = http_json(
        "GET",
        "http://127.0.0.1:28107/collections/docs",
        headers={"api-key": env.get("QDRANT_API_KEY", "")},
    )
    if st_qd != 200 or not isinstance(qd_body, dict):
        errors.append(f"CP3: Qdrant collection 'docs' missing (status={st_qd}, body={qd_body})")
    else:
        points = qd_body.get("result", {}).get("points_count", 0)
        if points < 40:
            errors.append(f"CP3: Qdrant 'docs' expected >= 40 points, got {points}")

    return errors


def _issue_jwt_stdlib(secret: str, sub: str, role: str, ttl: int = 120) -> str:
    import hashlib
    import hmac
    import json
    import time

    def b64u(raw: bytes) -> str:
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

    now = int(time.time())
    hdr = b64u(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    pld = b64u(
        json.dumps(
            {"iss": "vin-day28", "sub": sub, "role": role, "iat": now, "exp": now + ttl},
            separators=(",", ":"),
        ).encode()
    )
    msg = f"{hdr}.{pld}".encode("ascii")
    sig = b64u(hmac.new(secret.encode("utf-8"), msg, hashlib.sha256).digest())
    return f"{hdr}.{pld}.{sig}"


def check_cp4(env: dict[str, str]) -> list[str]:
    errors: list[str] = []
    for name, port in (("mcp-data", 28112), ("mcp-knowledge", 28113), ("mcp-actions", 28114)):
        st, _ = http_json("GET", f"http://127.0.0.1:{port}/health")
        if st != 200:
            errors.append(f"CP4: {name} /health expected 200, got {st}")

    st_card, card = http_json("GET", "http://127.0.0.1:28111/.well-known/agent-card.json")
    if st_card != 200 or not isinstance(card, dict):
        errors.append(f"CP4: A2A agent card failed (status={st_card}, body={card})")

    st_a2a_noauth, _ = http_json("POST", "http://127.0.0.1:28111/", {"jsonrpc": "2.0", "id": "1"})
    if st_a2a_noauth not in (401, 403):
        errors.append(f"CP4: A2A POST without token expected 401/403, got {st_a2a_noauth}")

    jwt_secret = env.get("JWT_SECRET", "")
    if jwt_secret:
        viewer_tok = _issue_jwt_stdlib(jwt_secret, "verify-viewer", "viewer")
        mcp_headers = {
            "Authorization": f"Bearer {viewer_tok}",
            "Accept": "application/json, text/event-stream",
        }
        st_list, list_body = http_json(
            "POST",
            "http://127.0.0.1:28112/mcp",
            {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
            headers=mcp_headers,
        )
        if st_list != 200 or "read_crm" not in str(list_body):
            errors.append(f"CP4: mcp-data tools/list failed (status={st_list}, body={list_body})")

        st_call, call_body = http_json(
            "POST",
            "http://127.0.0.1:28112/mcp",
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "read_erp", "arguments": {"kind": "orders", "limit": 1}},
            },
            headers=mcp_headers,
        )
        is_denied = st_call == 403 or (
            isinstance(call_body, dict) and call_body.get("result", {}).get("isError") is True
        )
        if not is_denied:
            errors.append(f"CP4: viewer calling read_erp directly on mcp-data should deny, got {st_call} {call_body}")

    return errors


def check_cp5(env: dict[str, str]) -> list[str]:
    errors: list[str] = []
    st, _ = http_json("GET", "http://127.0.0.1:28101/health")
    if st != 200:
        errors.append(f"CP5: agent-api /health expected 200, got {st}")
        return errors

    try:
        viewer_tok = login("viewer", env.get("VIEWER_PASSWORD", ""))
        st_v, _ = http_json(
            "POST",
            "http://127.0.0.1:28101/tools/call",
            {"tool": "read_erp", "args": {"kind": "orders", "limit": 1}},
            headers={"Authorization": f"Bearer {viewer_tok}"},
        )
        if st_v != 403:
            errors.append(f"CP5: viewer calling read_erp via /tools/call expected 403, got {st_v}")

        tok = login("analyst", env.get("ANALYST_PASSWORD", ""))
        st_p, probe = http_json(
            "GET",
            "http://127.0.0.1:28101/sandbox/probe",
            headers={"Authorization": f"Bearer {tok}"},
        )
        if st_p != 200 or not isinstance(probe, dict) or "runtime" not in probe:
            errors.append(f"CP5: /sandbox/probe invalid (status={st_p}, body={probe})")
    except Exception as exc:
        errors.append(f"CP5: agent-api checks failed: {exc}")

    return errors


def check_cp6(env: dict[str, str]) -> list[str]:
    errors: list[str] = []
    st_t, targets = http_json("GET", "http://127.0.0.1:28106/api/v1/targets")
    if st_t != 200 or not isinstance(targets, dict):
        errors.append(f"CP6: Prometheus /api/v1/targets failed ({st_t})")
    else:
        active = targets.get("data", {}).get("activeTargets", [])
        up_count = sum(1 for t in active if t.get("health") == "up")
        if len(active) < 10 or up_count < 10:
            down_jobs = [t.get("labels", {}).get("job") for t in active if t.get("health") != "up"]
            errors.append(f"CP6: Prometheus expected 10/10 up, got {up_count}/{len(active)} (down={down_jobs})")

    st_r, rules = http_json("GET", "http://127.0.0.1:28106/api/v1/rules")
    if st_r != 200 or not isinstance(rules, dict):
        errors.append(f"CP6: Prometheus /api/v1/rules failed ({st_r})")
    else:
        rule_names = {
            r.get("name")
            for g in rules.get("data", {}).get("groups", [])
            for r in g.get("rules", [])
        }
        for required in ("PipelineStalled", "PipelineErrors", "ScrapeDown"):
            if required not in rule_names:
                errors.append(f"CP6: missing SLO alert rule {required}")

    st_g, _ = http_json("GET", "http://127.0.0.1:28105/api/health")
    if st_g != 200:
        errors.append(f"CP6: Grafana /api/health expected 200, got {st_g}")
    else:
        creds = base64.b64encode(
            f"{env.get('GRAFANA_ADMIN_USER', 'admin')}:{env.get('GRAFANA_ADMIN_PASSWORD', '')}".encode()
        ).decode()
        st_d, _ = http_json(
            "GET",
            "http://127.0.0.1:28105/api/dashboards/uid/capstone-day28",
            headers={"Authorization": f"Basic {creds}"},
        )
        if st_d != 200:
            errors.append(f"CP6: Grafana dashboard capstone-day28 missing (status={st_d})")

    st_lf, _ = http_json("GET", "http://127.0.0.1:28109/api/public/health")
    if st_lf != 200:
        errors.append(f"CP6: Langfuse /api/public/health expected 200, got {st_lf}")

    return errors


CHECKS: dict[str, Callable[[dict[str, str]], list[str]]] = {
    "1": check_cp1,
    "2": check_cp2,
    "3": check_cp3,
    "4": check_cp4,
    "5": check_cp5,
    "6": check_cp6,
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cp", default="all", choices=["all", "1", "2", "3", "4", "5", "6"])
    args = parser.parse_args()

    env = load_env()
    if not env:
        print("[verify] ERROR: .env not found. Run scripts/init_env.py first.", file=sys.stderr)
        return 1

    selected = list(CHECKS.keys()) if args.cp == "all" else [args.cp]
    all_errors: list[str] = []
    for cp in selected:
        errs = CHECKS[cp](env)
        if errs:
            print(f"[FAIL] CP{cp}:")
            for e in errs:
                print(f"  - {e}")
            all_errors.extend(errs)
        else:
            print(f"[PASS] CP{cp}")

    return 1 if all_errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
