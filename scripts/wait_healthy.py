#!/usr/bin/env python3
"""Wait until all started Docker Compose services are healthy/ready (handles one-shot exits, Qdrant, and initial Gold/docs bootstrap)."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ONE_SHOT_SERVICES = {"register-cdc", "litellm-init-keys", "minio-init", "seed-db"}


def load_env() -> dict[str, str]:
    env_path = ROOT / ".env"
    values: dict[str, str] = {}
    if not env_path.exists():
        return values
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        values[k.strip()] = v.strip()
    return values


def list_containers(profiles: list[str]) -> list[dict]:
    cmd = ["docker", "compose"]
    for p in profiles:
        cmd.extend(["--profile", p])
    cmd.extend(["ps", "-a", "--format", "json"])
    proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=True)
    raw = proc.stdout.strip()
    if not raw:
        return []
    if raw.startswith("["):
        return json.loads(raw)
    return [json.loads(line) for line in raw.splitlines() if line.strip()]


def check_qdrant_host() -> bool:
    """Qdrant image has no curl, so verify readiness from localhost:28107."""
    for path in ("/readyz", "/healthz"):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:28107{path}", timeout=2) as resp:
                if resp.status == 200:
                    return True
        except (urllib.error.URLError, TimeoutError):
            continue
    return False


def _http_get_json(url: str, headers: dict[str, str] | None = None) -> tuple[int, dict]:
    req = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, {}
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
        return 0, {}


def _http_post_json(url: str, body: dict, headers: dict[str, str]) -> int:
    data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        method="POST",
        headers={"Content-Type": "application/json", **headers},
    )
    try:
        with urllib.request.urlopen(req, timeout=180) as resp:
            return resp.status
    except urllib.error.HTTPError as err:
        return err.code
    except (urllib.error.URLError, TimeoutError):
        return 0


def bootstrap_initial_data_if_empty(services_present: set[str], deadline: float) -> None:
    """Ensure Gold is published and Qdrant 'docs' is populated on fresh volume startup."""
    if not {"pipeline", "qdrant", "airflow"}.issubset(services_present):
        return

    env = load_env()
    p_headers = {"Authorization": f"Bearer {env.get('PIPELINE_TOKEN', '')}"}
    q_headers = {"api-key": env.get("QDRANT_API_KEY", "")}

    # Check if already populated (idempotent on repeated `make up`)
    st_pub, pub = _http_get_json("http://127.0.0.1:28116/publication", p_headers)
    st_qd, qd = _http_get_json("http://127.0.0.1:28107/collections/docs", q_headers)
    gold_ok = st_pub == 200 and pub.get("gold_version") is not None
    docs_ok = st_qd == 200 and int(qd.get("result", {}).get("points_count", 0)) >= 40
    if gold_ok and docs_ok:
        return

    print("[wait] Fresh data plane detected; bootstrapping initial Gold & Qdrant docs...")
    if not docs_ok:
        # Trigger 10-minute documents_qdrant DAG immediately so Qdrant is ready for `make test`
        subprocess.run(
            ["docker", "compose", "exec", "-T", "airflow", "airflow", "dags", "trigger", "documents_qdrant"],
            cwd=ROOT,
            capture_output=True,
        )

    triggered_cdc = False
    while time.monotonic() < deadline:
        st_pub, pub = _http_get_json("http://127.0.0.1:28116/publication", p_headers)
        st_qd, qd = _http_get_json("http://127.0.0.1:28107/collections/docs", q_headers)
        gold_ok = st_pub == 200 and pub.get("gold_version") is not None
        docs_ok = st_qd == 200 and int(qd.get("result", {}).get("points_count", 0)) >= 40
        if gold_ok and docs_ok:
            print(f"[wait] Data ready (gold_version={pub.get('gold_version')}, qdrant_docs={qd['result']['points_count']}).")
            return

        if not gold_ok and not triggered_cdc:
            subprocess.run(
                ["docker", "compose", "exec", "-T", "airflow", "airflow", "dags", "trigger", "cdc_lakehouse"],
                cwd=ROOT,
                capture_output=True,
            )
            triggered_cdc = True
        elif not gold_ok:
            # Fallback if initial snapshot landed after the first bronze trigger
            for step in ("bronze", "silver", "contract", "gold", "publish"):
                _http_post_json(
                    f"http://127.0.0.1:28116/steps/{step}",
                    {"airflow_run_id": "bootstrap_init"},
                    p_headers,
                )

        if not docs_ok:
            # Fallback in case docs_bronze ran earlier without completing docs_embed
            for step in ("docs_bronze", "docs_silver", "docs_contract", "docs_embed"):
                _http_post_json(
                    f"http://127.0.0.1:28116/steps/{step}",
                    {"airflow_run_id": "bootstrap_docs"},
                    p_headers,
                )

        time.sleep(5)

    raise TimeoutError("Timed out waiting for initial Gold publication and Qdrant docs population.")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=int, default=240)
    parser.add_argument("--profile", action="append", default=[])
    args = parser.parse_args()

    deadline = time.monotonic() + args.timeout
    while True:
        containers = list_containers(args.profile)
        if not containers:
            print("[wait] No containers found.", file=sys.stderr)
            return 1

        pending: list[str] = []
        failed: list[str] = []
        services_present: set[str] = set()

        for c in containers:
            service = c.get("Service") or c.get("Name", "unknown")
            services_present.add(service)
            state = (c.get("State") or "").lower()
            health = (c.get("Health") or "").lower()
            exit_code = c.get("ExitCode", 0)

            if service in ONE_SHOT_SERVICES:
                if state == "exited" and exit_code == 0:
                    continue
                if state == "exited" and exit_code != 0:
                    failed.append(f"{service}(exit={exit_code})")
                else:
                    pending.append(f"{service}({state})")
                continue

            if state == "exited" or state == "dead":
                failed.append(f"{service}(state={state},exit={exit_code})")
                continue

            if state != "running":
                pending.append(f"{service}({state})")
                continue

            if health and health != "healthy":
                pending.append(f"{service}(health={health})")
                continue

            if service == "qdrant" and not check_qdrant_host():
                pending.append("qdrant(host-readyz)")

        if failed:
            print(f"[wait] Failed services: {', '.join(failed)}", file=sys.stderr)
            return 1

        if not pending:
            print(f"[wait] All {len(containers)} services are ready.")
            try:
                bootstrap_initial_data_if_empty(services_present, deadline)
            except TimeoutError as exc:
                print(f"[wait] {exc}", file=sys.stderr)
                return 1
            return 0

        if time.monotonic() >= deadline:
            print(f"[wait] Timeout waiting for: {', '.join(pending)}", file=sys.stderr)
            return 1

        print(f"[wait] Waiting: {', '.join(pending)}")
        time.sleep(5)


if __name__ == "__main__":
    raise SystemExit(main())
