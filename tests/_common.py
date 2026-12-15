"""Shared stdlib helpers for verify.py and acceptance_test.py."""

from __future__ import annotations

import json
import subprocess
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent


def load_env(path: Path | None = None) -> dict[str, str]:
    """Load KEY=VALUE pairs from .env without requiring python-dotenv."""
    env_path = path or (ROOT / ".env")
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


def http_json(
    method: str,
    url: str,
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: int = 30,
) -> tuple[int, Any]:
    """Perform an HTTP request using stdlib urllib and return (status_code, parsed_body)."""
    req_headers = {"Accept": "application/json"}
    data: bytes | None = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req_headers["Content-Type"] = "application/json"
    if headers:
        req_headers.update(headers)

    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return resp.status, _try_parse_json(raw)
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        return err.code, _try_parse_json(raw)


def _try_parse_json(raw: str) -> Any:
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


def psql_query(sql: str, db: str = "capstone", env: dict[str, str] | None = None) -> str:
    """Run a single SQL query inside the postgres container and return stripped stdout."""
    env_map = env or load_env()
    pg_user = env_map.get("PG_ADMIN_USER", "postgres")
    cmd = [
        "docker",
        "compose",
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        pg_user,
        "-d",
        db,
        "-At",
        "-F",
        "|",
        "-c",
        sql,
    ]
    proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=True)
    return proc.stdout.strip()


def login(username: str, password: str, base_url: str = "http://127.0.0.1:28101") -> str:
    """Authenticate against agent-api /auth/login and return the JWT access_token."""
    status, data = http_json(
        "POST",
        f"{base_url}/auth/login",
        {"username": username, "password": password},
    )
    if status != 200 or not isinstance(data, dict) or "access_token" not in data:
        raise AssertionError(f"Login failed for {username}: status={status} body={data}")
    return str(data["access_token"])
