#!/usr/bin/env python3
"""Wait until all started Docker Compose services are healthy/ready (handles one-shot exits & Qdrant)."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request

ONE_SHOT_SERVICES = {"register-cdc", "litellm-init-keys", "minio-init", "seed-db"}


def list_containers(profiles: list[str]) -> list[dict]:
    cmd = ["docker", "compose"]
    for p in profiles:
        cmd.extend(["--profile", p])
    cmd.extend(["ps", "-a", "--format", "json"])
    proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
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

        for c in containers:
            service = c.get("Service") or c.get("Name", "unknown")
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
            return 0

        if time.monotonic() >= deadline:
            print(f"[wait] Timeout waiting for: {', '.join(pending)}", file=sys.stderr)
            return 1

        print(f"[wait] Waiting: {', '.join(pending)}")
        time.sleep(5)


if __name__ == "__main__":
    raise SystemExit(main())
