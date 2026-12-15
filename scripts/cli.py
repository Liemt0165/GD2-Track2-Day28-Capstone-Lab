#!/usr/bin/env python3
"""Cross-platform CLI runner mirroring Makefile targets for Windows/PowerShell users."""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ALL_PROFILES = ["--profile", "core", "--profile", "data", "--profile", "agents", "--profile", "observability"]


def run(cmd: list[str]) -> int:
    print(f"+ {' '.join(cmd)}")
    proc = subprocess.run(cmd, cwd=ROOT)
    return proc.returncode


def up_profiles(profiles: list[str], timeout: int) -> int:
    if run([sys.executable, "scripts/init_env.py"]) != 0:
        return 1
    if any(p in profiles for p in ("core", "data", "agents")):
        if run([sys.executable, "scripts/download_models.py"]) != 0:
            return 1
    p_args = [item for p in profiles for item in ("--profile", p)]
    if run(["docker", "compose", *p_args, "up", "-d", "--build"]) != 0:
        return 1
    wait_args = [item for p in profiles for item in ("--profile", p)]
    return run([sys.executable, "scripts/wait_healthy.py", *wait_args, "--timeout", str(timeout)])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=["init-env", "models", "up", "up-core", "up-data", "up-agents", "up-obs", "verify", "test", "stop", "status", "clean"],
    )
    parser.add_argument("extra", nargs="*")
    args = parser.parse_args()

    actions = {
        "init-env": lambda: run([sys.executable, "scripts/init_env.py"]),
        "models": lambda: run([sys.executable, "scripts/download_models.py"]),
        "up": lambda: up_profiles(["core", "data", "agents", "observability"], 360),
        "up-core": lambda: up_profiles(["core"], 180),
        "up-data": lambda: up_profiles(["core", "data"], 240),
        "up-agents": lambda: up_profiles(["core", "agents"], 300),
        "up-obs": lambda: up_profiles(["observability"], 180),
        "verify": lambda: run([sys.executable, "tests/verify.py", *args.extra]),
        "test": lambda: run([sys.executable, "tests/acceptance_test.py", *args.extra]),
        "stop": lambda: run(["docker", "compose", *ALL_PROFILES, "stop"]),
        "status": lambda: run(["docker", "compose", *ALL_PROFILES, "ps"]),
        "clean": lambda: run(["docker", "compose", *ALL_PROFILES, "down", "-v"]),
    }
    return actions[args.action]()


if __name__ == "__main__":
    raise SystemExit(main())
