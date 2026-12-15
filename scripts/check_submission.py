#!/usr/bin/env python3
"""Pre-submission hygiene check: git contributors, secret scan, port bindings, and docker stats."""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

SECRET_PATTERNS = [
    re.compile(r"sk-or-[A-Za-z0-9_-]{10,}"),
    re.compile(r"sk-ant-[A-Za-z0-9_-]{10,}"),
    re.compile(r"sk-proj-[A-Za-z0-9_-]{10,}"),
    re.compile(r"BEGIN (RSA|EC|OPENSSH|PRIVATE) KEY"),
    re.compile(r"password\s*=\s*['\"][^$\s'\"]{6,}['\"]", re.IGNORECASE),
]


def check_git_contributors() -> None:
    proc = subprocess.run(
        ["git", "log", "--format=%an"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    counts: dict[str, int] = {}
    for line in proc.stdout.splitlines():
        name = line.strip()
        if name:
            counts[name] = counts.get(name, 0) + 1
    print("=== Git commits by author ===")
    for author, count in sorted(counts.items(), key=lambda x: -x[1]):
        print(f"  {count:4d}  {author}")


def scan_tracked_files_for_secrets() -> int:
    proc = subprocess.run(
        ["git", "ls-files"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    findings = 0
    for rel in proc.stdout.splitlines():
        path = ROOT / rel
        if not path.is_file():
            continue
        if rel.endswith((".png", ".svg", ".jpg", ".ico")):
            continue
        try:
            text = path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        for lineno, line in enumerate(text.splitlines(), 1):
            for pat in SECRET_PATTERNS:
                if pat.search(line):
                    print(f"[SECRET?] {rel}:{lineno}: {line.strip()[:120]}")
                    findings += 1
    print(f"=== Tracked files secret scan: {findings} findings ===")
    return findings


def check_compose_ports() -> int:
    proc = subprocess.run(
        ["docker", "compose", "ps", "--format", "{{.Name}}\t{{.Status}}\t{{.Ports}}"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        return 0
    print("=== Running container ports ===")
    bad_ports = 0
    for line in proc.stdout.splitlines():
        print(f"  {line}")
        if "0.0.0.0:" in line or ":::" in line:
            print(f"  [WARN] Non-loopback port binding detected: {line}")
            bad_ports += 1
    return bad_ports


def print_docker_stats() -> None:
    proc = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    if proc.returncode == 0 and proc.stdout.strip():
        print("=== Docker stats snapshot ===")
        print(proc.stdout.strip())


def main() -> int:
    check_git_contributors()
    secret_hits = scan_tracked_files_for_secrets()
    bad_ports = check_compose_ports()
    print_docker_stats()
    return 1 if (secret_hits > 0 or bad_ports > 0) else 0


if __name__ == "__main__":
    raise SystemExit(main())
