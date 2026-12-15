#!/usr/bin/env python3
"""Idempotent initializer for .env and .llm.env from .env.example."""

from __future__ import annotations

import base64
import os
import secrets
import stat
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_EXAMPLE = ROOT / ".env.example"
ENV_FILE = ROOT / ".env"
LLM_ENV_FILE = ROOT / ".llm.env"

SECRET_HINTS = ("PASSWORD", "SECRET", "KEY", "TOKEN", "SALT")


def generate_value(key: str) -> str:
    """Generate a cryptographically random secret matching the expected format."""
    if key == "AIRFLOW_FERNET_KEY":
        return base64.urlsafe_b64encode(os.urandom(32)).decode("ascii")
    if key == "LANGFUSE_ENCRYPTION_KEY":
        return secrets.token_hex(32)
    if key == "LANGFUSE_INIT_PROJECT_PUBLIC_KEY":
        return f"pk-lf-{secrets.token_hex(16)}"
    if key == "LANGFUSE_INIT_PROJECT_SECRET_KEY":
        return f"sk-lf-{secrets.token_hex(16)}"
    if key.startswith("LITELLM_") and key.endswith("_KEY") and key != "LITELLM_SALT_KEY":
        return f"sk-vin-{secrets.token_hex(16)}"
    return secrets.token_hex(16)


def parse_existing(path: Path) -> dict[str, str]:
    """Read existing KEY=VALUE entries without modifying comments or order."""
    existing: dict[str, str] = {}
    if not path.exists():
        return existing
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        existing[k.strip()] = v.strip()
    return existing


def set_owner_only_permissions(path: Path) -> None:
    """Restrict file permissions to 0600 on POSIX systems."""
    try:
        os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
    except OSError:
        pass


def main() -> int:
    if not ENV_EXAMPLE.exists():
        raise FileNotFoundError(f"Missing {ENV_EXAMPLE}")

    existing = parse_existing(ENV_FILE)
    out_lines: list[str] = []
    generated_count = 0

    for raw_line in ENV_EXAMPLE.read_text(encoding="utf-8").splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#") or "=" not in raw_line:
            out_lines.append(raw_line)
            continue

        key, default_val = raw_line.split("=", 1)
        key = key.strip()
        default_val = default_val.strip()

        current_val = existing.get(key, "")
        if current_val:
            final_val = current_val
        elif default_val:
            final_val = default_val
        elif any(hint in key for hint in SECRET_HINTS):
            final_val = generate_value(key)
            generated_count += 1
        else:
            final_val = ""

        out_lines.append(f"{key}={final_val}")

    ENV_FILE.write_text("\n".join(out_lines) + "\n", encoding="utf-8", newline="\n")
    set_owner_only_permissions(ENV_FILE)
    print(f"[init-env] Wrote {ENV_FILE.name} (generated {generated_count} new secrets).")

    if not LLM_ENV_FILE.exists():
        LLM_ENV_FILE.write_text(
            "# Dien API key va ten model cua nhom vao day (KHONG commit)\n"
            "LLM_API_KEY=\n"
            "LLM_MODEL=\n",
            encoding="utf-8",
            newline="\n",
        )
        set_owner_only_permissions(LLM_ENV_FILE)
        print("[init-env] Created .llm.env template. Remember to fill LLM_API_KEY and LLM_MODEL!")
    else:
        set_owner_only_permissions(LLM_ENV_FILE)
        llm_vars = parse_existing(LLM_ENV_FILE)
        if not llm_vars.get("LLM_API_KEY") or not llm_vars.get("LLM_MODEL"):
            print("[init-env] Warning: .llm.env exists but LLM_API_KEY or LLM_MODEL is empty.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
