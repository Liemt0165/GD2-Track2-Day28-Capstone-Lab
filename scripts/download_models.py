#!/usr/bin/env python3
"""Download the 384-dim multilingual embedding model into ./models for offline vllm-embedding."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_MODEL = os.environ.get(
    "EMBED_MODEL_NAME",
    "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2",
)


def is_model_ready(target_dir: Path) -> bool:
    """Return True when config.json and model weights exist locally."""
    has_config = (target_dir / "config.json").is_file()
    has_weights = (target_dir / "model.safetensors").is_file() or (
        target_dir / "pytorch_model.bin"
    ).is_file()
    return has_config and has_weights


def download_with_local_hub(repo_id: str, target_dir: Path) -> bool:
    """Try downloading via locally installed huggingface_hub if available."""
    try:
        from huggingface_hub import snapshot_download  # type: ignore
    except ImportError:
        return False

    print(f"[models] Downloading {repo_id} via local huggingface_hub -> {target_dir}")
    snapshot_download(repo_id=repo_id, local_dir=str(target_dir))
    return True


def download_with_docker(repo_id: str, target_dir: Path) -> None:
    """Download model inside an ephemeral python container so host needs no pip packages."""
    target_dir.mkdir(parents=True, exist_ok=True)
    host_models_root = str((ROOT / "models").resolve())
    rel_sub = target_dir.relative_to(ROOT / "models").as_posix()
    py_cmd = (
        "pip install --no-cache-dir -q huggingface_hub && "
        f"python -c \"from huggingface_hub import snapshot_download; "
        f"snapshot_download(repo_id='{repo_id}', local_dir='/models/{rel_sub}')\""
    )
    cmd = [
        "docker",
        "run",
        "--rm",
        "-v",
        f"{host_models_root}:/models",
        "python:3.12-slim",
        "sh",
        "-c",
        py_cmd,
    ]
    print(f"[models] Downloading {repo_id} via Docker python:3.12-slim -> {target_dir}")
    subprocess.run(cmd, check=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()

    local_name = args.model.split("/")[-1]
    target_dir = ROOT / "models" / local_name

    if not args.force and is_model_ready(target_dir):
        print(f"[models] Already present at {target_dir}; skipping download.")
        return 0

    target_dir.mkdir(parents=True, exist_ok=True)
    if not download_with_local_hub(args.model, target_dir):
        download_with_docker(args.model, target_dir)

    if not is_model_ready(target_dir):
        print(f"[models] ERROR: model files missing in {target_dir}", file=sys.stderr)
        return 1

    print(f"[models] Ready: {target_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
