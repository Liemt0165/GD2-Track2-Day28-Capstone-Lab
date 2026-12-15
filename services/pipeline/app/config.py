from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    pipeline_token: str
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    lake_bucket: str
    kafka_bootstrap: str
    ingest_db_dsn: str
    litellm_url: str
    litellm_api_key: str
    qdrant_url: str
    qdrant_api_key: str
    docs_path: Path
    contract_path: Path
    kafka_max_batch: int
    kafka_poll_timeout_s: float


def load_settings() -> Settings:
    pg_host = os.environ.get("PG_HOST", "postgres")
    pg_port = os.environ.get("PG_PORT", "5432")
    pg_db = os.environ.get("PG_DB", "capstone")
    ingest_pw = os.environ.get("INGEST_DB_PASSWORD", "")
    default_dsn = f"postgresql://ingest:{ingest_pw}@{pg_host}:{pg_port}/{pg_db}"

    minio_access = (
        os.environ.get("MINIO_ACCESS_KEY")
        or os.environ.get("MINIO_ROOT_USER")
        or "minioadmin"
    )
    minio_secret = (
        os.environ.get("MINIO_SECRET_KEY")
        or os.environ.get("MINIO_ROOT_PASSWORD")
        or ""
    )
    kafka_bootstrap = (
        os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
        or os.environ.get("KAFKA_BOOTSTRAP")
        or "kafka:9092"
    )
    litellm_key = (
        os.environ.get("LITELLM_API_KEY")
        or os.environ.get("LITELLM_PIPELINE_KEY")
        or os.environ.get("LITELLM_MASTER_KEY")
        or ""
    )

    return Settings(
        pipeline_token=os.environ.get("PIPELINE_TOKEN", ""),
        minio_endpoint=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        minio_access_key=minio_access,
        minio_secret_key=minio_secret,
        lake_bucket=os.environ.get("LAKE_BUCKET", "lake"),
        kafka_bootstrap=kafka_bootstrap,
        ingest_db_dsn=os.environ.get("INGEST_DB_DSN", default_dsn),
        litellm_url=os.environ.get("LITELLM_URL", "http://litellm:4000").rstrip("/"),
        litellm_api_key=litellm_key,
        qdrant_url=os.environ.get("QDRANT_URL", "http://qdrant:6333").rstrip("/"),
        qdrant_api_key=os.environ.get("QDRANT_API_KEY", ""),
        docs_path=Path(os.environ.get("DOCS_PATH", "/app/data/generated/documents.json")),
        contract_path=Path(os.environ.get("CONTRACT_PATH", "/app/contracts/silver_contract.yaml")),
        kafka_max_batch=int(os.environ.get("KAFKA_MAX_BATCH", "5000")),
        kafka_poll_timeout_s=float(os.environ.get("KAFKA_POLL_TIMEOUT_S", "2.0")),
    )


settings = load_settings()
