#!/usr/bin/env sh
set -eu

# Idempotent MinIO bucket setup: creates lake, artifacts, langfuse buckets.
MINIO_ENDPOINT="${MINIO_ENDPOINT:-http://minio:9000}"
MINIO_ROOT_USER="${MINIO_ROOT_USER:-minioadmin}"
MINIO_ROOT_PASSWORD="${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD is required}"

echo "Waiting for MinIO at ${MINIO_ENDPOINT}..."
until mc alias set local "${MINIO_ENDPOINT}" "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}" >/dev/null 2>&1; do
  sleep 2
done

for bucket in lake artifacts langfuse; do
  mc mb --ignore-existing "local/${bucket}"
  echo "Ensured bucket: ${bucket}"
done

echo "MinIO bucket initialization completed."
