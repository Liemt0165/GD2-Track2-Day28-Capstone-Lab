#!/bin/sh
set -eu

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
CONNECTOR_NAME="${CONNECTOR_NAME:-capstone-pg-cdc}"
CONFIG_TEMPLATE="${CONFIG_TEMPLATE:-/debezium/connector-capstone.json}"
CDC_PASSWORD="${CDC_PASSWORD:?CDC_PASSWORD is required}"

echo "Waiting for Debezium Connect at ${CONNECT_URL}..."
i=0
while [ "$i" -lt 60 ]; do
  if curl -fsS "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
    break
  fi
  i=$((i + 1))
  sleep 2
done

if ! curl -fsS "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
  echo "ERROR: Debezium Connect did not become ready in time." >&2
  exit 1
fi

TMP_CFG="$(mktemp)"
trap 'rm -f "${TMP_CFG}" /tmp/register_resp.json' EXIT

# Escape & and | in password for safe sed replacement (POSIX sh)
ESCAPED_PW="$(printf '%s' "${CDC_PASSWORD}" | sed 's/[&|\\]/\\&/g')"
sed "s|__CDC_PASSWORD__|${ESCAPED_PW}|g" "${CONFIG_TEMPLATE}" > "${TMP_CFG}"

echo "Registering/updating Debezium connector '${CONNECTOR_NAME}'..."
HTTP_CODE="$(curl -sS -o /tmp/register_resp.json -w "%{http_code}" \
  -X PUT \
  -H "Content-Type: application/json" \
  --data-binary "@${TMP_CFG}" \
  "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config")"

if [ "${HTTP_CODE}" -lt 200 ] || [ "${HTTP_CODE}" -ge 300 ]; then
  echo "ERROR: Failed to register connector (HTTP ${HTTP_CODE}):" >&2
  cat /tmp/register_resp.json >&2
  exit 1
fi

echo "Waiting for connector '${CONNECTOR_NAME}' and task 0 to reach RUNNING..."
i=0
while [ "$i" -lt 45 ]; do
  STATUS_JSON="$(curl -fsS "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" 2>/dev/null || true)"
  if printf '%s' "${STATUS_JSON}" | grep -q '"state":"RUNNING"' && printf '%s' "${STATUS_JSON}" | grep -q '"id":0,"state":"RUNNING"'; then
    echo "Connector '${CONNECTOR_NAME}' is RUNNING."
    exit 0
  fi
  i=$((i + 1))
  sleep 2
done

echo "ERROR: Connector '${CONNECTOR_NAME}' did not reach RUNNING state." >&2
curl -sS "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" >&2 || true
exit 1
