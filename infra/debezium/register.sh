#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
CONNECTOR_NAME="day28-pg-cdc"

echo "[register-cdc] Waiting for Kafka Connect at ${CONNECT_URL}..."
for i in $(seq 1 40); do
  if curl -sf "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

PAYLOAD=$(cat <<EOF
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "tasks.max": "1",
  "database.hostname": "postgres",
  "database.port": "5432",
  "database.user": "cdc",
  "database.password": "${CDC_PASSWORD}",
  "database.dbname": "capstone",
  "topic.prefix": "vin",
  "table.include.list": "crm.accounts,erp.orders,erp.credit_requests",
  "plugin.name": "pgoutput",
  "publication.name": "day28_publication",
  "publication.autocreate.mode": "disabled",
  "slot.name": "day28_slot",
  "snapshot.mode": "initial",
  "tombstones.on.delete": "true",
  "decimal.handling.mode": "string",
  "time.precision.mode": "connect",
  "heartbeat.interval.ms": "30000"
}
EOF
)

echo "[register-cdc] Registering/updating connector ${CONNECTOR_NAME} (idempotent PUT)..."
HTTP_CODE=$(curl -sS -o /tmp/connector_resp.json -w "%{http_code}" \
  -X PUT \
  -H "Content-Type: application/json" \
  --data "${PAYLOAD}" \
  "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config")

if [ "${HTTP_CODE}" != "200" ] && [ "${HTTP_CODE}" != "201" ]; then
  echo "[register-cdc] ERROR: HTTP ${HTTP_CODE}"
  cat /tmp/connector_resp.json
  exit 1
fi

echo "[register-cdc] Waiting for connector ${CONNECTOR_NAME} task to reach RUNNING..."
for i in $(seq 1 30); do
  STATUS_JSON=$(curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true)
  if echo "${STATUS_JSON}" | grep -q '"state":"RUNNING"' && echo "${STATUS_JSON}" | grep -q '"tasks":\[.*"state":"RUNNING"'; then
    echo "[register-cdc] Connector ${CONNECTOR_NAME} is RUNNING."
    exit 0
  fi
  sleep 2
done

echo "[register-cdc] ERROR: Connector did not reach RUNNING state in time:"
curl -sS "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true
exit 1
