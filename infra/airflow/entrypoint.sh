#!/usr/bin/env bash
set -euo pipefail

ROLE="${AIRFLOW_ROLE:-webserver}"

if [ "${ROLE}" = "webserver" ]; then
  echo "[airflow-entrypoint] Running idempotent DB migration..."
  airflow db migrate

  echo "[airflow-entrypoint] Ensuring admin user exists..."
  airflow users create \
    --username admin \
    --firstname Admin \
    --lastname Day28 \
    --role Admin \
    --email admin@vin-day28.local \
    --password "${AIRFLOW_ADMIN_PASSWORD}" || true

  echo "[airflow-entrypoint] Starting Airflow webserver..."
  exec airflow webserver
else
  echo "[airflow-entrypoint] Waiting for Airflow metadata DB to be migrated..."
  for i in $(seq 1 30); do
    if airflow db check >/dev/null 2>&1; then
      break
    fi
    sleep 2
  done
  echo "[airflow-entrypoint] Starting Airflow scheduler..."
  exec airflow scheduler
fi
