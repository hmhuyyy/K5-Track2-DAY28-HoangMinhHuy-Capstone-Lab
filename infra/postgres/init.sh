#!/usr/bin/env bash
set -euo pipefail

# Idempotent Postgres initialization script.
# Executed automatically by postgres entrypoint only when PGDATA is empty.
# All credentials come from environment variables (never hardcoded in git).

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v cdc_password="$CDC_PASSWORD" \
  -v ingest_password="$INGEST_DB_PASSWORD" \
  -v app_password="$APP_DB_PASSWORD" \
  -v airflow_password="$AIRFLOW_DB_PASSWORD" \
  -v litellm_password="$LITELLM_DB_PASSWORD" \
  -v langfuse_password="$LANGFUSE_DB_PASSWORD" \
  -v agent_password="$AGENT_DB_PASSWORD" <<'EOSQL'

-- 1. Create least-privilege roles
SELECT format('CREATE ROLE cdc WITH LOGIN REPLICATION PASSWORD %L', :'cdc_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'cdc')\gexec

SELECT format('CREATE ROLE ingest WITH LOGIN PASSWORD %L', :'ingest_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ingest')\gexec

SELECT format('CREATE ROLE agent_app WITH LOGIN PASSWORD %L', :'app_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'agent_app')\gexec

SELECT format('CREATE ROLE airflow WITH LOGIN PASSWORD %L', :'airflow_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'airflow')\gexec

SELECT format('CREATE ROLE litellm WITH LOGIN PASSWORD %L', :'litellm_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'litellm')\gexec

SELECT format('CREATE ROLE langfuse WITH LOGIN PASSWORD %L', :'langfuse_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'langfuse')\gexec

SELECT format('CREATE ROLE agent_state WITH LOGIN PASSWORD %L', :'agent_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'agent_state')\gexec

-- 2. Create databases
SELECT 'CREATE DATABASE capstone' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'capstone')\gexec
SELECT 'CREATE DATABASE airflow OWNER airflow' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec
SELECT 'CREATE DATABASE litellm OWNER litellm' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'litellm')\gexec
SELECT 'CREATE DATABASE langfuse OWNER langfuse' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'langfuse')\gexec
SELECT 'CREATE DATABASE agent OWNER agent_state' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'agent')\gexec

-- 3. Configure capstone DB schemas, tables, pgvector, publication, and grants
\connect capstone

CREATE EXTENSION IF NOT EXISTS vector;

CREATE SCHEMA IF NOT EXISTS crm;
CREATE SCHEMA IF NOT EXISTS erp;
CREATE SCHEMA IF NOT EXISTS serving;

CREATE TABLE IF NOT EXISTS crm.accounts (
    id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    region TEXT NOT NULL,
    segment TEXT NOT NULL CHECK (segment IN ('sme', 'mid', 'enterprise')),
    status TEXT NOT NULL CHECK (status IN ('active', 'paused', 'pending')),
    credit_vnd BIGINT NOT NULL CHECK (credit_vnd >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS erp.orders (
    id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    amount_vnd BIGINT NOT NULL CHECK (amount_vnd >= 0),
    status TEXT NOT NULL CHECK (status IN ('draft', 'confirmed', 'paid')),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS erp.credit_requests (
    id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    requested_vnd BIGINT NOT NULL CHECK (requested_vnd > 0),
    reason TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('submitted', 'approved', 'rejected')),
    idempotency_key TEXT NOT NULL UNIQUE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS serving.account_features (
    account_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    region TEXT NOT NULL,
    segment TEXT NOT NULL,
    status TEXT NOT NULL,
    credit_vnd BIGINT NOT NULL,
    confirmed_order_count INTEGER NOT NULL DEFAULT 0,
    confirmed_total_vnd BIGINT NOT NULL DEFAULT 0,
    open_credit_request_count INTEGER NOT NULL DEFAULT 0,
    gold_version BIGINT NOT NULL DEFAULT 0,
    published_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_account_id ON erp.orders(account_id);
CREATE INDEX IF NOT EXISTS idx_orders_status ON erp.orders(status);
CREATE INDEX IF NOT EXISTS idx_credit_requests_account_id ON erp.credit_requests(account_id);
CREATE INDEX IF NOT EXISTS idx_credit_requests_status ON erp.credit_requests(status);
CREATE INDEX IF NOT EXISTS idx_accounts_region ON crm.accounts(region);
CREATE INDEX IF NOT EXISTS idx_accounts_segment ON crm.accounts(segment);

-- Ensure full row data on DELETE/UPDATE for Debezium logical replication
ALTER TABLE crm.accounts REPLICA IDENTITY FULL;
ALTER TABLE erp.orders REPLICA IDENTITY FULL;
ALTER TABLE erp.credit_requests REPLICA IDENTITY FULL;

-- Publication for Debezium CDC
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'day28_publication') THEN
        CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;
    END IF;
END
$$;

-- Least-privilege grants on capstone DB
REVOKE ALL ON DATABASE capstone FROM PUBLIC;
GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;

-- cdc: REPLICATION (role attribute) + SELECT on source schemas/tables
GRANT USAGE ON SCHEMA crm, erp TO cdc;
GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests TO cdc;

-- ingest: write serving.* only
GRANT USAGE, CREATE ON SCHEMA serving TO ingest;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA serving TO ingest;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO ingest;

-- agent_app: read crm/erp/serving, ONLY INSERT (+ SELECT) on erp.credit_requests
GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests, serving.account_features TO agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;

-- Enable pgvector on agent DB as well
\connect agent
CREATE EXTENSION IF NOT EXISTS vector;
GRANT ALL PRIVILEGES ON SCHEMA public TO agent_state;
EOSQL
