#!/usr/bin/env bash
set -euo pipefail

# Initialize 5 databases, least-privilege roles, schemas, tables, pgvector, and logical replication publication.
# Runs automatically on first Postgres boot when PGDATA is empty.

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v cdc_password="${CDC_PASSWORD:?CDC_PASSWORD is required}" \
  -v ingest_password="${INGEST_DB_PASSWORD:?INGEST_DB_PASSWORD is required}" \
  -v app_password="${APP_DB_PASSWORD:?APP_DB_PASSWORD is required}" \
  -v airflow_password="${AIRFLOW_DB_PASSWORD:?AIRFLOW_DB_PASSWORD is required}" \
  -v litellm_password="${LITELLM_DB_PASSWORD:?LITELLM_DB_PASSWORD is required}" \
  -v langfuse_password="${LANGFUSE_DB_PASSWORD:?LANGFUSE_DB_PASSWORD is required}" \
  -v agent_password="${AGENT_DB_PASSWORD:?AGENT_DB_PASSWORD is required}" <<'EOSQL'

-- 1. Roles (least privilege)
CREATE ROLE cdc WITH LOGIN REPLICATION PASSWORD :'cdc_password';
CREATE ROLE ingest WITH LOGIN PASSWORD :'ingest_password';
CREATE ROLE agent_app WITH LOGIN PASSWORD :'app_password';
CREATE ROLE airflow WITH LOGIN PASSWORD :'airflow_password';
CREATE ROLE litellm WITH LOGIN PASSWORD :'litellm_password';
CREATE ROLE langfuse WITH LOGIN PASSWORD :'langfuse_password';
CREATE ROLE agent_state WITH LOGIN PASSWORD :'agent_password';

-- 2. Databases (5 DBs)
CREATE DATABASE capstone;
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE litellm OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE DATABASE agent OWNER agent_state;

REVOKE ALL ON DATABASE capstone FROM PUBLIC;
GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;

EOSQL

# 3. Configure capstone DB: pgvector, schemas, tables, privileges, publication
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "capstone" <<'EOSQL'

CREATE EXTENSION IF NOT EXISTS vector;

CREATE SCHEMA IF NOT EXISTS crm;
CREATE SCHEMA IF NOT EXISTS erp;
CREATE SCHEMA IF NOT EXISTS serving;

-- CRM: Accounts
CREATE TABLE crm.accounts (
    id           text PRIMARY KEY,
    display_name text NOT NULL,
    region       text NOT NULL,
    segment      text NOT NULL CHECK (segment IN ('sme', 'mid', 'enterprise')),
    status       text NOT NULL CHECK (status IN ('active', 'paused', 'pending')),
    credit_vnd   bigint NOT NULL CHECK (credit_vnd >= 0),
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- ERP: Orders
CREATE TABLE erp.orders (
    id           text PRIMARY KEY,
    account_id   text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    amount_vnd   bigint NOT NULL CHECK (amount_vnd >= 0),
    status       text NOT NULL CHECK (status IN ('draft', 'confirmed', 'paid')),
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- ERP: Credit Requests
CREATE TABLE erp.credit_requests (
    id              text PRIMARY KEY,
    account_id      text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    requested_vnd   bigint NOT NULL CHECK (requested_vnd > 0),
    reason          text NOT NULL,
    status          text NOT NULL CHECK (status IN ('submitted', 'approved', 'rejected')),
    idempotency_key text NOT NULL UNIQUE,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- Serving: Published Gold account features
CREATE TABLE serving.account_features (
    account_id            text PRIMARY KEY,
    display_name          text NOT NULL,
    region                text NOT NULL,
    segment               text NOT NULL,
    status                text NOT NULL,
    credit_vnd            bigint NOT NULL,
    confirmed_order_count integer NOT NULL DEFAULT 0,
    confirmed_total_vnd   bigint NOT NULL DEFAULT 0,
    open_credit_requests  integer NOT NULL DEFAULT 0,
    gold_version          integer NOT NULL,
    updated_at            timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_orders_account_id ON erp.orders(account_id);
CREATE INDEX idx_credit_requests_account_id ON erp.credit_requests(account_id);
CREATE INDEX idx_account_features_region ON serving.account_features(region);

-- Full replica identity so Debezium emits complete before/after payloads on update/delete
ALTER TABLE crm.accounts REPLICA IDENTITY FULL;
ALTER TABLE erp.orders REPLICA IDENTITY FULL;
ALTER TABLE erp.credit_requests REPLICA IDENTITY FULL;

-- Logical replication publication for Debezium
CREATE PUBLICATION day28_publication FOR TABLE
    crm.accounts,
    erp.orders,
    erp.credit_requests;

-- Least-privilege grants
REVOKE ALL ON SCHEMA public FROM PUBLIC;

-- cdc: read-only on source tables + replication
GRANT USAGE ON SCHEMA crm, erp TO cdc;
GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests TO cdc;

-- ingest: write serving.* only
GRANT USAGE ON SCHEMA serving TO ingest;
GRANT SELECT, INSERT, UPDATE, DELETE ON serving.account_features TO ingest;

-- agent_app: read CRM/ERP/serving, INSERT-only on erp.credit_requests
GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests, serving.account_features TO agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;

EOSQL

# 4. Enable pgvector in agent DB as well (optional convenience for agent memory/embeddings)
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "agent" <<'EOSQL'
CREATE EXTENSION IF NOT EXISTS vector;
EOSQL

echo "Postgres initialization completed successfully."
