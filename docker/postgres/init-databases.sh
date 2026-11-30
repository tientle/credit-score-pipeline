#!/bin/bash
# Runs ONCE, the first time the PostgreSQL container starts with an empty volume.
# Creates three separate logins so each part of the system has only the access it needs:
#   airflow           -> Airflow's own bookkeeping database (task states, run history)
#   $CREDIT_APP_USER  -> our pipeline; owns the credit database and loads data into it
#   dashboard_reader  -> Person 5's dashboard; can only READ the credit schema
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
  -v airflow_password="$AIRFLOW_DB_PASSWORD" \
  -v app_user="$CREDIT_APP_USER" \
  -v app_password="$CREDIT_APP_PASSWORD" \
  -v credit_db="$CREDIT_DB" \
  -v dashboard_password="$DASHBOARD_DB_PASSWORD" <<'SQL'
-- Airflow's metadata database
CREATE ROLE airflow LOGIN PASSWORD :'airflow_password';
CREATE DATABASE airflow OWNER airflow;

-- Pipeline database, owned by the app role used by src/storage/load.py
CREATE ROLE :"app_user" LOGIN PASSWORD :'app_password';
CREATE DATABASE :"credit_db" OWNER :"app_user";

-- Read-only role for the dashboard (requested in docs/transformation_storage.md)
CREATE ROLE dashboard_reader LOGIN PASSWORD :'dashboard_password';

\connect :"credit_db"
-- Create the schema now, owned by the app role, so we can grant read access up front.
-- sql/schema.sql uses CREATE SCHEMA IF NOT EXISTS, so the loader still works.
CREATE SCHEMA IF NOT EXISTS credit AUTHORIZATION :"app_user";
GRANT CONNECT ON DATABASE :"credit_db" TO dashboard_reader;
GRANT USAGE ON SCHEMA credit TO dashboard_reader;
-- Any table or view the app role creates later in `credit` is automatically readable
-- (SELECT only) by the dashboard. It can never insert, update or delete.
ALTER DEFAULT PRIVILEGES FOR ROLE :"app_user" IN SCHEMA credit
  GRANT SELECT ON TABLES TO dashboard_reader;
SQL
