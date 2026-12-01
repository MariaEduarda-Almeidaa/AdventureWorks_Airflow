#!/usr/bin/env bash
set -euo pipefail

: "${DW_USER_PASSWORD:?DW_USER_PASSWORD precisa estar definida no ambiente do container}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  --set=dw_password="$DW_USER_PASSWORD" <<'SQL'
CREATE ROLE dw_user LOGIN PASSWORD :'dw_password';
GRANT ALL PRIVILEGES ON DATABASE adventureworks_dw TO dw_user;
CREATE DATABASE airflow_metadata;
SQL
