#!/bin/bash
# Runs once, when the PostgreSQL volume is empty: creates the pipeline's own user and database.
set -euo pipefail
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -v usr="$PG_USER" -v pwd="$PG_PASSWORD" <<'SQL'
CREATE USER :"usr" PASSWORD :'pwd';
CREATE DATABASE traindb OWNER :"usr";
SQL
