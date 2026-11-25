#!/bin/sh
# Runs once, on first start of the Postgres volume. Creates one DB per service.
set -e
for db in airflow metabase; do
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-EOSQL
    CREATE DATABASE $db;
EOSQL
done
