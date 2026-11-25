"""Publish the dbt marts from the DuckDB warehouse to a small Postgres 'serving layer' for Metabase.

Why: Metabase has no built-in DuckDB support (it needs a community driver) and DuckDB allows
only one writer, so a dashboard holding the file open would block dbt runs. The marts are tiny
(aggregated), so we copy them to Postgres: DuckDB stays the warehouse, Postgres only serves BI.

Usage (inside the Airflow container):
    python -m processing.export_marts
Idempotent: each mart table is dropped and recreated from DuckDB on every run.
"""
import logging
import os

import duckdb
import psycopg2
from psycopg2.extras import execute_values

log = logging.getLogger("export_marts")

MARTS = ["daily_event_counts", "hourly_activity", "top_repos"]
SERVING_DB = "analytics"
PG_TYPES = {
    "DATE": "date", "BIGINT": "bigint", "INTEGER": "integer", "SMALLINT": "smallint",
    "TINYINT": "smallint", "VARCHAR": "text", "TIMESTAMP": "timestamp",
    "BOOLEAN": "boolean", "HUGEINT": "numeric", "DOUBLE": "double precision",
}


def _pg(dbname: str):
    return psycopg2.connect(
        host="postgres", dbname=dbname,
        user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"],
    )


def _ensure_database() -> None:
    conn = _pg("postgres")
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (SERVING_DB,))
        if not cur.fetchone():
            cur.execute(f"CREATE DATABASE {SERVING_DB}")
            log.info("created database %s", SERVING_DB)
    conn.close()


def export() -> dict:
    _ensure_database()
    duck = duckdb.connect(os.environ["DUCKDB_PATH"], read_only=True)
    pg = _pg(SERVING_DB)
    counts = {}
    with pg, pg.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS marts")
        for table in MARTS:
            cols = duck.execute(f"DESCRIBE marts.{table}").fetchall()  # name, type, ...
            ddl = ", ".join(f'"{c[0]}" {PG_TYPES.get(c[1], "text")}' for c in cols)
            rows = duck.execute(f"SELECT * FROM marts.{table}").fetchall()
            cur.execute(f"DROP TABLE IF EXISTS marts.{table}")
            cur.execute(f"CREATE TABLE marts.{table} ({ddl})")
            if rows:
                execute_values(cur, f"INSERT INTO marts.{table} VALUES %s", rows, page_size=5000)
            counts[table] = len(rows)
            log.info("exported marts.%s: %d rows", table, len(rows))
    pg.close()
    duck.close()
    return counts


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    export()
