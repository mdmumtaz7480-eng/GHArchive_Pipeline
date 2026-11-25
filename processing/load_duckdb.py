"""Load one processed Parquet hour from MinIO into the DuckDB warehouse (raw.events).

Usage (inside the Airflow container):
    python -m processing.load_duckdb --date 2024-01-01 --hour 0

Idempotent: rows from the same source file are deleted before re-insert, so
retries and backfills never create duplicates.
"""
import argparse
import logging
import os
import tempfile

import duckdb

from ingestion.minio_client import bucket, get_client
from processing.to_parquet import processed_key

log = logging.getLogger("load_duckdb")


def load_hour(date: str, hour: int) -> int:
    client = get_client()
    key = processed_key(date, hour)
    source_name = f"{date}-{hour}.json.gz"  # matches source_file written by to_parquet
    db_path = os.environ["DUCKDB_PATH"]
    with tempfile.TemporaryDirectory() as tmp:
        local = os.path.join(tmp, "hour.parquet")
        client.fget_object(bucket(), key, local)
        con = duckdb.connect(db_path)
        con.execute("SET memory_limit='1GB'; SET threads=2;")
        con.execute("CREATE SCHEMA IF NOT EXISTS raw")
        con.execute(f"CREATE TABLE IF NOT EXISTS raw.events AS SELECT * FROM read_parquet('{local}') LIMIT 0")
        con.execute("DELETE FROM raw.events WHERE source_file = ?", [source_name])
        con.execute(f"INSERT INTO raw.events SELECT * FROM read_parquet('{local}')")
        n = con.execute("SELECT count(*) FROM raw.events WHERE source_file = ?", [source_name]).fetchone()[0]
        total = con.execute("SELECT count(*) FROM raw.events").fetchone()[0]
        con.close()
    log.info("loaded %d rows from %s (raw.events now has %d rows)", n, key, total)
    return n


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True)
    p.add_argument("--hour", required=True, type=int, choices=range(24))
    a = p.parse_args()
    load_hour(a.date, a.hour)
