"""Convert one raw GH Archive hour (JSON.gz in MinIO) to cleaned Parquet in MinIO.

Usage (inside the Airflow container):
    python -m processing.to_parquet --date 2024-01-01 --hour 0

Reads : raw/year=YYYY/month=MM/day=DD/YYYY-MM-DD-H.json.gz
Writes: processed/year=YYYY/month=MM/day=DD/YYYY-MM-DD-H.parquet

Design: DuckDB streams the file and is capped at 1 GB RAM, so a ~100 MB gz
(~1 GB of JSON) converts safely on an 8 GB laptop.
"""
import argparse
import logging
import os
import tempfile

import duckdb

from ingestion.ingest import raw_key
from ingestion.minio_client import bucket, get_client

log = logging.getLogger("to_parquet")

# Only the fields the analysis needs. The `payload` object differs per event
# type (PushEvent has commits, IssuesEvent has an issue, ...), so we keep just
# four small, widely useful payload fields and drop the rest at read time.
# Fields not listed here are never materialised, which is also what keeps
# memory and file size low.
SCHEMA = """{
    'id': 'VARCHAR',
    'type': 'VARCHAR',
    'actor': 'STRUCT(id BIGINT, login VARCHAR)',
    'repo': 'STRUCT(id BIGINT, name VARCHAR)',
    'payload': 'STRUCT(action VARCHAR, "ref" VARCHAR, ref_type VARCHAR, size BIGINT)',
    'public': 'BOOLEAN',
    'created_at': 'TIMESTAMP'
}"""


def processed_key(date: str, hour: int) -> str:
    return raw_key(date, hour).replace("raw/", "processed/", 1).replace(".json.gz", ".parquet")


def convert(src_gz: str, dest_parquet: str, source_name: str) -> dict:
    con = duckdb.connect()
    con.execute("SET memory_limit='1GB'; SET threads=2;")
    con.execute(f"""
        COPY (
            SELECT
                id                            AS event_id,
                type                          AS event_type,
                actor.id                      AS actor_id,
                actor.login                   AS actor_login,
                repo.id                       AS repo_id,
                repo.name                     AS repo_name,
                payload.action                AS payload_action,
                payload."ref"                 AS payload_ref,
                payload.ref_type              AS payload_ref_type,
                payload.size                  AS payload_commit_count,
                public                        AS is_public,
                created_at                    AS created_at,
                CAST(created_at AS DATE)      AS event_date,
                hour(created_at)              AS event_hour,
                '{source_name}'               AS source_file
            FROM read_json(
                '{src_gz}',
                format = 'newline_delimited',
                columns = {SCHEMA},
                ignore_errors = true
            )
            WHERE id IS NOT NULL
              AND type IS NOT NULL
              AND created_at IS NOT NULL
        ) TO '{dest_parquet}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    total = con.execute(f"SELECT count(*) FROM read_json('{src_gz}', format='newline_delimited', columns={SCHEMA}, ignore_errors=true)").fetchone()[0]
    kept = con.execute(f"SELECT count(*) FROM read_parquet('{dest_parquet}')").fetchone()[0]
    top = con.execute(
        f"SELECT event_type, count(*) c FROM read_parquet('{dest_parquet}') GROUP BY 1 ORDER BY c DESC LIMIT 5"
    ).fetchall()
    return {"rows_read": total, "rows_kept": kept, "top_types": top}


def process_hour(date: str, hour: int) -> str:
    client = get_client()
    src_key = raw_key(date, hour)
    dst_key = processed_key(date, hour)
    with tempfile.TemporaryDirectory() as tmp:
        src = os.path.join(tmp, f"{date}-{hour}.json.gz")
        dst = os.path.join(tmp, f"{date}-{hour}.parquet")
        log.info("fetching s3://%s/%s", bucket(), src_key)
        client.fget_object(bucket(), src_key, src)
        stats = convert(src, dst, f"{date}-{hour}.json.gz")
        log.info("rows read=%d kept=%d (dropped %d)", stats["rows_read"], stats["rows_kept"],
                 stats["rows_read"] - stats["rows_kept"])
        log.info("top event types: %s", stats["top_types"])
        log.info("parquet size: %.1f MB", os.path.getsize(dst) / 1e6)
        client.fput_object(bucket(), dst_key, dst, content_type="application/octet-stream")
    log.info("done: s3://%s/%s", bucket(), dst_key)
    return dst_key


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True)
    p.add_argument("--hour", required=True, type=int, choices=range(24))
    a = p.parse_args()
    process_hour(a.date, a.hour)
