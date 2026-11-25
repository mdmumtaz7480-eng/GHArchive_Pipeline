"""Download one GH Archive hourly file and upload it, untouched, to the MinIO raw zone.

Usage (inside the Airflow container):
    python -m ingestion.ingest --date 2024-01-01 --hour 0

Raw key layout (Hive-style partitions, so DuckDB/Spark can prune by date later):
    raw/year=2024/month=01/day=01/2024-01-01-0.json.gz
"""
import argparse
import logging
import os
import tempfile
import time

import requests

from ingestion.minio_client import bucket, ensure_bucket, get_client

BASE_URL = "https://data.gharchive.org"
log = logging.getLogger("ingest")


def source_url(date: str, hour: int) -> str:
    # GH Archive: hour is 0-23 with NO zero padding, e.g. 2024-01-01-0.json.gz
    return f"{BASE_URL}/{date}-{hour}.json.gz"


def raw_key(date: str, hour: int) -> str:
    year, month, day = date.split("-")
    return f"raw/year={year}/month={month}/day={day}/{date}-{hour}.json.gz"


def download(url: str, dest: str, retries: int = 3) -> int:
    """Stream to disk (files are ~100 MB; never hold them in RAM). Returns bytes written."""
    for attempt in range(1, retries + 1):
        try:
            with requests.get(url, stream=True, timeout=(10, 60)) as r:
                r.raise_for_status()
                expected = int(r.headers.get("Content-Length", 0))
                written = 0
                with open(dest, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024):
                        f.write(chunk)
                        written += len(chunk)
            if expected and written != expected:
                raise IOError(f"incomplete download: {written} of {expected} bytes")
            return written
        except (requests.RequestException, IOError) as exc:
            log.warning("attempt %d/%d failed: %s", attempt, retries, exc)
            if attempt == retries:
                raise
            time.sleep(5 * attempt)


def ingest_hour(date: str, hour: int) -> str:
    """Idempotent: re-running the same date/hour overwrites the same object."""
    url, key = source_url(date, hour), raw_key(date, hour)
    client = get_client()
    ensure_bucket(client)
    with tempfile.TemporaryDirectory() as tmp:
        local = os.path.join(tmp, f"{date}-{hour}.json.gz")
        log.info("downloading %s", url)
        size = download(url, local)
        log.info("downloaded %.1f MB, uploading to s3://%s/%s", size / 1e6, bucket(), key)
        client.fput_object(bucket(), key, local, content_type="application/gzip")
    log.info("done: s3://%s/%s", bucket(), key)
    return key


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True, help="YYYY-MM-DD")
    p.add_argument("--hour", required=True, type=int, choices=range(24))
    a = p.parse_args()
    ingest_hour(a.date, a.hour)
