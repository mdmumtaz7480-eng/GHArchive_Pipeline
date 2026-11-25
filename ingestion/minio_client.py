"""Shared MinIO helper: one place that reads connection settings from env vars."""
import os

from minio import Minio


def get_client() -> Minio:
    return Minio(
        os.environ["MINIO_ENDPOINT"],
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,  # local Docker network, no TLS
    )


def bucket() -> str:
    return os.environ["MINIO_BUCKET"]


def ensure_bucket(client: Minio) -> None:
    """Create the bucket on first use (replaces a separate init container)."""
    if not client.bucket_exists(bucket()):
        client.make_bucket(bucket())
