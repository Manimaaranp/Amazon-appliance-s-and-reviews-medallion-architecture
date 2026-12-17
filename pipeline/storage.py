"""Object store helpers (AWS S3 via boto3; also works with MinIO by setting S3_ENDPOINT_URL)."""
import io
import time

import boto3
import pandas as pd
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError

from pipeline import config

_client = None


def s3():
    global _client
    if _client is None:
        _client = boto3.client(
            "s3",
            endpoint_url=config.S3_ENDPOINT_URL,
            aws_access_key_id=config.S3_ACCESS_KEY,
            aws_secret_access_key=config.S3_SECRET_KEY,
            region_name=config.S3_REGION,
            config=Config(retries={"max_attempts": 5, "mode": "standard"}),
        )
    return _client


def wait_for_store(timeout_s: int = 120) -> None:
    deadline = time.time() + timeout_s
    while True:
        try:
            s3().list_buckets()
            return
        except (EndpointConnectionError, ClientError):
            if time.time() > deadline:
                raise
            time.sleep(2)


def ensure_bucket(bucket: str) -> None:
    try:
        s3().head_bucket(Bucket=bucket)
    except ClientError:
        kwargs = {"Bucket": bucket}
        if config.S3_REGION != "us-east-1":
            kwargs["CreateBucketConfiguration"] = {"LocationConstraint": config.S3_REGION}
        s3().create_bucket(**kwargs)


def list_objects(bucket: str, prefix: str = "") -> list[dict]:
    out, token = [], None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        resp = s3().list_objects_v2(**kwargs)
        out.extend(resp.get("Contents", []))
        if not resp.get("IsTruncated"):
            return out
        token = resp["NextContinuationToken"]


def exists(bucket: str, key: str) -> bool:
    try:
        s3().head_object(Bucket=bucket, Key=key)
        return True
    except ClientError:
        return False


def get_bytes(bucket: str, key: str) -> bytes:
    return s3().get_object(Bucket=bucket, Key=key)["Body"].read()


def put_bytes(bucket: str, key: str, data: bytes) -> None:
    s3().put_object(Bucket=bucket, Key=key, Body=data)


def upload_file(path: str, bucket: str, key: str) -> None:
    s3().upload_file(path, bucket, key)  # multipart upload for big files


def download_file(bucket: str, key: str, path: str) -> None:
    s3().download_file(bucket, key, path)


def open_stream(bucket: str, key: str):
    """Streaming body (file-like) - lets us read the first lines of a big object without downloading it."""
    return s3().get_object(Bucket=bucket, Key=key)["Body"]


def delete_object(bucket: str, key: str) -> None:
    s3().delete_object(Bucket=bucket, Key=key)


def write_parquet(df: pd.DataFrame, bucket: str, key: str) -> None:
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    put_bytes(bucket, key, buf.getvalue())


def read_parquet(bucket: str, key: str, columns: list[str] | None = None) -> pd.DataFrame:
    return pd.read_parquet(io.BytesIO(get_bytes(bucket, key)), columns=columns)


def read_parquet_prefix(bucket: str, prefix: str, columns: list[str] | None = None) -> pd.DataFrame:
    """Read every parquet part under a prefix. With `columns`, only those columns are loaded (saves RAM)."""
    keys = sorted(o["Key"] for o in list_objects(bucket, prefix) if o["Key"].endswith(".parquet"))
    if not keys:
        return pd.DataFrame()
    return pd.concat([read_parquet(bucket, k, columns) for k in keys], ignore_index=True)


def copy_object(bucket: str, src_key: str, dst_bucket: str, dst_key: str) -> None:
    s3().copy_object(Bucket=dst_bucket, Key=dst_key, CopySource={"Bucket": bucket, "Key": src_key})
