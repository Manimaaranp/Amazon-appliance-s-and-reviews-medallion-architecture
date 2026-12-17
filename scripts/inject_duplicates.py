"""OBSERVABILITY TEST: re-deliver data that was already loaded, as a buggy export would.
Copies the first N reviews of the real file in the landing bucket into a new landing object. The
pipeline still loads it, removes the duplicates in silver, and the health tab raises a duplicate-rate alert.

    python -m scripts.inject_duplicates --rows 50000
"""
import argparse
import datetime as dt
import gzip
import io

from pipeline import config, storage


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=50000)
    a = p.parse_args()
    keys = sorted(o["Key"] for o in storage.list_objects(config.BUCKET_LANDING, "reviews/")
                  if "demo_" not in o["Key"] and "redelivery_" not in o["Key"] and not o["Key"].endswith("/"))
    if not keys:
        raise SystemExit("No reviews file in the landing bucket yet - run python -m pipeline.seed first")
    src = keys[0]
    body = storage.open_stream(config.BUCKET_LANDING, src)  # streamed: only the first N lines are read
    stream = gzip.GzipFile(fileobj=body) if src.endswith(".gz") else body
    out = io.BytesIO()
    with gzip.GzipFile(fileobj=out, mode="wb") as gz:
        n = 0
        for line in stream:
            gz.write(line)
            n += 1
            if n >= a.rows:
                break
    body.close()
    key = f"reviews/redelivery_{dt.datetime.now():%Y%m%d_%H%M%S}.jsonl.gz"
    storage.put_bytes(config.BUCKET_LANDING, key, out.getvalue())
    print(f"Uploaded {n:,} already-loaded reviews from {src} to s3://{config.BUCKET_LANDING}/{key}")


if __name__ == "__main__":
    main()
