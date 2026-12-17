"""TEST SCENARIO: new data arrives in the OBJECT STORE source.
Writes a new review file in exactly the Amazon Reviews 2023 format (gzip JSON Lines) and uploads it
to s3://<landing>/reviews/. The pipeline picks it up on its next poll and the dashboard updates.

The real dataset is a finished snapshot (it ends in September 2023), so for the live demo the new
reviews are SIMULATED: real products from the catalogue, star ratings drawn around each product's real
average rating, dated in the month after the newest review. The file name starts with
"demo_new_reviews_" so it is always clear which data is simulated.

    python -m scripts.add_reviews --n 20000
"""
import argparse
import datetime as dt
import gzip
import io
import random
import string

import numpy as np
import orjson
import pandas as pd

from pipeline import config, db, storage


def make_reviews(n: int, start: pd.Timestamp, end: pd.Timestamp, rng: np.random.Generator) -> list[dict]:
    prod = db.query_df("SELECT parent_asin, average_rating, coalesce(rating_number, 1) AS rating_number "
                       "FROM shop.products WHERE average_rating IS NOT NULL")
    w = prod["rating_number"].to_numpy(dtype=float) + 1
    pick = prod.iloc[rng.choice(len(prod), size=n, p=w / w.sum())]
    stars = np.clip(np.round(rng.normal(pick["average_rating"].astype(float), 1.0)), 1, 5)
    t0, t1 = int(start.timestamp() * 1000), int((end + pd.Timedelta(days=1)).timestamp() * 1000) - 1
    ts = rng.integers(t0, t1, n)
    out = []
    for asin, s, t in zip(pick["parent_asin"], stars, ts):
        out.append({
            "rating": float(s), "title": "Great" if s >= 4 else ("OK" if s == 3 else "Disappointed"),
            "text": "Simulated review for the live demo.", "images": [], "asin": asin, "parent_asin": asin,
            "user_id": "DEMO" + "".join(random.choices(string.ascii_uppercase + string.digits, k=24)),
            "timestamp": int(t), "helpful_vote": int(rng.poisson(0.5)), "verified_purchase": bool(rng.random() < 0.85),
        })
    return out


def to_jsonl_gz(rows: list[dict]) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as f:
        for r in rows:
            f.write(orjson.dumps(r) + b"\n")
    return buf.getvalue()


def next_month() -> tuple[pd.Timestamp, pd.Timestamp]:
    try:
        last = pd.Timestamp(db.execute("SELECT last_review FROM gold.kpis")[0][0])
    except Exception:
        last = pd.Timestamp("2023-09-30")
    start = (last + pd.offsets.MonthBegin(1)).normalize()
    return start, start + pd.offsets.MonthEnd(0)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--n", type=int, default=20000)
    a = p.parse_args()
    start, end = next_month()
    rows = make_reviews(a.n, start, end, np.random.default_rng())
    key = f"reviews/demo_new_reviews_{start:%Y-%m}_{dt.datetime.now():%H%M%S}.jsonl.gz"
    storage.put_bytes(config.BUCKET_LANDING, key, to_jsonl_gz(rows))
    print(f"Uploaded {len(rows):,} simulated reviews dated {start:%Y-%m-%d} .. {end:%Y-%m-%d} "
          f"to s3://{config.BUCKET_LANDING}/{key}")


if __name__ == "__main__":
    main()
