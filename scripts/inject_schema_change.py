"""ROBUSTNESS TEST: schema changes in either source.

  --kind renamed   object store: review file as CSV with ';' and renamed columns ("reviewerID",
                   "product_id", "stars", "reviewTime") plus an extra column -> mapped automatically,
                   loaded, warning logged
  --kind missing   object store: review file without the rating column -> file quarantined,
                   error shown on the health tab, rest of the pipeline keeps running
  --kind db        database: renames shop.products.price -> list_price and adds a column
                   'currency', then changes some prices -> mapped automatically, warning logged
  --kind db-revert undo the database change

    python -m scripts.inject_schema_change --kind renamed
"""
import argparse
import datetime as dt
import io
import subprocess
import sys

import numpy as np
import pandas as pd

from pipeline import config, db, storage
from scripts.add_reviews import make_reviews, next_month, to_jsonl_gz


def sample(n: int = 2000) -> list[dict]:
    start, end = next_month()
    return make_reviews(n, start, end, np.random.default_rng())


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--kind", choices=["renamed", "missing", "db", "db-revert"], required=True)
    a = p.parse_args()
    stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    if a.kind == "renamed":
        df = pd.DataFrame(sample()).drop(columns=["images", "text"])
        df = df.rename(columns={"user_id": "reviewerID", "parent_asin": "product_id", "rating": "stars",
                                "timestamp": "reviewTime"})
        df["reviewTime"] = pd.to_datetime(df["reviewTime"], unit="ms").dt.strftime("%Y-%m-%d %H:%M:%S")
        df["marketplace"] = "US"
        buf = io.StringIO()
        df.to_csv(buf, index=False, sep=";")
        key = f"reviews/partner_export_v2_{stamp}.csv"
        storage.put_bytes(config.BUCKET_LANDING, key, buf.getvalue().encode("utf-8"))
        print(f"Uploaded s3://{config.BUCKET_LANDING}/{key} with columns {list(df.columns)}")
    elif a.kind == "missing":
        rows = [{k: v for k, v in r.items() if k != "rating"} for r in sample()]
        key = f"reviews/broken_export_{stamp}.jsonl.gz"
        storage.put_bytes(config.BUCKET_LANDING, key, to_jsonl_gz(rows))
        print(f"Uploaded s3://{config.BUCKET_LANDING}/{key} (no 'rating' field)")
    elif a.kind == "db":
        db.execute("ALTER TABLE shop.products RENAME COLUMN price TO list_price")
        db.execute("ALTER TABLE shop.products ADD COLUMN IF NOT EXISTS currency TEXT DEFAULT 'USD'")
        print("Renamed shop.products.price -> list_price and added column currency")
        subprocess.run([sys.executable, "-m", "scripts.update_products", "--price-change", "5", "--top", "500"],
                       check=True)
    else:
        db.execute("ALTER TABLE shop.products DROP COLUMN IF EXISTS currency")
        db.execute("ALTER TABLE shop.products RENAME COLUMN list_price TO price")
        print("Reverted shop.products schema")


if __name__ == "__main__":
    main()
