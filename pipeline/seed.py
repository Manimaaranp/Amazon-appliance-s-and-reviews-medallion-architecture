"""One-time setup (idempotent, safe to re-run). Only REAL data, nothing synthetic:

1. Check the two real files in data/raw (Amazon Reviews 2023, category Appliances):
     Appliances.jsonl.gz       customer reviews
     meta_Appliances.jsonl.gz  product catalogue (94 k products)
2. Upload the reviews file to the S3 landing bucket (reviews/Appliances.jsonl.gz)  -> data source 1.
   Skipped if you already uploaded it with the AWS console (README step 5).
3. Load the product catalogue into PostgreSQL (shop.products: title, brand, category, price,
   average rating)                                                                   -> data source 2.
"""
from __future__ import annotations

import json
import logging
import os

import pandas as pd

from pipeline import config, db, storage
from pipeline.contracts import iter_records
from pipeline.silver import parse_price

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s seed: %(message)s")
log = logging.getLogger("seed")

# ------------------------------------------------------------------ real files
def raw_path(name: str) -> str:
    return os.path.join(config.RAW_DIR, name)


def find_raw(name: str) -> str | None:
    for candidate in (name, name.removesuffix(".gz")):
        if os.path.exists(raw_path(candidate)):
            return raw_path(candidate)
    return None


def reviews_in_landing() -> list[str]:
    return [o["Key"] for o in storage.list_objects(config.BUCKET_LANDING, "reviews/")
            if not o["Key"].endswith("/")]


def ensure_reviews_file() -> str | None:
    path = find_raw(config.REVIEWS_FILE)
    if path:
        return path
    if reviews_in_landing():  # already uploaded via the AWS console, no local copy needed
        return None
    raise SystemExit(f"Reviews file not found. Download {config.REVIEWS_URL}\n"
                     f"and save it as data/raw/{config.REVIEWS_FILE} (README step 3).")


def upload_reviews(path: str | None) -> None:
    existing = reviews_in_landing()
    if path is None or any(os.path.basename(k).startswith(config.REVIEWS_FILE.removesuffix(".gz"))
                           for k in existing):
        log.info("Reviews file already in s3://%s/reviews/ - not uploading again", config.BUCKET_LANDING)
        return
    key = f"reviews/{os.path.basename(path)}"
    log.info("Uploading %s (%.0f MB) to s3://%s/%s ...", path, os.path.getsize(path) / 1e6, config.BUCKET_LANDING, key)
    storage.upload_file(path, config.BUCKET_LANDING, key)
    log.info("Uploaded")


# ------------------------------------------------------------------ products (real)
def _category(categories: str | None, main: str | None) -> str | None:
    try:
        cats = json.loads(categories) if isinstance(categories, str) else []
    except ValueError:
        cats = []
    if len(cats) > 1:
        return cats[1]
    return cats[0] if cats else main


def read_products(path: str) -> pd.DataFrame:
    frames, stats = [], {}
    for chunk in iter_records(path, os.path.basename(path), 50_000, stats):
        for c in ("parent_asin", "title", "store", "main_category", "categories", "price", "average_rating",
                  "rating_number"):
            if c not in chunk:
                chunk[c] = None
        frames.append(pd.DataFrame({
            "parent_asin": chunk["parent_asin"].astype("string").str.strip(),
            "title": chunk["title"].astype("string").str.strip().fillna("(no title)"),
            "brand": chunk["store"].astype("string").str.strip(),
            "main_category": chunk["main_category"].astype("string"),
            "category": [_category(c, m) for c, m in zip(chunk["categories"], chunk["main_category"])],
            "price": parse_price(chunk["price"]).round(2),
            "average_rating": pd.to_numeric(chunk["average_rating"], errors="coerce").round(2),
            "rating_number": pd.to_numeric(chunk["rating_number"], errors="coerce").astype("Int64"),
        }))
    df = pd.concat(frames, ignore_index=True).dropna(subset=["parent_asin"])
    df["title"] = df["title"].where(df["title"].str.len() > 0, "(no title)")
    log.info("Read %d products from %s (%d unreadable lines)", len(df), os.path.basename(path), stats.get("bad_lines", 0))
    return df.drop_duplicates("parent_asin")


def seed_database(products_path: str) -> None:
    have = db.execute("SELECT count(*) FROM shop.products")[0][0]
    if have:
        log.info("shop.products already has %d rows; not loading again", have)
        return
    products = read_products(products_path)
    db.copy_df_into(products, "shop.products", list(products.columns))
    db.execute("ANALYZE shop.products")
    log.info("Inserted %d real products into shop.products", len(products))


def main() -> None:
    db.wait_for_db()
    db.ensure_schema()
    storage.wait_for_store()
    storage.ensure_bucket(config.BUCKET_LANDING)
    storage.ensure_bucket(config.BUCKET_LAKE)
    products_path = find_raw(config.PRODUCTS_FILE)
    if not products_path:
        raise SystemExit(f"Product file not found. Download {config.PRODUCTS_URL}\n"
                         f"and save it as data/raw/{config.PRODUCTS_FILE} (README step 3).")
    upload_reviews(ensure_reviews_file())
    seed_database(products_path)
    log.info("Seed complete: reviews in s3://%s/reviews/, %d products in PostgreSQL. Now start the pipeline.",
             config.BUCKET_LANDING, db.execute("SELECT count(*) FROM shop.products")[0][0])


if __name__ == "__main__":
    main()
