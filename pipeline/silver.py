"""SILVER: cleaned, typed, de-duplicated, conformed data. Rebuilt per entity from all bronze batches
(simple, deterministic, idempotent). Rows that fail validation go to quarantine/ and are counted.
Data-quality metrics are written to ops.dq_metrics for the health dashboard.

Join key between the sources: parent_asin (Amazon's product id) in the reviews (S3) and products (PostgreSQL)."""
from __future__ import annotations

import json
import logging

import numpy as np
import pandas as pd

from pipeline import config, db, storage
from pipeline.contracts import CONTRACTS

log = logging.getLogger(__name__)
SILVER_ENTITIES = ("products", "reviews")  # reference data first
LINEAGE = ["_run_id", "_ingested_at"]


# ------------------------------------------------------------------ helpers
def to_int(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors="coerce").round().astype("Int64")


def to_float(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors="coerce").astype("float64")


def to_bool(s: pd.Series) -> pd.Series:
    t = s.astype("string").str.strip().str.lower()
    return t.map({"true": True, "t": True, "1": True, "yes": True, "y": True,
                  "false": False, "f": False, "0": False, "no": False, "n": False}).astype("boolean")


def parse_price(s: pd.Series) -> pd.Series:
    """'21.99', '$1,299.00', 'from 19.99', '—', None -> float or NaN."""
    t = s.astype("string").str.replace(",", "", regex=False).str.extract(r"(\d+(?:\.\d+)?)", expand=False)
    p = pd.to_numeric(t, errors="coerce")
    return p.where((p > 0) & (p < 50_000))


def parse_review_time(s: pd.Series) -> pd.Series:
    """Unix time in milliseconds (Amazon 2023 format) or seconds, or a date string -> UTC timestamp."""
    num = pd.to_numeric(s, errors="coerce")
    ms = pd.to_datetime(num.where(num > 1e11), unit="ms", errors="coerce", utc=True)
    sec = pd.to_datetime(num.where((num > 1e8) & (num <= 1e11)), unit="s", errors="coerce", utc=True)
    text = pd.to_datetime(s.where(num.isna()), errors="coerce", utc=True, format="mixed")
    return ms.fillna(sec).fillna(text)


def _order_latest(df: pd.DataFrame) -> pd.DataFrame:
    return df.sort_values(["_ingested_at", "_run_id"], kind="stable")


def _quarantine_rows(entity: str, bad: pd.DataFrame) -> None:
    key = f"quarantine/silver/{entity}/latest_invalid_rows.parquet"
    storage.write_parquet(bad.head(100_000).astype("string"), config.BUCKET_LAKE, key)


def write_metric(run_id, layer, entity, rows_in, rows_out, duplicate_rows=0, invalid_rows=0,
                 null_rate=None, details=None):
    rows_in = int(rows_in)
    db.execute(
        "INSERT INTO ops.dq_metrics (run_id, layer, entity, rows_in, rows_out, duplicate_rows, "
        "duplicate_rate, invalid_rows, invalid_rate, null_rate, details) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
        (run_id, layer, entity, rows_in, int(rows_out), int(duplicate_rows),
         round(duplicate_rows / rows_in, 6) if rows_in else 0, int(invalid_rows),
         round(invalid_rows / rows_in, 6) if rows_in else 0,
         None if null_rate is None else round(float(null_rate), 6), json.dumps(details or {})),
    )


def batch_duplicates(df: pd.DataFrame, key: list[str], run_id: int) -> tuple[int, int]:
    """Rows in this run's bronze batch whose key already existed (earlier batches or same batch)."""
    run_ids = df["_run_id"].astype(int)
    is_batch = run_ids == run_id
    n_batch = int(is_batch.sum())
    if not n_batch:
        return 0, 0
    dup = df[key].duplicated(keep="first")  # df is ordered oldest -> newest, so earlier copies win
    return n_batch, int((dup & is_batch).sum())


# ------------------------------------------------------------------ per-entity cleaning
def _clean_reviews(df):
    df["rating"] = to_float(df["rating"])
    df["reviewed_at"] = parse_review_time(df["timestamp"])
    df["review_date"] = df["reviewed_at"].dt.date
    df["helpful_vote"] = to_int(df["helpful_vote"]).fillna(0)
    df["verified_purchase"] = to_bool(df["verified_purchase"])
    df["parent_asin"] = df["parent_asin"].astype("string").str.strip()
    valid = (df["rating"].between(1, 5).fillna(False)
             & df["reviewed_at"].notna()
             & df["parent_asin"].notna() & df["user_id"].notna())
    return df, valid, ["user_id", "parent_asin", "rating", "review_date", "helpful_vote", "verified_purchase"]


def _clean_products(df):
    df["parent_asin"] = df["parent_asin"].astype("string").str.strip()
    df["title"] = df["title"].astype("string").str.strip().str.slice(0, 300)
    brand = df["brand"].astype("string").str.strip()
    df["brand"] = brand.where(brand.str.len() > 0).fillna("Unknown brand")
    df["category"] = df["category"].astype("string").fillna(df["main_category"].astype("string")).fillna("Other")
    df["price"] = parse_price(df["price"])
    df["average_rating"] = to_float(df["average_rating"]).where(lambda r: r.between(1, 5))
    df["rating_number"] = to_int(df["rating_number"])
    valid = df["parent_asin"].notna() & (df["title"].str.len() > 0).fillna(False)
    return df, valid, ["parent_asin", "title", "brand", "main_category", "category", "price",
                       "average_rating", "rating_number"]


CLEANERS = {"reviews": _clean_reviews, "products": _clean_products}
# Columns silver needs from bronze (raw text like review bodies stays in bronze only -> saves RAM).
BRONZE_COLUMNS = {"reviews": ["user_id", "parent_asin", "rating", "timestamp", "helpful_vote", "verified_purchase"]}


def build_entity(entity: str, run_id: int, batch_stats: dict | None = None) -> pd.DataFrame | None:
    contract = CONTRACTS[entity]
    cols_in = BRONZE_COLUMNS.get(entity, list(contract.columns))
    raw = storage.read_parquet_prefix(config.BUCKET_LAKE, f"bronze/{entity}/", cols_in + LINEAGE)
    if raw.empty:
        log.warning("No bronze data for %s", entity)
        return None
    df = _order_latest(raw).reset_index(drop=True)
    del raw
    df, valid, cols = CLEANERS[entity](df)
    n_in = len(df)

    bad = df[~valid]
    if len(bad):
        _quarantine_rows(entity, bad)
    good = df[valid]
    del df

    # 1) technical duplicates: same key delivered again -> keep latest version.
    #    A changed row in the database (new updated_at) is a new version, not a duplicate.
    key = list(contract.key)
    dup_key = key + (["updated_at"] if "updated_at" in contract.columns else [])
    n_batch, batch_dups = batch_duplicates(good, dup_key, run_id)
    if batch_stats is not None and n_batch:
        write_metric(run_id, "bronze", entity, n_batch, n_batch - batch_dups, batch_dups,
                     details={"files": batch_stats.get("files"), "unparseable_lines": batch_stats.get("bad_lines"),
                              "note": "duplicates = rows whose key already existed"})
    key_dups = int(good.duplicated(subset=dup_key).sum())
    deduped = good.drop_duplicates(subset=key, keep="last")  # latest version per key wins
    del good

    out = deduped[cols].reset_index(drop=True)
    null_rate = float(out.isna().mean().mean()) if len(out) else 0.0
    details = {"key_duplicates": key_dups,
               "null_rate_by_column": {c: round(float(out[c].isna().mean()), 4) for c in cols}}
    if entity == "products":
        details["products_without_price_rate"] = round(float(out["price"].isna().mean()), 4)
    if entity == "reviews":
        details["verified_purchase_rate"] = round(float(out["verified_purchase"].fillna(False).mean()), 4)
    write_metric(run_id, "silver", entity, n_in, len(out), key_dups, len(bad), null_rate, details)

    storage.write_parquet(out, config.BUCKET_LAKE, f"silver/{entity}/{entity}.parquet")
    log.info("Silver %s: %d in -> %d out (%d dup, %d invalid)", entity, n_in, len(out), key_dups, len(bad))
    return out


def load_silver(entity: str) -> pd.DataFrame:
    return storage.read_parquet(config.BUCKET_LAKE, f"silver/{entity}/{entity}.parquet")


def silver_exists(entity: str) -> bool:
    return storage.exists(config.BUCKET_LAKE, f"silver/{entity}/{entity}.parquet")
