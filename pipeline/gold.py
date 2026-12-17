"""GOLD: business-level tables for the two objectives, written to Postgres (schema gold) for the
dashboard, and mirrored as parquet in the lake.

Both objectives join the two sources on parent_asin (Amazon's product id):
  * AWS S3      -> real customer reviews (rating per review)
  * PostgreSQL  -> real product catalogue (brand = Amazon "store", price)

Objective 1 - Which brands do customers trust most and least?
              Average review rating and review count per brand; top 10 and bottom 10 brands
              (only brands with at least MIN_BRAND_REVIEWS reviews, so one bad review cannot rank a brand).
Objective 2 - Does paying more get you a better-rated appliance?
              Average review rating per price band (under $25, $25-50, $50-100, $100-300, over $300).
"""
from __future__ import annotations

import logging

import numpy as np
import pandas as pd

from pipeline import config, db, storage
from pipeline.silver import load_silver, write_metric

log = logging.getLogger(__name__)


def _publish(df: pd.DataFrame, table: str) -> None:
    db.replace_table(df, "gold", table)
    storage.write_parquet(df, config.BUCKET_LAKE, f"gold/{table}.parquet")


def price_band(price: pd.Series) -> pd.Series:
    return pd.cut(price, bins=config.PRICE_BANDS, labels=config.PRICE_BAND_LABELS, right=False).astype("string")


def build(run_id: int) -> None:
    rv = load_silver("reviews")[["parent_asin", "rating", "review_date"]]
    products = load_silver("products")[["parent_asin", "brand", "price"]]

    # The join of the two sources: every review (S3) gets its product's brand and price (PostgreSQL).
    joined = rv.merge(products, on="parent_asin", how="left", indicator=True)
    matched = joined[joined["_merge"] == "both"].drop(columns="_merge")
    n_unmatched = int((joined["_merge"] == "left_only").sum())

    # ---------------- Objective 1: brand trust ----------------
    known = matched[matched["brand"].notna() & (matched["brand"] != "Unknown brand")]
    brands = (known.groupby("brand")
              .agg(reviews=("rating", "size"), products=("parent_asin", "nunique"), avg_rating=("rating", "mean"),
                   share_1_2_star=("rating", lambda r: float((r <= 2).mean())))
              .reset_index())
    ranked = brands[brands["reviews"] >= config.MIN_BRAND_REVIEWS].sort_values(
        ["avg_rating", "reviews"], ascending=[False, False])
    top = ranked.head(10).assign(group="Most trusted (top 10)")
    bottom = ranked[~ranked["brand"].isin(top["brand"])].tail(10).assign(group="Least trusted (bottom 10)")
    trust = pd.concat([top, bottom], ignore_index=True)
    trust["rank"] = range(1, len(trust) + 1)
    trust = trust.round({"avg_rating": 3, "share_1_2_star": 4})
    _publish(trust[["rank", "group", "brand", "avg_rating", "reviews", "products", "share_1_2_star"]], "brand_trust")

    # ---------------- Objective 2: price vs. rating ----------------
    priced = matched[matched["price"].notna()].copy()
    priced["price_band"] = price_band(priced["price"])
    bands = (priced.groupby("price_band")
             .agg(reviews=("rating", "size"), products=("parent_asin", "nunique"), avg_rating=("rating", "mean"),
                  median_price=("price", "median"),
                  share_4_5_star=("rating", lambda r: float((r >= 4).mean())))
             .reindex(config.PRICE_BAND_LABELS).reset_index())
    bands["band_order"] = range(1, len(bands) + 1)
    bands["reviews"] = bands["reviews"].fillna(0).astype(int)
    bands["products"] = bands["products"].fillna(0).astype(int)
    _publish(bands.round({"avg_rating": 3, "median_price": 2, "share_4_5_star": 4}), "rating_by_price")

    # ---------------- KPIs: what is in each source ----------------
    s3_files = db.execute("SELECT count(*) FROM ops.ingested_objects WHERE status='loaded' AND entity='reviews'")[0][0]
    kpis = pd.DataFrame([{
        "refreshed_at": pd.Timestamp.now(tz="UTC"), "run_id": run_id,
        # AWS S3
        "reviews": len(rv), "reviewed_products": int(rv["parent_asin"].nunique()), "review_files": int(s3_files),
        "avg_rating": round(float(rv["rating"].mean()), 3),
        "first_review": rv["review_date"].min(), "last_review": rv["review_date"].max(),
        # PostgreSQL
        "products": len(products), "brands": int(products.loc[products["brand"] != "Unknown brand", "brand"].nunique()),
        "products_with_price": int(products["price"].notna().sum()),
        # Join
        "reviews_matched": len(matched), "reviews_with_price": len(priced),
        "brands_ranked": len(ranked),
    }])
    _publish(kpis, "kpis")

    # ---------------- Gold-level quality check (cross-source integrity) ----------------
    write_metric(run_id, "gold", "reviews x products", len(rv), len(matched), 0, n_unmatched, None,
                 {"review_product_not_in_catalogue": n_unmatched,
                  "matched_reviews_without_price": int(len(matched) - len(priced)),
                  "check": "real reviews whose product cannot be found in the product catalogue"})
    log.info("Gold tables published (%d of %d reviews matched to a product)", len(matched), len(rv))
