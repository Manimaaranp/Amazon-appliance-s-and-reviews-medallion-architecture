"""Start the pipeline from a clean state (keeps the real data).

Deletes everything the pipeline DERIVED, so the next `python -m pipeline.run` rebuilds from scratch:
  * PostgreSQL schemas gold and ops (dashboard tables, run history, metrics)
  * the leftover tables of the older project version: shop.customers and shop.orders
  * every object in the lake bucket (bronze/, silver/, gold/, quarantine/)
  * the test files written by the demo scripts in the landing bucket (demo_*, redelivery_*,
    partner_export_*, broken_export_*)
It does NOT touch the real data: reviews/Appliances.jsonl.gz in S3 and shop.products in PostgreSQL.
If the schema-change demo is still active, it also renames shop.products.list_price back to price.

    python -m scripts.reset_pipeline --yes
"""
import argparse

from pipeline import config, db, storage

DEMO_PREFIXES = ("demo_", "redelivery_", "partner_export_", "broken_export_")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--yes", action="store_true", help="really delete (otherwise only show what would go)")
    a = p.parse_args()
    lake = [o["Key"] for o in storage.list_objects(config.BUCKET_LAKE)]
    demo = [o["Key"] for o in storage.list_objects(config.BUCKET_LANDING, "reviews/")
            if o["Key"].split("/")[-1].startswith(DEMO_PREFIXES)]
    print(f"Would delete: schemas gold + ops, shop.customers, shop.orders, {len(lake):,} objects in "
          f"s3://{config.BUCKET_LAKE}, {len(demo)} demo files in s3://{config.BUCKET_LANDING}: {demo[:5]}")
    if not a.yes:
        print("Nothing deleted. Run again with --yes to do it.")
        return
    db.execute("DROP SCHEMA IF EXISTS gold CASCADE")
    db.execute("DROP SCHEMA IF EXISTS ops CASCADE")
    db.execute("DROP TABLE IF EXISTS shop.orders, shop.customers")
    cols = [r[0] for r in db.execute("SELECT column_name FROM information_schema.columns "
                                     "WHERE table_schema='shop' AND table_name='products'")]
    if "list_price" in cols:
        db.execute("ALTER TABLE shop.products DROP COLUMN IF EXISTS currency")
        db.execute("ALTER TABLE shop.products RENAME COLUMN list_price TO price")
    for key in lake:
        storage.delete_object(config.BUCKET_LAKE, key)
    for key in demo:
        storage.delete_object(config.BUCKET_LANDING, key)
    db.ensure_schema()
    print("Done. Start the pipeline again: python -m pipeline.run")


if __name__ == "__main__":
    main()
