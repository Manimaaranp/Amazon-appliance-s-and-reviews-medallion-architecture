"""TEST SCENARIO: new data arrives in the DATABASE source (shop.products).
Changes the product catalogue the way a real shop system would. The updated_at trigger marks the
rows as changed, the pipeline picks them up on its next poll, and the dashboard updates by itself.

    python -m scripts.update_products --price-change 60       # the 300 most-reviewed products get 60 % more
                                                               # expensive -> some move to a higher price band
    python -m scripts.update_products --merge-brand "A" "B"    # brand A is taken over by brand B
                                                               # -> brand ranking changes
"""
import argparse

from pipeline import db


def price_column() -> str:
    """Use the real column name so the script keeps working after the schema-change demo."""
    cols = [r[0] for r in db.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema='shop' AND table_name='products'")]
    return "list_price" if "list_price" in cols else "price"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--price-change", type=float, help="percent, e.g. 60 or -20")
    p.add_argument("--top", type=int, default=300, help="how many products (most ratings first)")
    p.add_argument("--merge-brand", nargs=2, metavar=("FROM", "TO"))
    a = p.parse_args()
    if a.price_change is None and not a.merge_brand:
        a.price_change = 60
    if a.price_change is not None:
        col = price_column()
        db.execute(
            f"UPDATE shop.products SET {col} = round(({col} * %s)::numeric, 2) WHERE parent_asin IN ("
            f"SELECT parent_asin FROM shop.products WHERE {col} IS NOT NULL "
            "ORDER BY rating_number DESC NULLS LAST LIMIT %s)",
            (1 + a.price_change / 100, a.top))
        print(f"Changed the price of the {a.top} most-rated products by {a.price_change:+.0f} %.")
    if a.merge_brand:
        old, new = a.merge_brand
        n = db.execute("UPDATE shop.products SET brand=%s WHERE brand=%s RETURNING 1", (new, old)) or []
        print(f"Moved {len(n)} products from brand '{old}' to '{new}'.")


if __name__ == "__main__":
    main()
