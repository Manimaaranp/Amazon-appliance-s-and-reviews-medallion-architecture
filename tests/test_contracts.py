"""Unit tests for the robustness layer (no AWS or database needed):  python -m pytest -q"""
import gzip
import json

import pandas as pd
import pytest

from pipeline.contracts import CONTRACTS, SchemaError, apply_contract, iter_records, schema_events
from pipeline.silver import parse_price, parse_review_time

REVIEW = {"rating": 4.0, "title": "Nice", "text": "Works", "images": [], "asin": "B01", "parent_asin": "B01",
          "user_id": "U1", "timestamp": 1588687728923, "helpful_vote": 2, "verified_purchase": True}


def test_native_amazon_fields_need_no_warning():
    df, report = apply_contract(pd.DataFrame([REVIEW]), CONTRACTS["reviews"])
    assert list(df.columns[:4]) == ["user_id", "parent_asin", "rating", "timestamp"]
    assert schema_events(report, CONTRACTS["reviews"]) == []  # images is known, nothing renamed


def test_renamed_columns_are_mapped_and_reported():
    raw = pd.DataFrame([{"reviewerID": "U1", "product_id": "B01", "stars": "5", "reviewTime": "2023-01-01",
                         "marketplace": "US"}])
    df, report = apply_contract(raw, CONTRACTS["reviews"])
    assert df.loc[0, "rating"] == "5" and df.loc[0, "parent_asin"] == "B01"
    events = {e[1] for e in schema_events(report, CONTRACTS["reviews"])}
    assert {"renamed_columns", "extra_columns", "missing_optional_columns"} <= events


def test_missing_required_column_raises():
    with pytest.raises(SchemaError):
        apply_contract(pd.DataFrame([{k: v for k, v in REVIEW.items() if k != "rating"}]), CONTRACTS["reviews"])


def test_jsonl_gz_reader_skips_broken_lines(tmp_path):
    path = tmp_path / "r.jsonl.gz"
    with gzip.open(path, "wt") as f:
        f.write(json.dumps(REVIEW) + "\n" + '{"rating": 5, "tit\n' + json.dumps(REVIEW) + "\n")
    stats = {}
    chunks = list(iter_records(str(path), "r.jsonl.gz", 1, stats))
    assert sum(len(c) for c in chunks) == 2 and stats["bad_lines"] == 1
    assert chunks[0].loc[0, "images"] == "[]"  # lists become JSON text


def test_csv_reader_sniffs_semicolon(tmp_path):
    path = tmp_path / "r.csv"
    path.write_text("user_id;parent_asin;rating;timestamp\nU1;B01;5;1588687728923\n", encoding="utf-8")
    stats = {}
    df = next(iter_records(str(path), "r.csv", 100, stats))
    assert stats["delimiter"] == ";" and df.loc[0, "parent_asin"] == "B01"


def test_price_and_time_parsing():
    prices = parse_price(pd.Series(["21.99", "$1,299.00", "—", None, "from 5.5"]))
    assert prices.tolist()[:2] == [21.99, 1299.0] and pd.isna(prices[2]) and prices[4] == 5.5
    t = parse_review_time(pd.Series(["1588687728923", "1588687728", "2023-01-05"]))
    assert [x.year for x in t] == [2020, 2020, 2023]
