"""Data contracts: the columns each entity needs, the names they may arrive under, and a
tolerant, chunked file reader (JSON Lines / CSV, plain or gzip). This is the main robustness layer
against schema changes.

Rules applied to every incoming file/table:
  * Column names are matched case/punctuation-insensitively against a list of known aliases
    (e.g. "reviewerID", "user_id", "UserId" all become user_id).        -> event: renamed_columns
  * Unknown extra columns are kept in bronze but ignored downstream.  -> event: extra_columns
  * Missing optional columns are added as NULL.                       -> event: missing_optional
  * Missing required columns: the file is quarantined, the run goes on. -> event: missing_required
"""
from __future__ import annotations

import gzip
import json
import re
from collections.abc import Iterator
from dataclasses import dataclass, field

import pandas as pd


@dataclass(frozen=True)
class Contract:
    entity: str
    required: tuple[str, ...]
    optional: tuple[str, ...] = ()
    key: tuple[str, ...] = ()
    aliases: dict[str, tuple[str, ...]] = field(default_factory=dict)
    known_unused: tuple[str, ...] = ()  # columns we know about but do not need (no warning)

    @property
    def columns(self) -> tuple[str, ...]:
        return self.required + self.optional


CONTRACTS: dict[str, Contract] = {
    # Real data (object store): Amazon customer reviews, category Appliances (JSON Lines, one review per line).
    # Native field names: rating, title, text, images, asin, parent_asin, user_id, timestamp,
    # helpful_vote, verified_purchase. The CSV "rating only" version of the dataset also fits.
    "reviews": Contract(
        entity="reviews",
        required=("user_id", "parent_asin", "rating", "timestamp"),
        optional=("asin", "title", "text", "helpful_vote", "verified_purchase"),
        key=("user_id", "parent_asin", "timestamp"),
        aliases={
            "user_id": ("user_id", "reviewerid", "customerid", "userid", "reviewer"),
            "parent_asin": ("parent_asin", "productid", "parentasin", "product"),
            "rating": ("rating", "stars", "starrating", "overall", "score"),
            "timestamp": ("timestamp", "unixreviewtime", "reviewtime", "reviewedat", "date"),
            "asin": ("asin", "variantasin"),
            "title": ("title", "summary", "reviewtitle", "headline"),
            "text": ("text", "reviewtext", "body", "review"),
            "helpful_vote": ("helpful_vote", "helpfulvotes", "helpful", "vote"),
            "verified_purchase": ("verified_purchase", "verified", "isverified"),
        },
        known_unused=("images",),
    ),
    # Real data (database): the Amazon product catalogue (loaded from meta_Appliances.jsonl.gz).
    "products": Contract(
        entity="products",
        required=("parent_asin", "title"),
        optional=("brand", "main_category", "category", "price", "average_rating", "rating_number", "updated_at"),
        key=("parent_asin",),
        aliases={
            "parent_asin": ("parent_asin", "productid", "asin"),
            "title": ("title", "productname", "name"),
            "brand": ("brand", "store", "manufacturer"),
            "main_category": ("main_category", "maincategory"),
            "category": ("category", "subcategory"),
            "price": ("price", "listprice", "priceusd"),
            "average_rating": ("average_rating", "avgrating"),
            "rating_number": ("rating_number", "ratingcount", "numratings"),
            "updated_at": ("updated_at", "modifiedat", "lastmodified"),
        },
    ),
}


class SchemaError(Exception):
    def __init__(self, message: str, report: dict):
        super().__init__(message)
        self.report = report


def norm(name: str) -> str:
    """'User-ID ' -> 'userid'"""
    return re.sub(r"[^a-z0-9]", "", str(name).lower())


def map_columns(columns: list[str], contract: Contract) -> tuple[dict[str, str], dict]:
    """Return {original_name: canonical_name} and a report of what changed."""
    lookup: dict[str, str] = {}
    for canonical in contract.columns:
        lookup[norm(canonical)] = canonical
        for alias in contract.aliases.get(canonical, ()):
            lookup.setdefault(norm(alias), canonical)

    mapping, extra, renamed = {}, [], {}
    for col in columns:
        canonical = lookup.get(norm(col))
        if canonical and canonical not in mapping.values():
            mapping[col] = canonical
            if col != canonical:
                renamed[col] = canonical
        elif norm(col) not in {norm(k) for k in contract.known_unused}:
            extra.append(col)

    present = set(mapping.values())
    report = {
        "renamed": renamed,
        "extra": extra,
        "missing_required": [c for c in contract.required if c not in present],
        "missing_optional": [c for c in contract.optional if c not in present],
    }
    return mapping, report


def is_expected_rename(original: str, canonical: str, contract: Contract) -> bool:
    """Names that differ only by case/punctuation, or the source's native name (first alias,
    e.g. 'store' -> brand in the Amazon product file), are business as usual. Any other alias
    (e.g. 'stars' -> rating) is a real schema change worth reporting."""
    native = norm(contract.aliases.get(canonical, ("",))[0])
    return norm(original) in (norm(canonical), native)


def apply_contract(df: pd.DataFrame, contract: Contract) -> tuple[pd.DataFrame, dict]:
    mapping, report = map_columns(list(df.columns), contract)
    if report["missing_required"]:
        raise SchemaError(
            f"{contract.entity}: missing required columns {report['missing_required']}", report
        )
    out = df.rename(columns=mapping)
    for col in report["missing_optional"]:
        out[col] = pd.NA
    # Canonical columns first, unknown extras afterwards (kept in bronze for lineage).
    ordered = list(contract.columns) + [c for c in out.columns if c not in contract.columns]
    return out[ordered], report


def schema_events(report: dict, contract: Contract) -> list[tuple[str, str, dict]]:
    """Turn a mapping report into (severity, event, details) tuples worth logging."""
    events = []
    unexpected = {k: v for k, v in report["renamed"].items() if not is_expected_rename(k, v, contract)}
    if unexpected:
        events.append(("warning", "renamed_columns", {"mapping": unexpected}))
    if report["extra"]:
        events.append(("warning", "extra_columns", {"columns": report["extra"]}))
    if report["missing_optional"]:
        events.append(("warning", "missing_optional_columns", {"columns": report["missing_optional"]}))
    if report["missing_required"]:
        events.append(("error", "missing_required_columns", {"columns": report["missing_required"]}))
    return events


# ---------------------------------------------------------------------------------------------
# Tolerant, chunked file reading (JSON Lines or CSV, plain or gzip). Big files never sit in RAM at once.
# ---------------------------------------------------------------------------------------------
try:  # orjson is ~3x faster; the standard library works too
    import orjson as _json

    def _loads(line: bytes):
        return _json.loads(line)
except ImportError:  # pragma: no cover
    import json as _json

    def _loads(line: bytes):
        return _json.loads(line)


def file_format(name: str) -> str:
    n = name.lower().removesuffix(".gz")
    if n.endswith((".jsonl", ".json", ".ndjson")):
        return "jsonl"
    if n.endswith((".csv", ".tsv", ".txt")):
        return "csv"
    raise ValueError(f"unsupported file type: {name} (expected .jsonl[.gz] or .csv[.gz])")


def _open(path: str):
    with open(path, "rb") as f:
        magic = f.read(2)
    return gzip.open(path, "rb") if magic == b"\x1f\x8b" else open(path, "rb")


def _flatten(df: pd.DataFrame) -> pd.DataFrame:
    """Lists/dicts (e.g. images, categories, details) become JSON text so they fit in a table."""
    for col in df.columns:
        if df[col].dtype == object:
            sample = df[col].dropna().head(200)
            if sample.map(lambda v: isinstance(v, (list, dict))).any():
                df[col] = df[col].map(lambda v: json.dumps(v, ensure_ascii=False)
                                      if isinstance(v, (list, dict)) else v)
    return df


def iter_jsonl(path: str, chunk_rows: int, stats: dict) -> Iterator[pd.DataFrame]:
    rows: list[dict] = []
    with _open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rec = _loads(line)
                if not isinstance(rec, dict):
                    raise ValueError("not an object")
                rows.append(rec)
            except Exception:
                stats["bad_lines"] += 1
                continue
            if len(rows) >= chunk_rows:
                yield _flatten(pd.DataFrame.from_records(rows))
                rows = []
    if rows:
        yield _flatten(pd.DataFrame.from_records(rows))


def decode(raw: bytes) -> tuple[str, str]:
    for enc in ("utf-8-sig", "cp1252", "latin-1"):
        try:
            return raw.decode(enc), enc
        except UnicodeDecodeError:
            continue
    return raw.decode("latin-1", errors="replace"), "latin-1"


def sniff_delimiter(header: str) -> str:
    counts = {d: header.count(d) for d in (";", ",", "\t", "|")}
    return max(counts, key=counts.get)


def iter_csv(path: str, chunk_rows: int, stats: dict) -> Iterator[pd.DataFrame]:
    with _open(path) as f:
        head = f.read(64 * 1024)
    text, encoding = decode(head)
    stats.update(encoding=encoding, delimiter=sniff_delimiter(text.split("\n", 1)[0]))

    def on_bad(_line):  # python engine callback: count, skip
        stats["bad_lines"] += 1
        return None

    with _open(path) as f:
        reader = pd.read_csv(f, sep=stats["delimiter"], dtype=str, keep_default_na=False,
                             na_values=["", "NULL", "null", "NaN", "N/A"], encoding=encoding,
                             encoding_errors="replace", on_bad_lines=on_bad, engine="python",
                             chunksize=chunk_rows)
        for chunk in reader:
            chunk.columns = [str(c).strip() for c in chunk.columns]
            yield chunk


def iter_records(path: str, name: str, chunk_rows: int, stats: dict) -> Iterator[pd.DataFrame]:
    """Yield DataFrames of at most chunk_rows rows. stats collects format and unreadable lines."""
    stats.setdefault("bad_lines", 0)
    fmt = file_format(name)
    stats["format"] = fmt
    yield from (iter_jsonl if fmt == "jsonl" else iter_csv)(path, chunk_rows, stats)
