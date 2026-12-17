"""BRONZE: land raw data from both sources into the lake, unchanged except for column-name mapping
and lineage columns (_source, _ingested_at, _run_id). Append-only parquet, one folder per entity.

  * Object store: every new object in the landing bucket (reviews/<file>.jsonl.gz or .csv) is ingested
    once, tracked by (key, ETag), so re-uploading identical content is a no-op. Big files are read in
    chunks (CHUNK_ROWS) and written as several parquet parts, so a 2 M-row file never sits in RAM at once.
  * Postgres: incremental extract of shop.products using an updated_at watermark (only new or changed rows are copied).
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import os
import re
import tempfile

import pandas as pd

from pipeline import config, db, storage
from pipeline.contracts import CONTRACTS, SchemaError, apply_contract, iter_records, map_columns, schema_events

log = logging.getLogger(__name__)
FILE_ENTITIES = ("reviews",)
DB_SCHEMA = "shop"
DB_TABLES = ("products",)  # entity == table name in schema shop


def _now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def _stem(name: str) -> str:
    base = os.path.basename(name)
    base = re.sub(r"\.(jsonl|json|ndjson|csv|tsv|txt)(\.gz)?$", "", base, flags=re.I)
    return re.sub(r"[^A-Za-z0-9_\-]", "_", base)


def _bronze_key(entity: str, run_id: int, name: str, part: int = 0) -> str:
    day = dt.date.today().isoformat()
    return f"bronze/{entity}/ingest_date={day}/run{run_id:06d}_{_stem(name)}_part{part:04d}.parquet"


def _as_strings(df: pd.DataFrame) -> pd.DataFrame:
    """Bronze keeps raw values as text (types are fixed in silver)."""
    return df.astype({c: "string" for c in df.columns if c != "_run_id"})


# ------------------------------------------------------------------ object store
def _seen_objects() -> set[tuple[str, str]]:
    rows = db.execute("SELECT object_key, etag FROM ops.ingested_objects") or []
    return {(r[0], r[1]) for r in rows}


def pending_landing_objects() -> list[dict]:
    seen = _seen_objects()
    objs = storage.list_objects(config.BUCKET_LANDING)
    new = [o for o in objs if (o["Key"], o["ETag"].strip('"')) not in seen and not o["Key"].endswith("/")]
    return sorted(new, key=lambda o: o["LastModified"])


def _record_object(key, etag, entity, status, rows, bronze_key, run_id):
    db.execute(
        "INSERT INTO ops.ingested_objects (object_key, etag, entity, status, rows_loaded, bronze_key, run_id) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
        (key, etag, entity, status, rows, bronze_key, run_id),
    )


def _quarantine_object(key: str, etag: str, entity: str, run_id: int, reason: str, details: dict):
    qkey = f"quarantine/landing/{key}"
    storage.copy_object(config.BUCKET_LANDING, key, config.BUCKET_LAKE, qkey)
    db.log_schema_event(run_id, key, entity, "error", reason, {**details, "quarantined_to": qkey})
    _record_object(key, etag, entity, "quarantined", 0, qkey, run_id)
    log.warning("Quarantined %s: %s %s", key, reason, details)


def _ingest_file(run_id: int, key: str, entity: str, path: str) -> tuple[int, int, dict]:
    """Read one landing file in chunks and write bronze parts. Returns (rows, parts, stats).
    Raises SchemaError if a chunk misses required columns (nothing is kept from that file then)."""
    contract = CONTRACTS[entity]
    stats: dict = {}
    rows = parts = 0
    written: list[str] = []
    try:
        for chunk in iter_records(path, key, config.CHUNK_ROWS, stats):
            chunk, report = apply_contract(chunk, contract)
            if parts == 0:  # log schema findings once per file
                for severity, event, details in schema_events(report, contract):
                    db.log_schema_event(run_id, key, entity, severity, event, details)
            chunk["_source"] = f"s3://{config.BUCKET_LANDING}/{key}"
            chunk["_ingested_at"] = _now()
            chunk["_run_id"] = run_id
            bkey = _bronze_key(entity, run_id, key, parts)
            storage.write_parquet(_as_strings(chunk), config.BUCKET_LAKE, bkey)
            written.append(bkey)
            rows += len(chunk)
            parts += 1
            log.info("Bronze <- %s part %d (%d rows so far)", key, parts, rows)
    except Exception:
        for bkey in written:  # never leave half a file in bronze
            storage.delete_object(config.BUCKET_LAKE, bkey)
        raise
    return rows, parts, stats


def ingest_landing(run_id: int, objects: list[dict]) -> dict[str, dict]:
    """Returns {entity: {"rows": n, "files": k, "bad_lines": b}} for successfully loaded data."""
    loaded: dict[str, dict] = {}
    tmp_dir = os.path.join(config.DATA_DIR, "tmp")
    os.makedirs(tmp_dir, exist_ok=True)
    for obj in objects:
        key, etag = obj["Key"], obj["ETag"].strip('"')
        entity = key.split("/", 1)[0].lower() if "/" in key else "(root)"
        if entity not in FILE_ENTITIES:
            _quarantine_object(key, etag, entity, run_id, "unknown_entity_folder",
                               {"expected_folders": [f"{e}/" for e in FILE_ENTITIES]})
            continue
        fd, path = tempfile.mkstemp(dir=tmp_dir, suffix="_" + os.path.basename(key))
        os.close(fd)
        try:
            storage.download_file(config.BUCKET_LANDING, key, path)
            rows, parts, stats = _ingest_file(run_id, key, entity, path)
        except SchemaError as e:
            _quarantine_object(key, etag, entity, run_id, "missing_required_columns", e.report)
            continue
        except Exception as e:  # unreadable / corrupt file must not stop the pipeline
            _quarantine_object(key, etag, entity, run_id, "unreadable_file", {"error": str(e)[:500]})
            continue
        finally:
            os.remove(path)

        if rows == 0:
            _quarantine_object(key, etag, entity, run_id, "empty_file", {"bad_lines": stats.get("bad_lines", 0)})
            continue
        if stats.get("bad_lines"):
            db.log_schema_event(run_id, key, entity, "warning", "unparseable_lines", {"count": stats["bad_lines"]})
        _record_object(key, etag, entity, "loaded", rows, _bronze_key(entity, run_id, key, 0), run_id)
        agg = loaded.setdefault(entity, {"rows": 0, "files": 0, "bad_lines": 0})
        agg["rows"] += rows
        agg["files"] += 1
        agg["bad_lines"] += stats.get("bad_lines", 0)
        log.info("Bronze <- %s done: %d rows in %d part(s), %s", key, rows, parts, stats)
    return loaded


# ------------------------------------------------------------------ postgres
def _table_columns(table: str) -> list[str]:
    rows = db.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
        (DB_SCHEMA, table),
    )
    return [r[0] for r in rows or []]


def _watermark(source: str):
    rows = db.execute("SELECT last_updated, last_id FROM ops.watermarks WHERE source=%s", (source,))
    return rows[0] if rows else (None, None)


def _check_db_schema(run_id: int | None, source: str, entity: str, columns: list[str]) -> dict:
    """Compare live table columns with the contract; log only when the column set changes."""
    mapping, report = map_columns(columns, CONTRACTS[entity])
    prev = db.execute("SELECT columns FROM ops.schema_registry WHERE source=%s", (source,))
    if not prev or prev[0][0] != columns:
        if prev:  # first sighting is the baseline, not a change
            db.log_schema_event(run_id, source, entity, "warning", "table_columns_changed",
                                {"before": prev[0][0], "after": columns})
            for severity, event, details in schema_events(report, CONTRACTS[entity]):
                db.log_schema_event(run_id, source, entity, severity, event, details)
        db.execute(
            "INSERT INTO ops.schema_registry (source, columns) VALUES (%s, %s) "
            "ON CONFLICT (source) DO UPDATE SET columns=EXCLUDED.columns, updated_at=now()",
            (source, json.dumps(columns)),
        )
    report["mapping"] = mapping
    return report


def _updated_col(table: str) -> str | None:
    mapping, _ = map_columns(_table_columns(table), CONTRACTS[table])
    return next((k for k, v in mapping.items() if v == "updated_at"), None)


def changed_tables() -> list[str]:
    """Cheap check (one small query per table) used by the polling loop."""
    out = []
    for table in DB_TABLES:
        if not _table_columns(table):
            continue
        source = f"{DB_SCHEMA}.{table}"
        wm_time, wm_count = _watermark(source)
        upd = _updated_col(table)
        if upd is None:  # no change-tracking column -> compare row counts
            n = db.execute(f"SELECT count(*) FROM {source}")[0][0]
            if n and n != wm_count:
                out.append(table)
            continue
        # Rows younger than 2 s may still be committing; the extract waits for them (see ingest_table).
        latest = db.execute(f'SELECT max("{upd}") FROM {source} WHERE "{upd}" <= now() - interval \'2 seconds\'')[0][0]
        if latest is not None and (wm_time is None or latest > wm_time):
            out.append(table)
    return out


def ingest_table(run_id: int, table: str) -> dict[str, dict]:
    source = f"{DB_SCHEMA}.{table}"
    report = _check_db_schema(run_id, source, table, _table_columns(table))
    if report["missing_required"]:
        db.log_schema_event(run_id, source, table, "error", "missing_required_columns",
                            {"columns": report["missing_required"]})
        return {}
    upd = next((k for k, v in report["mapping"].items() if v == "updated_at"), None)

    cutoff = db.execute("SELECT now() - interval '2 seconds'")[0][0]
    wm_time, _ = _watermark(source)
    if upd is None:  # full reload; silver keeps the latest version per key
        sql, new_wm = f"SELECT * FROM {source}", None
    else:
        where = f"\"{upd}\" <= '{cutoff.isoformat()}'"
        if wm_time is not None:
            where += f" AND \"{upd}\" > '{wm_time.isoformat()}'"
        sql, new_wm = f"SELECT * FROM {source} WHERE {where}", cutoff

    df = db.copy_query_to_df(sql)
    total = db.execute(f"SELECT count(*) FROM {source}")[0][0]
    db.execute(
        "INSERT INTO ops.watermarks (source, last_updated, last_id) VALUES (%s,%s,%s) "
        "ON CONFLICT (source) DO UPDATE SET last_updated=COALESCE(EXCLUDED.last_updated, ops.watermarks.last_updated), "
        "last_id=EXCLUDED.last_id",
        (source, new_wm, total),
    )
    if not len(df):
        return {}
    df, _ = apply_contract(df, CONTRACTS[table])
    df["_source"] = f"postgres://{source}"
    df["_ingested_at"] = _now()
    df["_run_id"] = run_id
    step = config.CHUNK_ROWS * 2
    for part, start in enumerate(range(0, len(df), step)):
        storage.write_parquet(_as_strings(df.iloc[start:start + step]), config.BUCKET_LAKE,
                              _bronze_key(table, run_id, table, part))
    log.info("Bronze <- %s (%d rows)", source, len(df))
    return {table: {"rows": len(df), "files": 1, "bad_lines": 0}}
