"""Postgres helpers (source system + warehouse)."""
import io
import os
import json
import time

import pandas as pd
import psycopg
from sqlalchemy import create_engine, text

from pipeline import config

DSN = (
    f"host={config.PG_HOST} port={config.PG_PORT} dbname={config.PG_DB} "
    f"user={config.PG_USER} password={config.PG_PASSWORD}"
)
SQLA_URL = (
    f"postgresql+psycopg://{config.PG_USER}:{config.PG_PASSWORD}"
    f"@{config.PG_HOST}:{config.PG_PORT}/{config.PG_DB}"
)

_engine = None


def engine():
    global _engine
    if _engine is None:
        _engine = create_engine(SQLA_URL, pool_pre_ping=True)
    return _engine


def connect():
    return psycopg.connect(DSN, autocommit=True)


def wait_for_db(timeout_s: int = 120) -> None:
    deadline = time.time() + timeout_s
    while True:
        try:
            with connect() as c:
                c.execute("SELECT 1")
            return
        except psycopg.OperationalError:
            if time.time() > deadline:
                raise
            time.sleep(2)


def ensure_schema() -> None:
    """Create the schemas/tables from sql/init.sql if they do not exist yet (safe to run every start)."""
    path = os.path.join(config.PROJECT_ROOT, "sql", "init.sql")
    with open(path, encoding="utf-8") as f, connect() as c:
        c.execute(f.read())


def query_df(sql: str, params: dict | None = None) -> pd.DataFrame:
    with engine().connect() as c:
        return pd.read_sql(text(sql), c, params=params or {})


def execute(sql: str, params: tuple | dict | None = None):
    with connect() as c:
        cur = c.execute(sql, params)
        try:
            return cur.fetchall()
        except psycopg.ProgrammingError:
            return None


def copy_query_to_df(sql: str) -> pd.DataFrame:
    """Fast extract using COPY ... TO STDOUT. Every column comes back as a string (bronze = raw)."""
    buf = io.BytesIO()
    with connect() as c, c.cursor() as cur:
        with cur.copy(f"COPY ({sql}) TO STDOUT WITH (FORMAT csv, HEADER true)") as cp:
            for chunk in cp:
                buf.write(chunk)
    buf.seek(0)
    return pd.read_csv(buf, dtype=str, keep_default_na=False, na_values=[""])


def copy_df_into(df: pd.DataFrame, table: str, columns: list[str]) -> None:
    buf = io.StringIO()
    df[columns].to_csv(buf, index=False, header=False)
    buf.seek(0)
    with connect() as c, c.cursor() as cur:
        with cur.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv)") as cp:
            while data := buf.read(1 << 20):
                cp.write(data)


def replace_table(df: pd.DataFrame, schema: str, table: str) -> None:
    """Atomically swap a gold table: write to a staging table, then rename inside one transaction,
    so the dashboard never sees a half-written table."""
    stg = f"_stg_{table}"
    df.to_sql(stg, engine(), schema=schema, if_exists="replace", index=False, chunksize=10000)
    with engine().begin() as c:
        c.execute(text(f'DROP TABLE IF EXISTS {schema}."{table}"'))
        c.execute(text(f'ALTER TABLE {schema}."{stg}" RENAME TO "{table}"'))


def log_schema_event(run_id, source, entity, severity, event, details: dict) -> None:
    execute(
        "INSERT INTO ops.schema_events (run_id, source, entity, severity, event, details) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (run_id, source, entity, severity, event, json.dumps(details)),
    )
