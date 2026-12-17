-- Runs automatically on every start of the seed/pipeline (everything is IF NOT EXISTS, safe to repeat).
-- Schema "shop": the product catalogue (real Amazon Appliances products).
-- Schema "gold": curated, dashboard-ready tables written by the pipeline.
-- Schema "ops":  pipeline state and observability metrics.

CREATE SCHEMA IF NOT EXISTS shop;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;

-- ---------------- Source system ----------------
-- Real Amazon product catalogue, category Appliances (loaded from meta_Appliances.jsonl.gz).
CREATE TABLE IF NOT EXISTS shop.products (
    parent_asin     TEXT PRIMARY KEY,     -- Amazon product id, also used in the reviews
    title           TEXT NOT NULL,
    brand           TEXT,                 -- "store" in the Amazon file
    main_category   TEXT,
    category        TEXT,
    price           NUMERIC(10, 2),       -- NULL when Amazon shows no price
    average_rating  NUMERIC(3, 2),
    rating_number   INTEGER,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Keep updated_at honest so the incremental (watermark) extract also sees changed rows
-- (for example a product whose price changes).
CREATE OR REPLACE FUNCTION shop.touch_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DO $$
DECLARE t TEXT;
BEGIN
    FOREACH t IN ARRAY ARRAY['products'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = t || '_touch') THEN
            EXECUTE format('CREATE TRIGGER %I BEFORE UPDATE ON shop.%I FOR EACH ROW '
                           'EXECUTE FUNCTION shop.touch_updated_at()', t || '_touch', t);
        END IF;
    END LOOP;
END $$;

-- ---------------- Pipeline state / observability ----------------
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id       BIGSERIAL PRIMARY KEY,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ,
    status       TEXT NOT NULL DEFAULT 'running',   -- running | success | failed | skipped
    trigger      TEXT,
    duration_s   NUMERIC,
    error        TEXT
);

CREATE TABLE IF NOT EXISTS ops.dq_metrics (
    run_id          BIGINT REFERENCES ops.pipeline_runs(run_id),
    measured_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    layer           TEXT NOT NULL,      -- bronze | silver | gold
    entity          TEXT NOT NULL,
    rows_in         BIGINT,
    rows_out        BIGINT,
    duplicate_rows  BIGINT,
    duplicate_rate  NUMERIC,
    invalid_rows    BIGINT,
    invalid_rate    NUMERIC,
    null_rate       NUMERIC,
    details         JSONB
);

CREATE TABLE IF NOT EXISTS ops.schema_events (
    event_id      BIGSERIAL PRIMARY KEY,
    detected_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    run_id        BIGINT,
    source        TEXT NOT NULL,
    entity        TEXT NOT NULL,
    severity      TEXT NOT NULL,        -- info | warning | error
    event         TEXT NOT NULL,
    details       JSONB
);

CREATE TABLE IF NOT EXISTS ops.ingested_objects (
    object_key    TEXT NOT NULL,
    etag          TEXT NOT NULL,
    entity        TEXT NOT NULL,
    status        TEXT NOT NULL,        -- loaded | quarantined
    rows_loaded   BIGINT,
    bronze_key    TEXT,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    run_id        BIGINT,
    PRIMARY KEY (object_key, etag)
);

CREATE TABLE IF NOT EXISTS ops.watermarks (
    source        TEXT PRIMARY KEY,
    last_updated  TIMESTAMPTZ,
    last_id       BIGINT
);

CREATE TABLE IF NOT EXISTS ops.schema_registry (
    source        TEXT PRIMARY KEY,
    columns       JSONB NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
