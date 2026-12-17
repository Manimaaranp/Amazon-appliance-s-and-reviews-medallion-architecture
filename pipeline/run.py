"""Orchestrator: a small polling loop (no Airflow needed for a local demo).

Every POLL_SECONDS it checks both sources for new data. If anything changed, it runs
bronze -> silver -> gold for the affected entities and records the run in ops.pipeline_runs.
A failing run is logged with its error and the loop keeps going (self-healing on the next poll).
"""
from __future__ import annotations

import logging
import time
import traceback

from pipeline import bronze, config, db, gold, silver, storage

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("pipeline")



def start_run(trigger: str) -> int:
    return db.execute("INSERT INTO ops.pipeline_runs (trigger) VALUES (%s) RETURNING run_id", (trigger,))[0][0]


def finish_run(run_id: int, status: str, error: str | None = None) -> None:
    db.execute(
        "UPDATE ops.pipeline_runs SET status=%s, finished_at=now(), error=%s, "
        "duration_s=EXTRACT(EPOCH FROM now()-started_at) WHERE run_id=%s",
        (status, error, run_id),
    )


def run_once(force: bool = False) -> bool:
    pending = bronze.pending_landing_objects()
    tables_new = bronze.changed_tables()
    # Silver tables that are missing although their bronze data exists (first start, or lost files).
    missing_silver = [e for e in silver.SILVER_ENTITIES
                      if not silver.silver_exists(e) and storage.list_objects(config.BUCKET_LAKE, f"bronze/{e}/")]
    # Self-healing: if the previous run failed, rebuild silver+gold from bronze (with 60s back-off).
    last = db.execute("SELECT status, finished_at < now() - interval '60 seconds' "
                      "FROM ops.pipeline_runs ORDER BY run_id DESC LIMIT 1")
    retry = bool(last and last[0][0] == "failed" and last[0][1])
    if retry:
        force = True
        missing_silver = list(silver.SILVER_ENTITIES)
    if not (pending or tables_new or missing_silver or force):
        return False

    trigger = []
    if pending:
        trigger.append(f"{len(pending)} new object(s): " + ", ".join(o["Key"] for o in pending[:5]))
    if tables_new:
        trigger.append("new/changed rows in " + ", ".join(f"shop.{t}" for t in tables_new))
    if retry:
        trigger.append("retry after failed run")
    elif missing_silver and not trigger:
        trigger.append("initial build")
    run_id = start_run("; ".join(trigger) or "manual")
    log.info("Run %s started (%s)", run_id, trigger)
    try:
        batch = bronze.ingest_landing(run_id, pending) if pending else {}
        for table in tables_new:
            batch.update(bronze.ingest_table(run_id, table))

        to_build = set(missing_silver)
        for entity in batch:
            to_build.add(entity)
        for entity in silver.SILVER_ENTITIES:  # fixed order: reference data first
            if entity in to_build:
                silver.build_entity(entity, run_id, batch.get(entity))

        if not all(silver.silver_exists(e) for e in silver.SILVER_ENTITIES):
            finish_run(run_id, "skipped", "waiting for data from all sources before building gold")
            return True
        if batch or missing_silver or force:
            gold.build(run_id)
            finish_run(run_id, "success")
        else:
            finish_run(run_id, "skipped", "no new rows loaded (new files quarantined or nothing new); gold unchanged")
        return True
    except Exception as e:
        log.error("Run %s failed: %s", run_id, e)
        finish_run(run_id, "failed", f"{e}\n{traceback.format_exc()[-1500:]}")
        return True


def main() -> None:
    db.wait_for_db()
    db.ensure_schema()
    storage.wait_for_store()
    storage.ensure_bucket(config.BUCKET_LANDING)
    storage.ensure_bucket(config.BUCKET_LAKE)
    log.info("Pipeline watching s3://%s and postgres shop.* every %ss", config.BUCKET_LANDING, config.POLL_SECONDS)
    while True:
        try:
            run_once()
        except Exception as e:  # e.g. a source is temporarily down: log and retry next poll
            log.error("Poll failed: %s", e)
        time.sleep(config.POLL_SECONDS)


if __name__ == "__main__":
    main()
