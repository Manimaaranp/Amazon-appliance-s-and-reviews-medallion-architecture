"""Run this first:  python -m scripts.check_setup
Checks the .env values, the two data files, the AWS S3 buckets and the PostgreSQL connection,
and tells you exactly what is missing."""
import os
import sys

OK, BAD = "[ OK ]", "[FAIL]"
problems = 0


def check(label, fn):
    global problems
    try:
        detail = fn()
        print(f"{OK} {label}" + (f" - {detail}" if detail else ""))
    except Exception as e:  # show the reason, keep checking the rest
        problems += 1
        print(f"{BAD} {label}\n       {type(e).__name__}: {str(e)[:300]}")


def fail(msg):
    raise RuntimeError(msg)


def main():
    from pipeline import config, db, storage

    root = config.PROJECT_ROOT
    check(".env file present", lambda: None if os.path.exists(os.path.join(root, ".env"))
          else fail("copy .env.example to .env and fill it in"))
    check("PG_PASSWORD set", lambda: None if config.PG_PASSWORD else fail("PG_PASSWORD is empty in .env"))

    def data_file(name, url):
        def _f():
            for candidate in (name, name.removesuffix(".gz")):
                path = os.path.join(config.RAW_DIR, candidate)
                if os.path.exists(path):
                    return f"{path} ({os.path.getsize(path) / 1e6:,.0f} MB)"
            fail(f"not found in {config.RAW_DIR} - download {url} and save it there (README step 3)")
        return _f
    check("Reviews file (real data)", data_file(config.REVIEWS_FILE, config.REVIEWS_URL))
    check("Products file (real data)", data_file(config.PRODUCTS_FILE, config.PRODUCTS_URL))

    def s3_bucket(name):
        def _f():
            try:
                storage.s3().head_bucket(Bucket=name)
            except Exception as e:
                if "404" in str(e) or "Not Found" in str(e):
                    fail(f"bucket {name} not found - create it in the S3 console (README step 4) "
                         "or let `python -m pipeline.seed` create it")
                raise
            objs = storage.list_objects(name)
            return f"reachable, {len(objs)} object(s)" + (
                ": " + ", ".join(o["Key"] for o in objs[:5]) if objs else "")
        return _f
    check(f"S3 landing bucket {config.BUCKET_LANDING}", s3_bucket(config.BUCKET_LANDING))
    check(f"S3 lake bucket {config.BUCKET_LAKE}", s3_bucket(config.BUCKET_LAKE))

    def pg():
        v = db.execute("SELECT version()")[0][0]
        db.ensure_schema()
        return v.split(",")[0] + "; schemas shop/gold/ops ready"
    check(f"PostgreSQL {config.PG_USER}@{config.PG_HOST}:{config.PG_PORT}/{config.PG_DB}", pg)

    print("\nAll good - next: python -m pipeline.seed" if not problems
          else f"\n{problems} problem(s) - fix them in .env / AWS / PostgreSQL and run this again.")
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
