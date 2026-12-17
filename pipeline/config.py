"""Central configuration, read from environment variables (see .env)."""
import os

from dotenv import load_dotenv

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# All settings come from the .env file in the project folder (the only file you need to edit).
load_dotenv(os.path.join(PROJECT_ROOT, ".env"))


def _get(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None or value == "":
        if default is None:
            raise RuntimeError(f"Missing required environment variable {name} (fill it in .env)")
        return default
    return value


S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL") or None  # empty -> real AWS S3
# Empty keys -> boto3 falls back to ~/.aws/credentials (from `aws configure`).
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY") or None
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY") or None
S3_REGION = _get("S3_REGION", "eu-central-1")
BUCKET_LANDING = _get("BUCKET_LANDING")
BUCKET_LAKE = _get("BUCKET_LAKE")

PG_HOST = _get("PG_HOST", "localhost")
PG_PORT = int(_get("PG_PORT", "5432"))
PG_USER = _get("PG_USER", "postgres")
PG_PASSWORD = os.getenv("PG_PASSWORD") or ""
PG_DB = _get("PG_DB", "amazondb")

POLL_SECONDS = int(_get("POLL_SECONDS", "20"))
RANDOM_SEED = int(_get("RANDOM_SEED", "42"))

ALERT_DUPLICATE_RATE = float(_get("ALERT_DUPLICATE_RATE", "0.05"))
ALERT_INVALID_RATE = float(_get("ALERT_INVALID_RATE", "0.10"))
ALERT_ORPHAN_RATE = float(_get("ALERT_ORPHAN_RATE", "0.15"))
ALERT_FRESHNESS_MINUTES = int(_get("ALERT_FRESHNESS_MINUTES", "60"))

DATA_DIR = os.path.join(PROJECT_ROOT, os.getenv("DATA_DIR") or "data")
RAW_DIR = os.path.join(DATA_DIR, "raw")

# Real source: Amazon Reviews 2023, McAuley Lab, UC San Diego (Hou et al., 2024), category Appliances.
# Both files are used whole, exactly as published (gzip-compressed JSON Lines).
DATASET_PAGE = "https://amazon-reviews-2023.github.io/"
REVIEWS_URL = ("https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/review_categories/"
               "Appliances.jsonl.gz")
PRODUCTS_URL = ("https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/meta_categories/"
                "meta_Appliances.jsonl.gz")
REVIEWS_FILE = _get("REVIEWS_FILE", "Appliances.jsonl.gz")
PRODUCTS_FILE = _get("PRODUCTS_FILE", "meta_Appliances.jsonl.gz")

# Objective settings
MIN_BRAND_REVIEWS = int(_get("MIN_BRAND_REVIEWS", "500"))  # brands with fewer reviews are not ranked
PRICE_BANDS = [0, 25, 50, 100, 300, float("inf")]
PRICE_BAND_LABELS = ["Under $25", "$25-50", "$50-100", "$100-300", "Over $300"]

# Rows per chunk when reading big files (lower it if your laptop has little RAM)
CHUNK_ROWS = int(_get("CHUNK_ROWS", "250000"))
