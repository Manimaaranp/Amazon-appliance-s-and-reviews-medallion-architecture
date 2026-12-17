# 🧺 Amazon Appliances : brand trust & price vs. rating


The project combines **two real data sources**: **AWS S3** (object store) and **PostgreSQL** (database). The data flows through a **medallion architecture**
(bronze → silver → gold) and feeds a dashboard with **two business objectives**. The dashboard
**updates automatically** when new data arrives in either source.

The pipeline is built to be **robust** against schema changes, bad files, duplicates and outages. It
is also **observable**: data-quality metrics, alerts and a run history appear on their own dashboard tab.





## 1. Business case and objectives

Home appliances and spare parts are bought mostly on trust: customers cannot test them before buying.
A retailer that decides which brands to list, or a customer who decides how much to spend, wants to
know **which brands customers trust** and **whether a higher price buys a better product**.

Both objectives are answered by **joining the two sources** on Amazon's product id `parent_asin`:
the star rating of every review comes from **AWS S3**, the brand and price of the product from
**PostgreSQL**. Each objective has exactly one chart on the dashboard.

| # | Objective | Chart | From AWS S3 | From PostgreSQL |
|---|-----------|-------|-------------|-----------------|
| 1 | **Which brands do customers trust most and least?** | Bar chart: top 10 and bottom 10 brands by average rating, with the number of reviews (only brands with at least 500 reviews, `MIN_BRAND_REVIEWS`) | rating of every review | brand (`store`) of the product |
| 2 | **Does paying more get you a better-rated appliance?** | Bar chart: average rating per price band (under $25, $25–50, $50–100, $100–300, over $300), with the number of reviews | rating of every review | price of the product |

## 2. Data sources

Both sources are real data, used whole and unchanged. 
| Source | Storage | Records | What is used |
|--------|---------|---------|--------------|
| **Amazon Reviews 2023, Appliances, reviews file** (`Appliances.jsonl.gz`): one customer review per line, with star rating, title, text, product id (`parent_asin`), user id, time, helpful votes and verified purchase | AWS S3, landing bucket, folder `reviews/` | about 2.1 M reviews according to the dataset page (the exact number is shown on the dashboard) | star rating, product id, date |
| **Amazon Reviews 2023, Appliances, product file** (`meta_Appliances.jsonl.gz`): title, brand (`store`), category, price and average rating per product | PostgreSQL table `shop.products` | 94 k products | brand, price |

### Citation

> Yupeng Hou, Jiacheng Li, Zhankui He, An Yan, Xiusi Chen, Julian McAuley (2024).
> *Bridging Language and Items for Retrieval and Recommendation.* arXiv:2403.03952.
> Dataset: **Amazon Reviews 2023**, McAuley Lab, University of California San Diego,
> https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023. Category: Appliances. Accessed December 2026.


## 3. Architecture

```mermaid
flowchart LR
  subgraph Sources
    L["AWS S3 landing bucket<br/>reviews/Appliances.jsonl.gz"]
    P[("PostgreSQL<br/>schema shop<br/>products")]
  end
  subgraph Lake["AWS S3 lake bucket (parquet)"]
    B["bronze/<br/>raw, append-only<br/>+ lineage columns"]
    S["silver/<br/>typed, cleaned,<br/>de-duplicated"]
    Q["quarantine/<br/>rejected files & rows"]
  end
  G[("PostgreSQL<br/>schema gold<br/>(+ gold/ parquet)")]
  O[("PostgreSQL<br/>schema ops<br/>runs, DQ metrics,<br/>schema events")]
  D["Streamlit dashboard<br/>:8501"]
  L -- "new object (key+ETag)" --> B
  P -- "incremental (updated_at watermark)" --> B
  B --> S --> G --> D
  B -. invalid .-> Q
  S -. metrics .-> O --> D
```

| Layer | Where | What happens |
|-------|-------|--------------|
| **Landing** | `s3://<landing>/reviews/*.jsonl.gz` (or `.csv`), `shop.*` tables | Source systems. New data arrives here. |
| **Bronze** | `s3://<lake>/bronze/<entity>/ingest_date=YYYY-MM-DD/runNNNNNN_<file>_partNNNN.parquet` | Raw values kept as text (including the full review text), column names mapped to canonical names, lineage columns `_source`, `_ingested_at` and `_run_id`. Big files are read in chunks of 250,000 rows. Append-only. |
| **Silver** | `s3://<lake>/silver/<entity>/<entity>.parquet` | Types (Unix-millisecond time → date, price text → number, …), validation (bad rows → `quarantine/`), de-duplication (latest version wins). |
| **Gold** | Postgres schema `gold` (+ `s3://<lake>/gold/*.parquet`) | Reviews joined with products on `parent_asin`: `brand_trust` (objective 1), `rating_by_price` (objective 2), `kpis` (what is in each source). Each table is swapped in atomically, so the dashboard never reads a half-written table. |
| **Ops** | Postgres schema `ops` | `pipeline_runs`, `dq_metrics`, `schema_events`, `ingested_objects`, `watermarks`, `schema_registry`. |

**The join key between the two sources** is `parent_asin`, Amazon's product id. It appears in the
reviews (S3) and in the products (PostgreSQL).





## 4. How to run (step by step)

**Requirements:**
- **Python 3.12 or 3.13**. Python 3.14 is too new for some of the pinned libraries.
- An **AWS account**.
- **PostgreSQL 16**.
- A laptop with **8 GB RAM**. The first full build peaked at about 2 GB in testing.
- About **3 GB of free disk space**.

### Step 1: Python environment

Open the folder in VS Code, then open a terminal (*Terminal → New Terminal*):

```bash
python -m venv .venv                 # Windows with several Pythons: py -3.12 -m venv .venv
.venv\Scripts\activate               # Windows   (Mac/Linux: source .venv/bin/activate)
pip install -r requirements.txt
```

### Step 2: PostgreSQL

Create an empty database called `amazondb`. You can do it in pgAdmin (*Databases → Create →
Database…*, name `amazondb`) or in a terminal:

```bash
psql -U postgres -c "CREATE DATABASE amazondb;"
```

You do **not** need to create any tables. The code runs `sql/init.sql` (schemas `shop`, `gold` and
`ops`) on every start, and that is safe to repeat.

### Step 3: Download the real data (2 files)

Download both files in your browser and save them **unchanged** (do not unzip them) in the folder
`data/raw/` inside this project:

| File | Link |
|------|------|
| Reviews, 2.1 M | https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/review_categories/Appliances.jsonl.gz |
| Products, 94 k | https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/meta_categories/meta_Appliances.jsonl.gz |

```
data/raw/Appliances.jsonl.gz
data/raw/meta_Appliances.jsonl.gz
```

If your browser unpacks a file and saves it as `.jsonl`, that works too.

### Step 4: AWS S3 (in the AWS web console)

1. **Create two buckets**:
   - In the console, go to S3 → *Create bucket*.
   - Name the first one, for example `hari-amazon-landing-2026`, in region *Europe (Frankfurt) eu-central-1*.
   - Keep *Block all public access* turned on and leave everything else at the default, then click *Create bucket*.
   - Repeat for `hari-amazon-lake-2026`.
   - Bucket names must be unique worldwide, lowercase and without spaces.
2. **Upload the reviews file** into the landing bucket:
   - Open the landing bucket and click *Create folder*. Name the folder `reviews`.
   - Open the folder, click *Upload* → *Add files*, and select `data/raw/Appliances.jsonl.gz`.
   - Click *Upload*. The console uploads large files in parts on its own.
   - You can also skip this step, because `python -m pipeline.seed` uploads the file for you.
3. **Create an access key for the code**:
   - Go to IAM → *Users* → *Create user*, named `amazon-pipeline`.
   - Choose *Attach policies directly*, select `AmazonS3FullAccess` (or the bucket-only policy below), then click *Create user*.
   - Open the user → *Security credentials* → *Create access key* → *Command Line Interface (CLI)*.
   - Copy the **Access key** and the **Secret access key**. The secret is shown only once.

Bucket-only IAM policy (safer than full access; replace the bucket names):

```json
{"Version": "2012-10-17", "Statement": [
  {"Effect": "Allow", "Action": ["s3:ListBucket", "s3:CreateBucket", "s3:GetBucketLocation"],
   "Resource": ["arn:aws:s3:::hari-amazon-landing-2026", "arn:aws:s3:::hari-amazon-lake-2026"]},
  {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
   "Resource": ["arn:aws:s3:::hari-amazon-landing-2026/*", "arn:aws:s3:::hari-amazon-lake-2026/*"]}]}
```

Cost: about 1 GB stored plus a few thousand requests, which comes to cents.

### Step 5: Fill in `.env` and check the setup

Open `.env` and fill in every line marked `CHANGE`:
- the access key and secret from step 4,
- the region,
- the two bucket names,
- the PostgreSQL user, password and port.

Then run:

```bash
python -m scripts.check_setup
```

It checks `.env`, both data files, both buckets and the database, and says exactly what is wrong.

### Step 6: Run (three terminals, each with the venv activated, in the project folder)

```bash
# terminal 1, once (about a minute): upload reviews to S3 if needed, load the 94k products into PostgreSQL
python -m pipeline.seed

# terminal 2, keep running: bronze -> silver -> gold on every change (first run: several minutes against AWS)
python -m pipeline.run

# terminal 3, keep running: dashboard on http://localhost:8501
streamlit run dashboard/app.py
```

The pipeline log ends its first run with `Gold tables published`. Stopping and restarting never
loads anything twice. S3 files are remembered by their ETag, and database rows by an `updated_at`
watermark.

Unit tests: `pytest -q tests`

**Already ran the older version (with synthetic customers and orders)?** Stop the pipeline and run
`python -m scripts.reset_pipeline --yes` once. It deletes only what the pipeline derived (schemas
`gold` and `ops`, the old tables `shop.customers` and `shop.orders`, the lake bucket and the demo test
files) and keeps the real data. Then start `python -m pipeline.run` again.

## 5. Testing: new data updates the dashboard automatically

Keep the dashboard open; it refreshes itself. The pipeline picks up each change on its next poll, and
the dashboard shows it within about a minute.

| Scenario | Command | What you should see |
|----------|---------|---------------------|
| **New reviews** (object store) | `python -m scripts.add_reviews --n 20000` | A new review file lands in `reviews/`. The S3 review count goes up by 20,000, the date range moves one month on, and both charts are recalculated. These reviews are **simulated** (file name `demo_new_reviews_…`), because the real dataset is a finished snapshot. |
| **Price changes** (database) | `python -m scripts.update_products --price-change 60` | The 300 most-rated products become 60 % more expensive. The trigger marks the rows as changed, and products move to higher price bands in chart ②. |
| **Brand takeover** (database) | `python -m scripts.update_products --merge-brand "BRAND A" "BRAND B"` | All products of brand A now belong to brand B, and the brand ranking in chart ① changes. |
| Manual upload | Upload any review file in the same format into `reviews/` in the S3 console. | It is loaded like any other batch. |
| Manual SQL | `UPDATE shop.products SET price = 499 WHERE parent_asin = '<an id>';` | Picked up by the `updated_at` watermark. |

End-to-end test with a local S3-compatible store and **test files in exactly the Amazon format**
(2.1 M reviews, 94 k products; the sandbox used for development cannot download the real files):

```
seed                                                     products loaded, reviews uploaded
run 1  success  first full build                53 s     2.1 M reviews + 94 k products, peak RAM 1.8 GB
run 2  success  demo_new_reviews_….jsonl.gz      25 s     reviews +20,000, both charts updated
run 3  success  brand merge in shop.products      7 s     new top brand in chart ①
run 4  success  redelivery_….jsonl.gz (50,000 duplicates) -> 100 % duplicate rate, critical alert
run 5  success  partner_export_v2_….csv (renamed columns, ';')  -> mapped, warning
run 6  skipped  broken_export_….jsonl.gz (no rating)            -> quarantined, error
run 7  success  prices +60 % in shop.products     7 s     products move to higher price bands
run 8  success  shop.products column renamed + new column       -> mapped, warning
```

## 6. Robustness

| Scenario | How it is handled | Demo |
|----------|-------------------|------|
| **Columns renamed** (`rating` → `stars`, `user_id` → `reviewerID`, `parent_asin` → `product_id`, `timestamp` → `reviewTime`) | Data contracts (`pipeline/contracts.py`) match column names case- and punctuation-insensitively against known aliases. The file loads normally and a `renamed_columns` warning is logged. | `python -m scripts.inject_schema_change --kind renamed` |
| **Different file format** | JSON Lines and CSV, gzip or plain, are all accepted. CSV gets encoding fallback (UTF-8 → cp1252 → latin-1) and delimiter sniffing (`,` `;` tab `|`). Broken JSON lines are counted and skipped. | The renamed test file is a `;` CSV with text dates. |
| **New/extra columns** | Kept in bronze for lineage, ignored downstream, with an `extra_columns` warning. | same |
| **Missing optional column** | Added as NULL, with a warning. | same (no `text`) |
| **Missing required column** | The whole file is copied to `<lake>/quarantine/landing/…` and a `missing_required_columns` error is logged. Nothing from that file reaches bronze, and **the rest of the pipeline keeps running**. | `python -m scripts.inject_schema_change --kind missing` |
| **Database schema change** (`price` renamed to `list_price`, new `currency` column) | Live columns are read from `information_schema` on every extract, compared with `ops.schema_registry` and mapped via the contract. One event is logged per change, not per run. | `python -m scripts.inject_schema_change --kind db` (undo: `--kind db-revert`) |
| **Invalid values** | Types are coerced and validated: rating between 1 and 5, valid review time, product id and title present, price between 0 and 50,000. Bad rows go to `quarantine/silver/<entity>/`. Unparseable prices (`"—"`) become NULL and are counted; the product stays in objective 1. | visible as invalid rate and "products with a price" |
| **Duplicates / re-deliveries** | A file re-uploaded with the same content is skipped by (key, ETag). The same reviews in a new file are loaded to bronze and removed in silver. A changed database row (new `updated_at`) counts as a new version, not a duplicate. | `python -m scripts.inject_duplicates --rows 50000` |
| **Big files** | Read and written in chunks (`CHUNK_ROWS`). If a file fails halfway, its parts already written are deleted again, so bronze never holds half a file. Silver reads only the columns it needs, and the long review texts stay in bronze. | — |
| **Unknown folder / unreadable / empty file** | Quarantined with an event. It never crashes the loop. | — |
| **Late or changed DB rows** | Incremental extract per table on `updated_at` (a trigger keeps it current on UPDATE), with a 2-second safety cut-off for transactions still in flight. Falls back to a full reload if the column disappears. | — |
| **Source down / run fails** | The error is stored in `ops.pipeline_runs` and shown in red on the dashboard. The loop continues, and a failed run triggers a full silver and gold rebuild from bronze on the next poll (60 s back-off). | Stop PostgreSQL or disconnect the internet for a minute. |
| **Idempotency** | Seed and pipeline can be restarted at any time. Silver and gold are rebuilt deterministically from bronze. | Stop and restart `python -m pipeline.run`. |

## 7. Observability (🩺 *Data health* section of the dashboard)

* **Five numbers**: last pipeline run and its status, duplicate rate of the newest review batch,
  invalid rows in silver, quarantined files, and schema events in the last 24 h.
* **Alerts**, with thresholds from `.env`:
  * Critical: duplicate rate of the newest batch above `ALERT_DUPLICATE_RATE` (5 %).
  * Warning: cumulative duplicate rate in silver above 5 %.
  * Warning: invalid-row rate above `ALERT_INVALID_RATE` (10 %).
  * Warning: more than `ALERT_ORPHAN_RATE` (15 %) of the reviews cannot be matched to a product.
  * Warning: data older than `ALERT_FRESHNESS_MINUTES`.
  * Critical: last run failed, or a file was quarantined in the last 24 h.
  * Warning: schema changes in the last 24 h.
* **Details** (collapsed): data-quality metrics per layer and entity (rows in and out, duplicates,
  invalid rows, null rate), schema events and the run history. Per-column null rates and the share of
  products without a price are in `ops.dq_metrics.details`.

## 8. Dashboard (one page)

1. **What is in each source**: reviews in AWS S3 (count, files, date range), products in PostgreSQL
   (count, brands, products with a price) and how many reviews were matched to a product.
2. **① Which brands do customers trust most and least?** One bar chart with the top 10 (blue) and
   bottom 10 (orange) brands, each labelled with its average rating and number of reviews. A table
   view is available below it.
3. **② Does paying more get you a better-rated appliance?** One bar chart with the average rating
   per price band, labelled with the rating and number of reviews, plus a one-line summary.
4. **🩺 Data health**: see section 7.

## 9. Repository structure

```
amazon-appliances-pipeline/
├── pipeline/
│   ├── config.py            # reads .env; data source settings
│   ├── storage.py           # AWS S3 helpers (boto3)
│   ├── db.py                # PostgreSQL helpers (psycopg), auto-creates schemas
│   ├── contracts.py         # data contracts, column aliases, chunked JSONL/CSV reader  (robustness)
│   ├── bronze.py            # landing -> bronze (S3 objects + incremental DB extract)
│   ├── silver.py            # bronze -> silver (types, validation, dedupe, DQ metrics)
│   ├── gold.py              # silver -> gold (reviews x products: brand trust, rating by price)
│   ├── run.py               # polling orchestrator, run bookkeeping, self-healing
│   └── seed.py              # upload reviews to S3, load products into PostgreSQL
├── dashboard/app.py         # Streamlit dashboard (one page: 2 charts + data health)
├── scripts/
│   ├── check_setup.py       # checks .env, data files, S3, PostgreSQL
│   ├── add_reviews.py       # test: new data in the object store (simulated reviews)
│   ├── update_products.py   # test: changed data in the database (prices, brand takeover)
│   ├── reset_pipeline.py    # start again from a clean state (keeps the real data)
│   ├── inject_duplicates.py # test: observability (duplicate-rate alert)
│   └── inject_schema_change.py  # test: robustness (renamed / missing columns, DB change)
├── sql/init.sql             # shop.products + schemas gold / ops
├── tests/test_contracts.py  # unit tests (pytest)
├── data/raw/                # the two downloaded files (git-ignored)
├── .env.example             # template; .env is your copy (git-ignored)
├── .streamlit/config.toml   # dashboard theme
├── requirements.txt
├── README.md
└── ai_prompts.txt           # prompts used with AI tools (submission requirement)
```

## 10. Limitations and next steps

* The reviews are a research snapshot that ends in **September 2023**. New reviews in the live demo
  are simulated and clearly labelled.
* Average rating is a simple mean. A brand with few reviews could rank by chance, which is why only
  brands with at least `MIN_BRAND_REVIEWS` reviews are ranked.
* About half of the products have no price on Amazon, so objective 2 uses only the priced ones.
* Silver is rebuilt per entity from all bronze files. With much larger data this would become an
  incremental merge (for example Delta Lake or Iceberg `MERGE`).
* The loop polls every 20 s instead of using event-driven ingestion (S3 event notifications → queue).
* Credentials sit in a local, git-ignored `.env`. A real deployment would use IAM roles and a secrets manager.
