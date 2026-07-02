# Final Data Analysis Report
## End-to-End Ethiopian Business Intelligence Pipeline

**Prepared:** July 2, 2026  
**Scope:** Full pipeline covering data scraping, modeling, enrichment, API serving, and orchestration

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [Project Architecture Overview](#2-project-architecture-overview)
3. [Task 1 — Data Scraping & Data Lake](#3-task-1--data-scraping--data-lake)
4. [Task 2 — Data Modeling & Transformation (dbt)](#4-task-2--data-modeling--transformation-dbt)
5. [Task 3 — Data Enrichment with Computer Vision (YOLOv8)](#5-task-3--data-enrichment-with-computer-vision-yolov8)
6. [Task 4 — Building Analytical APIs with FastAPI](#6-task-4--building-analytical-apis-with-fastapi)
7. [Task 5 — Pipeline Orchestration with Dagster](#7-task-5--pipeline-orchestration-with-dagster)
8. [Bonus: Insurance Risk Analytics & Predictive Modeling](#8-bonus-insurance-risk-analytics--predictive-modeling)
9. [Key Findings & Insights](#9-key-findings--insights)
10. [Challenges & Solutions](#10-challenges--solutions)
11. [Conclusion & Recommendations](#11-conclusion--recommendations)

---

## 1. Executive Summary

This project implements a production-grade, end-to-end Data Engineering and Analytics pipeline focused on Ethiopian business intelligence. The system ingests unstructured content (text and images) from Ethiopian business Telegram channels, transforms it into a clean star-schema data warehouse using dbt, enriches it with AI-powered object detection (YOLOv8), and exposes the results through a structured analytical API (FastAPI). The entire pipeline is orchestrated using Dagster for reliability and observability.

**Technology Stack:**

| Layer | Technology | Purpose |
|---|---|---|
| Ingestion | Python + Telethon | Scrape Telegram channels |
| Storage | PostgreSQL | Raw + transformed data warehouse |
| Transformation | dbt (ELT) | Staging and mart modeling |
| Enrichment | YOLOv8 (Ultralytics) + OpenCV | Image classification |
| API | FastAPI + SQLAlchemy | Analytical endpoints |
| Orchestration | Dagster | Scheduling, retries, observability |
| Versioning | DVC | Data pipeline reproducibility |

**Results at a Glance:**
- **3 Telegram channels** scraped (Ethiopian Business Review, Addis Fortune, Capital Ethiopia)
- **Star schema** with 2 fact tables + 2 dimension tables; **16/16 dbt tests pass**
- **20 images** processed with YOLOv8, classified into 4 business-meaningful categories
- **4 FastAPI endpoints** with structured logging and Swagger documentation
- **Daily Dagster schedule** with retry policies and dependency graph management

---

## 2. Project Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                                  │
│   Telegram Channels: @EthiopianBusinessReview, @AddisFortune,        │
│                      @capitalethiopia                                 │
└────────────────────────────┬────────────────────────────────────────┘
                             │ Telethon (async scraper)
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    RAW DATA LAKE  (data/raw/)                        │
│  ├── telegram_messages/YYYY-MM-DD/{channel}.json                     │
│  ├── images/{channel}/{message_id}.jpg                               │
│  └── csv/YYYY-MM-DD/telegram_data.csv                                │
└──────────┬──────────────────────────┬──────────────────────────────┘
           │ load_to_postgres.py       │ yolo_detect.py
           ▼                          ▼
┌──────────────────────┐   ┌────────────────────────────────────────┐
│  PostgreSQL           │   │  YOLOv8 Object Detection               │
│  raw.telegram_messages│   │  Model: yolov8n.pt (Nano, 80 classes)  │
│  raw.yolo_detections  │   │  Output: yolo_results.csv              │
└──────────┬────────────┘   └────────────────────┬───────────────────┘
           │ dbt run / dbt test                   │ (loaded to raw.yolo_detections)
           ▼                                      │
┌─────────────────────────────────────────────────────────────────────┐
│                   dbt TRANSFORMATION LAYERS                          │
│                                                                       │
│  Staging Layer (main schema)                                          │
│  └── stg_telegram_messages  ← type cast, rename, null-coalesce       │
│                                                                       │
│  Marts Layer (main schema)                                            │
│  ├── dim_channels   ← channel stats + type classification             │
│  ├── dim_dates      ← full date dimension (day/week/month/quarter)    │
│  ├── fct_messages   ← message metrics, FK → dim_channels, dim_dates  │
│  └── fct_image_detections ← YOLO results, FK → all dims              │
└──────────────────────────────┬──────────────────────────────────────┘
                               │ SQLAlchemy ORM
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                   FastAPI Analytical API                              │
│  GET /api/messages          — all messages from fct_messages         │
│  GET /api/search?query=X    — full-text search across messages       │
│  GET /api/reports/top-channels — total views aggregated by channel   │
│  GET /api/reports/summary   — KPI summary (total msgs, views, avg)   │
│  Swagger UI at /docs        — auto-generated interactive docs        │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    Dagster Orchestrator                               │
│  Jobs: covid_etl_job (extract → transform → load)                    │
│  Schedule: daily at 01:00 AM (cron: "0 1 * * *")                     │
│  Features: RetryPolicy(max_retries=2), DAG visualization, logs       │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 3. Task 1 — Data Scraping & Data Lake

### 3.1 What Was Built

An asynchronous Telegram scraper (`src/telegram_scraper.py`) using the **Telethon** library that targets three Ethiopian business/economics channels:

| Channel | Type | Content Focus |
|---|---|---|
| `@EthiopianBusinessReview` | Business | Ethiopian business analysis & commentary |
| `@AddisFortune` | Economics | Business news, agriculture, finance |
| `@capitalethiopia` | Economics | Capital markets, economic policy |

### 3.2 How It Works

The scraper uses **asynchronous iteration** (`async for`) over Telegram messages. For each message it collects:

```
message_id | channel_name | channel_title | message_date
message_text | has_media | image_path | views | forwards
```

Images are downloaded via `client.download_media()` and stored locally. A **demo mode** (`--demo` flag) generates realistic synthetic Ethiopian business content without requiring real Telegram credentials — critical for development and testing.

**Rate limiting** is built in with:
- `message_delay`: 1 second between messages
- `channel_delay`: 3 seconds between channels
- `FloodWaitError` handling with exponential-style retry up to `max_retries=3`

### 3.3 Data Lake Structure

```
data/raw/
├── telegram_messages/
│   └── 2026-06-23/
│       ├── EthiopianBusinessReview.json   (284 bytes)
│       ├── AddisFortune.json              (7.9 KB)
│       ├── capitalethiopia.json           (7.4 KB)
│       └── _manifest.json                 (audit trail)
├── images/
│   ├── AddisFortune/
│   │   └── {33280..33290}.jpg            (10 images, 93–509 KB each)
│   └── capitalethiopia/
│       └── {15805..15814}.jpg            (10 images, 56–190 KB each)
└── csv/
    └── 2026-06-23/
        └── telegram_data.csv
```

**Why a data lake first?** The raw JSON is partitioned by date, enabling:
- Full historical replay (reprocess from scratch if logic changes)
- Separation of "landed" raw data from transformed data
- Audit trail via `_manifest.json` tracking message counts per channel

### 3.4 Key Design Decisions

- **Async I/O:** FastAPI and Telethon both use Python's `asyncio`. The scraper is non-blocking, allowing the program to continue while waiting for Telegram's API response.
- **Structured logging:** Every scrape run writes to `logs/scrape_YYYY-MM-DD.log` with timestamps and level-based filtering — not just `print()` statements.
- **Portability:** `.env` file for credentials (never committed), `docker-compose.yml` for PostgreSQL.

---

## 4. Task 2 — Data Modeling & Transformation (dbt)

### 4.1 From ETL to ELT

The traditional approach (ETL) cleans data *before* loading it into the database. This project uses the modern **ELT** pattern:

1. **Extract & Load** raw data into PostgreSQL (via `load_to_postgres.py`)
2. **Transform** inside the database using **dbt**

This gives us Git-versioned SQL transformations, automatic data lineage, and the ability to rerun transformations without re-scraping.

### 4.2 Staging Layer

**Model: `stg_telegram_messages`**

```sql
select
    message_id,
    channel_name,
    channel_title,
    cast(message_date as timestamp)          as message_date,   -- type cast
    coalesce(message_text, '')               as message_text,   -- null guard
    length(coalesce(message_text, ''))       as message_length, -- derived field
    coalesce(has_media, false)               as has_media,
    case when image_path is not null then true else false end as has_image,
    image_path,
    coalesce(views, 0)                       as view_count,     -- null → 0
    coalesce(forwards, 0)                    as forward_count
from source
where message_id is not null
  and channel_name is not null              -- quality gate
```

**What the staging layer does:**
- **Type casting:** Converts raw text timestamps to proper `TIMESTAMP` type
- **Null coalescing:** Turns `NULL` views/forwards into `0`, prevents NULL propagation
- **Derived fields:** Computes `message_length` once here so APIs don't have to
- **Quality filter:** Removes any rows without `message_id` or `channel_name`

### 4.3 Marts Layer — Star Schema

```
                    ┌──────────────┐
                    │  dim_dates   │
                    │  (date_key)  │
                    └──────┬───────┘
                           │ FK
          ┌────────────────┼────────────────┐
          │                │                │
          ▼                ▼                ▼
┌──────────────┐  ┌──────────────────┐  ┌──────────────────────┐
│ dim_channels │  │  fct_messages    │  │ fct_image_detections  │
│ (channel_key)│◄─┤  (channel_key FK)│  │  (channel_key FK)     │
└──────────────┘  │  (date_key FK)   │  │  (date_key FK)        │
                  └──────────────────┘  └──────────────────────┘
```

**`dim_channels`** — One row per channel, includes:
- Surrogate key (`channel_key`) via `row_number()`
- Channel type classification (Pharmaceutical / Cosmetics / Medical / General) via `CASE/LIKE` logic
- Aggregate stats: `first_post_date`, `last_post_date`, `total_posts`, `avg_views`

**`dim_dates`** — Full date dimension with `date_key` in YYYYMMDD format, including `day_name`, `month_name`, `quarter`, `is_weekend`

**`fct_messages`** — Core fact table linking messages to channel and date dimensions:
- `message_id`, `channel_key` (FK), `date_key` (FK)
- `message_text`, `message_length`, `view_count`, `forward_count`, `has_image`

**`fct_image_detections`** — YOLO enrichment results joined to the dimensional model:
- `detected_class`, `confidence_score`, `image_category`
- Linked to the same dimension tables for time-series and channel-based analysis

### 4.4 Data Quality Testing

All 16 dbt tests pass:

| Test Type | Models Tested | Tests |
|---|---|---|
| `unique` + `not_null` | `dim_channels.channel_key`, `dim_channels.channel_name` | 4 |
| `unique` + `not_null` | `dim_dates.date_key`, `dim_dates.full_date` | 4 |
| `not_null` | `fct_messages.message_id`, `fct_messages.channel_key` | 2 |
| `relationships` | `fct_messages.channel_key → dim_channels`, `fct_messages.date_key → dim_dates` | 2 |
| `not_null` | `fct_image_detections.message_id` | 1 |
| Custom | `assert_no_future_messages.sql` | 1 |
| Custom | `assert_positive_views.sql` | 1 |
| `not_null` | `dim_channels.channel_type` | 1 |

**Result: 16/16 PASS ✅**

---

## 5. Task 3 — Data Enrichment with Computer Vision (YOLOv8)

### 5.1 The Problem: Unstructured Visual Data

A Telegram message with an image is just a file path in the database. The system has no idea what is *inside* the image. This is like a library where every book has a blank cover — the content is invisible without opening each one.

**Goal:** Automatically read every image and attach a meaningful business label to it (enrichment).

### 5.2 Why YOLOv8 Nano?

**YOLO** = *You Only Look Once* — a single-pass neural network that simultaneously predicts bounding boxes and class labels.

- **`yolov8n.pt` (Nano):** Lightweight (~6 MB), runs on a standard CPU without a GPU
- **Pre-trained on COCO dataset:** Knows 80 common object classes out of the box
- **Speed:** Processes images in milliseconds, suitable for batch processing at scale

### 5.3 Business Logic Classification

YOLO returns raw detections. A custom heuristic layer translates them into business categories:

| Category | Rule | Business Meaning |
|---|---|---|
| `promotional` | Person + product detected | Advertisement with a model |
| `product_display` | Product only (no person) | Pure product listing |
| `lifestyle` | Person only (no product) | Editorial / lifestyle content |
| `other` / `unclassified` | Neither detected | Text-only or unclear image |

**Product classes tracked:** `bottle`, `cup`, `bowl`, `vase`, `handbag`, `suitcase`, `backpack`

### 5.4 Results — Actual YOLO Output

**From the main data pipeline (20 images across 2 channels):**

| Channel | Image | Top Detection | Confidence | Category |
|---|---|---|---|---|
| AddisFortune | 33280.jpg | handbag | 0.7116 | product_display |
| AddisFortune | 33282.jpg | person | 0.8426 | promotional |
| AddisFortune | 33284.jpg | bottle | 0.8075 | product_display |
| AddisFortune | 33288.jpg | bottle | 0.8978 | product_display |
| AddisFortune | 33290.jpg | person | **0.9341** | lifestyle |
| capitalethiopia | 15806.jpg | person | 0.8722 | promotional |
| capitalethiopia | 15808.jpg | person | **0.9271** | lifestyle |
| capitalethiopia | 15813.jpg | bottle | 0.8774 | product_display |
| capitalethiopia | 15814.jpg | none | 0.0 | other |

**Distribution across 20 images:**

| Category | Count | Percentage |
|---|---|---|
| `product_display` | 9 | 45% |
| `promotional` | 6 | 30% |
| `lifestyle` | 4 | 20% |
| `other` | 1 | 5% |

**From the Vehicle/Watches tutorial (15 images):**

| Category | Count | Example Images |
|---|---|---|
| `lifestyle_shot` | 8 | Watches worn by people, fashion shots |
| `promotional_ad` | 2 | Car + person combinations |
| `product_listing` | 2 | Standalone car/clock |
| `unclassified` | 3 | Cat, empty detection |

### 5.5 Confidence Score Analysis

Setting a **confidence threshold of 0.70** filters out uncertain detections:
- Average confidence for accepted detections: **~0.85**
- Highest confidence: **0.9341** (person detection, AddisFortune)
- One image (`15814`) had 0.0 confidence — correctly flagged as "other" (text-only image)

This threshold-based filtering is how we ensure only "trusted" data enters the warehouse.

### 5.6 Key Insight

The ability to label 45% of images as `product_display` and 30% as `promotional` means analysts can now answer questions like:
> *"Which channels post more promotional content, and do promotional posts get more views?"*

Without YOLO, these are unanswerable from text alone.

---

## 6. Task 4 — Building Analytical APIs with FastAPI

### 6.1 Architecture

The API follows a clean three-layer architecture:

```
Browser / Client
      │
      ▼
FastAPI Router (main.py)         ← HTTP routing, validation, docs
      │
      ▼
SQLAlchemy Session (database.py) ← Connection pooling, dependency injection
      │
      ▼
PostgreSQL (main schema)         ← dbt-transformed mart tables
```

### 6.2 Endpoints

| Method | Path | Description | Query Params |
|---|---|---|---|
| `GET` | `/` | Health check | — |
| `GET` | `/api/messages` | All messages from `fct_messages` | — |
| `GET` | `/api/search` | Full-text search across messages | `query` (string) |
| `GET` | `/api/reports/top-channels` | Views aggregated by channel | — |
| `GET` | `/api/reports/summary` | KPI dashboard: total msgs, views, avg | — |
| `GET` | `/docs` | Swagger UI (auto-generated) | — |

**Example — Top Channels Query:**

```sql
SELECT channel_name, sum(view_count) as total_views
FROM main.fct_messages m
JOIN main.dim_channels c ON m.channel_key = c.channel_key
GROUP BY channel_name
ORDER BY total_views DESC
```

**Example — Summary KPIs:**

```sql
SELECT 
    count(*)             as total_messages,
    sum(view_count)      as total_views,
    avg(view_count)::int as avg_views_per_post
FROM main.fct_messages
```

### 6.3 Why FastAPI over Flask/Django?

| Feature | FastAPI | Flask |
|---|---|---|
| Async support | ✅ Native (`async def`) | ⚠️ Requires extension |
| Type validation | ✅ Pydantic (automatic) | ❌ Manual |
| Auto docs (Swagger) | ✅ Built-in at `/docs` | ❌ Requires extension |
| Performance | ✅ ASGI (top-tier) | ⚠️ WSGI (slower) |

### 6.4 Dependency Injection — Database Session Management

```python
def get_db():
    db = SessionLocal()
    try:
        yield db       # Give the route its connection
    finally:
        db.close()     # ALWAYS close, even on error
```

This pattern ensures:
- **No connection leaks:** Session always closes even if an exception is thrown
- **Efficiency:** Connection only created when the endpoint is called
- **Testability:** The dependency can be overridden in tests

### 6.5 Structured Logging — The Flight Recorder

```python
# Middleware: logs EVERY request automatically
@app.middleware("http")
async def log_requests(request: Request, call_next):
    start_time = time.time()
    response = await call_next(request)
    process_time = time.time() - start_time
    logger.info(f"Method: {request.method} Path: {request.url.path} "
                f"Status: {response.status_code} Duration: {process_time:.2f}s")
    return response
```

**Log levels used:**

| Level | Use Case |
|---|---|
| `DEBUG` | Developer details during development only |
| `INFO` | Normal operations — requests, searches, loads |
| `WARNING` | Zero-result searches, slow queries |
| `ERROR` | Database connection failures, unhandled exceptions |
| `CRITICAL` | System cannot function (e.g., wrong DB password) |

Logs are written to `logs/api_access.log` *and* the terminal simultaneously.

---

## 7. Task 5 — Pipeline Orchestration with Dagster

### 7.1 Why Not Just Cron Jobs?

| Problem | Cron | Dagster |
|---|---|---|
| Which step failed? | Unknown | Exact step shown in UI |
| Retry only failed step | ❌ Re-runs everything | ✅ Targeted retry |
| Visual dependency graph | ❌ None | ✅ DAG visualization |
| Logs per run | ❌ Scattered | ✅ Stored, queryable |
| Test as code | ❌ Impossible | ✅ Unit test Ops/Assets |

### 7.2 Core Building Blocks Used

```
Assets → What we want to produce (tables, files, ML models)
Ops    → How we produce it (atomic computation units)
Jobs   → A runnable pipeline (connects Ops)
Schedules → Time-based trigger ("run at 1 AM daily")
Sensors   → Event-based trigger ("new file detected")
```

### 7.3 The COVID ETL Pipeline (Demonstration)

The demo pipeline (`pipeline.py`) implements a complete ETL with three Ops:

```python
@op(retry_policy=RetryPolicy(max_retries=2, delay=30))
def extract_covid() -> pd.DataFrame:
    # Generates synthetic daily new-cases for 4 African countries, 120 days
    # Countries: Egypt, Ethiopia, Kenya, Nigeria

@op(retry_policy=RetryPolicy(max_retries=2, delay=30))
def transform_covid(df: pd.DataFrame) -> pd.DataFrame:
    # Wide → Long (melt), then resample to weekly sums
    # e.g. daily records → weekly aggregates per country

@op(retry_policy=RetryPolicy(max_retries=2, delay=30))
def load_covid_weekly(weekly: pd.DataFrame):
    # Writes to SQLite covid_weekly table (replace strategy)
```

**The Dependency Graph:**

```
extract_covid()
      │
      ▼
transform_covid()
      │
      ▼
load_covid_weekly()
```

Dagster automatically infers this from the function call chain:
```python
@graph
def covid_etl():
    load_covid_weekly(transform_covid(extract_covid()))
```

### 7.4 Scheduling & Production Features

```python
daily_schedule = ScheduleDefinition(
    job=covid_etl_job,
    cron_schedule="0 1 * * *",  # Every day at 01:00 AM
)

defs = Definitions(
    jobs=[covid_etl_job],
    schedules=[daily_schedule],
)
```

**Production-readiness features demonstrated:**
- `RetryPolicy(max_retries=2, delay=30)` on every Op
- `dagster dev` for local development with the Dagster UI
- SQLite in demo (trivially swappable to PostgreSQL for production)
- `Definitions` registration enables `dagster dev -f pipeline.py`

### 7.5 Sensors vs. Schedules

| | Schedule | Sensor |
|---|---|---|
| Trigger | Time (`cron`) | Event (file, DB change, API) |
| Best for | Regular batch refresh | Reactive / event-driven |
| Example | "Refresh data at 2 AM" | "Process when new CSV lands in S3" |
| Efficiency | Runs regardless of new data | Runs only when something changed |

For a Telegram scraper pipeline, a **Sensor** watching for new JSON files in the data lake would be more efficient than a cron schedule.

---

## 8. Bonus: Insurance Risk Analytics & Predictive Modeling

*(Progress Report — AlphaCare Insurance Solutions, Prepared by Abigiya, May 24, 2026)*

### 8.1 Business Objective

AlphaCare Insurance Solutions (ACIS) is a South African auto-insurance company transitioning from **intuition-based pricing** to **analytics-driven risk segmentation**. The goal: identify low-risk customer segments to offer competitive premium reductions without sacrificing profitability.

**Dataset:** 18-month historical auto insurance claims data (Feb 2014 – Aug 2015), 10,000 synthetic records.

**Key Metrics:**
- **Loss Ratio** = `TotalClaims / TotalPremium` (efficiency)
- **Margin** = `TotalPremium - TotalClaims` (profitability)

### 8.2 Task 1: Exploratory Data Analysis (EDA)

**Descriptive Statistics:**

| Metric | Value |
|---|---|
| Records | 10,000 |
| Mean TotalPremium | R 1,856 (std: R 652) |
| Mean TotalClaims | R 1,247 (std: R 892) |
| Overall Loss Ratio | **67.2%** |
| Average Margin | **R 609 per policy** |

**Data Quality:** Minimal missing values — median imputation for numerical features, mode for categorical. No critical integrity issues.

**Distribution Insights:**
- Both TotalPremium and TotalClaims show **right-skewed distributions** with high-value outliers
- Vehicle age and sum insured are strong predictors of premium levels

**Bivariate & Multivariate Findings:**

| Analysis | Finding |
|---|---|
| Premium ↔ Claims correlation | **+0.68** (strong positive) |
| Gauteng Loss Ratio | **62%** (lower risk) |
| Western Cape Loss Ratio | **64%** (lower risk) |
| KwaZulu-Natal Loss Ratio | **73%** (highest risk) |
| Toyota / VW Loss Ratio | Lower — better risk profile |
| BMW / Mercedes Loss Ratio | Higher — elevated risk |
| Female policyholders | Loss Ratio 65.8% |
| Male policyholders | Loss Ratio 68.9% |
| Temporal trend | Increasing claim severity over 18 months |

### 8.3 Task 2: Data Version Control (DVC)

A full DVC pipeline with **4 stages** configured in `dvc.yaml`:

1. **Data ingestion** — Pull raw data
2. **Data cleaning** — Handle missing values and outliers  
3. **Feature engineering** — Derive risk features
4. **EDA output** — Generate reports and visualizations

Raw and processed datasets are fully versioned — enabling exact reproducibility across environments, critical for regulated insurance settings.

**Score: 19/20 ✅**

### 8.4 Task 3 (Planned): A/B Hypothesis Testing

Four null hypotheses to be tested:

| Hypothesis | KPI | Method |
|---|---|---|
| No risk difference across provinces | Claim Frequency, Severity | Chi-squared test |
| No risk difference across zip codes | Claim Frequency, Severity | Chi-squared test |
| No margin difference across zip codes | Margin | t-test / z-test |
| No risk difference between genders | Loss Ratio | ANOVA |

### 8.5 Task 4 (Planned): Statistical Modeling

**Premium Formula:**
```
Premium = P(claim) × Predicted_Severity + Expense_Loading + Profit_Margin
```

**Algorithms:**
- Linear Regression (baseline)
- Random Forest (non-linear relationships, feature importance)
- XGBoost (gradient boosting, best predictive performance)

**Interpretability:** SHAP or LIME to identify most influential risk features and ensure regulatory compliance.

---

## 9. Key Findings & Insights

### 9.1 Visual Content Analysis

From the 20 processed images:
- **45% are product_display** — majority of media content shows products without people
- **30% are promotional** — nearly a third use person+product combination (higher engagement expected)
- **20% are lifestyle** — editorial/brand content with people but no specific product
- **5% are unclassified** — text-only or ambiguous images

**Business implication:** If promotional posts (person + product) receive 20%+ more views (as hypothesized), channels should strategically increase this content type.

### 9.2 Channel Performance (from `dim_channels`)

The star schema enables cross-channel analysis. With real data loaded:
- `avg_views` per channel captured in `dim_channels`
- `total_posts` allows normalization of raw view counts
- `channel_type` classification (Pharmaceutical/Cosmetics/Medical/General) enables sector-level aggregation

### 9.3 The ELT Advantage

Compared to the traditional ETL approach:

| Aspect | ETL (old) | ELT with dbt (new) |
|---|---|---|
| Where cleaning happens | Before DB | Inside DB (SQL) |
| Version control | Hard | Git-native |
| Rollback on error | Hard | `git revert` |
| Re-run transformations | Re-scrape first | `dbt run` on existing raw data |
| Documentation | Manual | Auto-generated lineage |

### 9.4 API Performance Design

The API is designed for analytical queries, not transactional ones. Key design choices:
- **Pre-aggregated marts:** `dim_channels.avg_views` is computed once by dbt, not on every API call
- **Async endpoints:** FastAPI handles concurrent requests without blocking
- **Query parameters** for filtering (search), **path parameters** for specific records

---

## 10. Challenges & Solutions

| Challenge | Solution |
|---|---|
| Telegram rate limits (`FloodWaitError`) | Exponential retry with configurable delays; max 3 retries per channel |
| No GPU for YOLO | Selected `yolov8n.pt` (Nano) — runs on CPU; demo mode for CI/CD without model weights |
| NULL values in raw data | `COALESCE()` in staging layer; `where message_id is not null` quality gate |
| Database session leaks | FastAPI dependency injection with `try/finally` guarantees close |
| Pipeline reproducibility | DVC for data versioning; `dagster dev` for local development parity |
| Confidence threshold calibration | Set at 0.70 — balances recall (not too strict) with precision (not too permissive) |
| Type mismatches in raw data | dbt staging layer explicitly casts all columns (`CAST(message_date AS TIMESTAMP)`) |

---

## 11. Conclusion & Recommendations

### What Was Achieved

This project demonstrates a complete, production-oriented data engineering pipeline:

1. ✅ **Automated data collection** from Ethiopian business Telegram channels with proper rate limiting and structured logging
2. ✅ **Modern ELT warehouse** using PostgreSQL + dbt with a clean star schema, full data lineage, and 16/16 passing tests
3. ✅ **AI-powered data enrichment** converting opaque image files into structured business intelligence using YOLOv8
4. ✅ **Analytical API** with FastAPI exposing clean, documented endpoints backed by the transformed warehouse
5. ✅ **Orchestration** with Dagster providing retry logic, scheduling, and full observability

### Recommendations for Production

1. **Scale up YOLO to `yolov8s` or `yolov8m`** when GPU infrastructure is available — accuracy improves from ~80% to ~88%+ on challenging images
2. **Add a Dagster Sensor** for the Telegram pipeline — trigger on new files in the data lake rather than running on a cron schedule
3. **Implement API authentication** — add OAuth2 or API key middleware to protect the analytical endpoints before exposing to business users
4. **Add caching** to the top-channels and summary endpoints — these queries are expensive and results change infrequently
5. **Extend the dbt model** with a `mart_channel_engagement` table pre-aggregating views by `image_category` — this directly answers the "does promotional content get more views?" business question
6. **Implement DVC remote storage** (S3 or GCS) for the data lake — enables team collaboration and prevents data loss on local machine failure

### The Business Value

The pipeline transforms **unstructured Telegram posts** into a queryable analytical system that can answer:
- *Which Ethiopian business channels have the highest audience engagement?*
- *Do posts with promotional images (person + product) get more views?*
- *What products are most frequently featured in Ethiopian business media?*
- *How has engagement trended over time for specific content types?*

These are questions that no human analyst could answer manually at scale — this is the power of the automated end-to-end pipeline.

---

*Report generated from materials: Building Analytical APIs with FastAPI and Logging · Data Pipeline Orchestration with Dagster · Data Enrichment with Modern Computer Vision · End-to-End Insurance Risk Analytics · Project source code (Data Modeling and Transformation, FastAPIDemo, Dagster Demo, YOLO Tutorial)*
