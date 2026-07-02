"""Dagster pipeline — end-to-end Telegram data product orchestration.

Ops (in execution order)
------------------------
1. scrape_telegram_data     — run the Telethon scraper for all three channels
2. load_raw_to_postgres     — load partitioned JSON from the data lake into PostgreSQL
3. run_dbt_transformations  — execute dbt staging + mart models and run tests
4. run_yolo_enrichment      — detect objects in downloaded images; write results to DB

Job
---
medical_data_pipeline_job — wires the four ops into a linear DAG

Schedule
--------
daily_schedule — materialises the pipeline every day at 01:00 AM UTC
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from dagster import (
    Definitions,
    OpExecutionContext,
    RetryPolicy,
    ScheduleDefinition,
    graph,
    op,
)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

RAW_ROOT = os.environ.get("RAW_ROOT", "data/raw/telegram_messages")
IMAGE_ROOT = os.environ.get("IMAGE_ROOT", "data/raw/images")
YOLO_OUTPUT = os.environ.get("YOLO_OUTPUT", "data/yolo_results.csv")
DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "medical_warehouse")
SCRAPE_LIMIT = int(os.environ.get("SCRAPE_LIMIT", "200"))


def _run(cmd: list[str], context: OpExecutionContext, cwd: str | None = None) -> None:
    """Execute a subprocess and stream output to the Dagster log."""
    context.log.info("Running: %s", " ".join(cmd))
    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        cwd=cwd or Path(__file__).parent.parent,
    )
    if result.stdout:
        context.log.info(result.stdout)
    if result.stderr:
        context.log.warning(result.stderr)
    if result.returncode != 0:
        raise RuntimeError(
            f"Command failed with exit code {result.returncode}: {' '.join(cmd)}"
        )


# ---------------------------------------------------------------------------
# Op 1 — Scrape Telegram channels
# ---------------------------------------------------------------------------

@op(
    description=(
        "Scrape messages and images from CheMed, Lobelia Cosmetics, and Tikvah Pharma "
        "Telegram channels using Telethon. Writes partitioned JSON to the data lake."
    ),
    retry_policy=RetryPolicy(max_retries=3, delay=60),
)
def scrape_telegram_data(context: OpExecutionContext) -> str:
    """Run the Telegram scraper and return the raw-root path for downstream ops."""
    _run(
        [
            sys.executable, "-m", "src.telegram_scraper",
            "--raw-root", RAW_ROOT,
            "--image-root", IMAGE_ROOT,
            "--limit", str(SCRAPE_LIMIT),
        ],
        context,
    )
    context.log.info("Scraping complete. Raw data written to: %s", RAW_ROOT)
    return RAW_ROOT


# ---------------------------------------------------------------------------
# Op 2 — Load raw JSON into PostgreSQL
# ---------------------------------------------------------------------------

@op(
    description=(
        "Load the partitioned JSON files from the data lake into the "
        "raw.telegram_messages PostgreSQL table using SQLAlchemy upsert logic."
    ),
    retry_policy=RetryPolicy(max_retries=2, delay=30),
)
def load_raw_to_postgres(context: OpExecutionContext, raw_root: str) -> None:
    """Ingest raw Telegram JSON into PostgreSQL. Receives the data-lake path from op 1."""
    _run(
        [
            sys.executable, "-m", "src.load_to_postgres",
            "--raw-root", raw_root,
        ],
        context,
    )
    context.log.info("Raw data loaded into PostgreSQL from: %s", raw_root)


# ---------------------------------------------------------------------------
# Op 3 — Run dbt transformations
# ---------------------------------------------------------------------------

@op(
    description=(
        "Execute all dbt models in medical_warehouse (staging → marts) and run the "
        "full dbt test suite to validate data quality before enrichment."
    ),
    retry_policy=RetryPolicy(max_retries=2, delay=30),
)
def run_dbt_transformations(context: OpExecutionContext) -> None:
    """Transform raw PostgreSQL data into clean star-schema marts via dbt."""
    _run(
        ["dbt", "run", "--profiles-dir", ".", "--project-dir", DBT_PROJECT_DIR],
        context,
    )
    _run(
        ["dbt", "test", "--profiles-dir", ".", "--project-dir", DBT_PROJECT_DIR],
        context,
    )
    context.log.info("dbt models and tests completed successfully.")


# ---------------------------------------------------------------------------
# Op 4 — Run YOLOv8 enrichment
# ---------------------------------------------------------------------------

@op(
    description=(
        "Run YOLOv8 nano object detection on all downloaded channel images. "
        "Classifies each image as promotional, product_display, lifestyle, or other. "
        "Writes detection results to the raw.yolo_detections table."
    ),
    retry_policy=RetryPolicy(max_retries=2, delay=30),
)
def run_yolo_enrichment(context: OpExecutionContext) -> None:
    """Enrich the data lake with YOLOv8 object detection results."""
    _run(
        [
            sys.executable, "-m", "src.yolo_detect",
            "--images", IMAGE_ROOT,
            "--output", YOLO_OUTPUT,
        ],
        context,
    )
    context.log.info("YOLO enrichment complete. Results written to: %s", YOLO_OUTPUT)


# ---------------------------------------------------------------------------
# Graph — wire ops into a linear DAG
# ---------------------------------------------------------------------------

@graph(
    description="End-to-end Telegram data product: scrape → load → transform → enrich",
)
def medical_data_pipeline():
    """Full pipeline: scrape → load → dbt → YOLO enrichment."""
    raw_root = scrape_telegram_data()
    load_raw_to_postgres(raw_root)
    run_dbt_transformations()
    run_yolo_enrichment()


# ---------------------------------------------------------------------------
# Job + Schedule
# ---------------------------------------------------------------------------

medical_data_pipeline_job = medical_data_pipeline.to_job(
    name="medical_data_pipeline_job",
)

daily_schedule = ScheduleDefinition(
    name="daily_medical_pipeline",
    job=medical_data_pipeline_job,
    cron_schedule="0 1 * * *",   # every day at 01:00 AM UTC
    description="Refresh the medical Telegram data product daily at 1 AM.",
)

# ---------------------------------------------------------------------------
# Definitions — register with Dagster
# ---------------------------------------------------------------------------

defs = Definitions(
    jobs=[medical_data_pipeline_job],
    schedules=[daily_schedule],
)
