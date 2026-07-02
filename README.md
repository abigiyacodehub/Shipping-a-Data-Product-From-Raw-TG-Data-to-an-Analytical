# Shipping a Data Product From Raw Telegram Data to an Analytical API

This repository contains an end-to-end Telegram data product pipeline for Ethiopian medical business channels. It extracts Telegram messages, stores partitioned raw JSON, loads data into PostgreSQL, and transforms it into analytics-ready dbt marts.

## Architecture

```mermaid
flowchart LR
    A[Telegram Channels] --> B[src/telegram_scraper.py]
    B --> C[data/raw/telegram_messages/date partitions]
    B --> D[data/raw/images/channel folders]
    C --> E[src/load_to_postgres.py]
    E --> F[(PostgreSQL raw.telegram_messages)]
    F --> G[dbt staging]
    G --> H[dbt marts]
    H --> I[Analytical consumers]
```

## Lineage

```mermaid
flowchart TD
    raw[raw.telegram_messages] --> stg[stg_telegram_messages]
    stg --> dim_channels
    stg --> dim_dates
    stg --> fct_messages
    stg --> fct_image_detections
```

## Channels

- `@CheMed123`
- `@lobelia4cosmetics`
- `@tikvahethiopia`

## Environment Variables

| Variable | Purpose |
| --- | --- |
| `TELEGRAM_API_ID` | Telegram API application ID |
| `TELEGRAM_API_HASH` | Telegram API application hash |
| `TELEGRAM_PHONE` | Phone number used by Telethon |
| `DATABASE_URL` | SQLAlchemy PostgreSQL connection string |
| `POSTGRES_HOST` | dbt PostgreSQL host |
| `POSTGRES_PORT` | dbt PostgreSQL port |
| `POSTGRES_USER` | dbt PostgreSQL user |
| `POSTGRES_PASSWORD` | dbt PostgreSQL password |
| `POSTGRES_DB` | dbt PostgreSQL database |

## Quick Start

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
python src/telegram_scraper.py --limit 100
python src/load_to_postgres.py --raw-root data/raw/telegram_messages
cd business_warehouse
dbt deps
dbt run
dbt test
```

## Raw Data Contract

Every raw message record contains:

- `message_id`
- `message_date`
- `message_text`
- `views`
- `forwards`
- `has_media`
- `image_path`
- `channel_username`
- `channel_title`

## Repository Layout

```text
business_warehouse/      dbt project
data/raw/                partitioned raw JSON and channel image folders
logs/                    scraping run logs
src/                     scraper and loader modules
tests/                   dbt singular data tests
```
