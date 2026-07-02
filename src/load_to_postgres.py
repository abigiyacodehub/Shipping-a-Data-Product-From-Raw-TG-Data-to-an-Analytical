"""Load partitioned Telegram JSON data into PostgreSQL."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from sqlalchemy import Boolean, Column, DateTime, Integer, MetaData, String, Table, Text, create_engine
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.schema import CreateSchema


metadata = MetaData(schema="raw")

telegram_messages = Table(
    "telegram_messages",
    metadata,
    Column("channel_username", String(128), primary_key=True),
    Column("message_id", Integer, primary_key=True),
    Column("channel_title", String(255), nullable=False),
    Column("message_date", DateTime(timezone=True), nullable=False),
    Column("message_text", Text, nullable=False),
    Column("views", Integer, nullable=False),
    Column("forwards", Integer, nullable=False),
    Column("has_media", Boolean, nullable=False),
    Column("image_path", Text),
)


def iter_records(raw_root: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for path in sorted(raw_root.glob("*/*.json")):
        with path.open(encoding="utf-8") as handle:
            payload = json.load(handle)
        for record in payload:
            records.append(
                {
                    "channel_username": record["channel_username"],
                    "channel_title": record.get("channel_title") or record["channel_username"],
                    "message_id": int(record["message_id"]),
                    "message_date": record["message_date"],
                    "message_text": record.get("message_text") or "",
                    "views": int(record.get("views") or 0),
                    "forwards": int(record.get("forwards") or 0),
                    "has_media": bool(record.get("has_media")),
                    "image_path": record.get("image_path"),
                }
            )
    return records


def load(raw_root: Path, database_url: str) -> int:
    engine = create_engine(database_url)
    records = iter_records(raw_root)
    with engine.begin() as conn:
        conn.execute(CreateSchema("raw", if_not_exists=True))
        metadata.create_all(conn)
        if records:
            stmt = insert(telegram_messages).values(records)
            stmt = stmt.on_conflict_do_nothing(index_elements=["channel_username", "message_id"])
            conn.execute(stmt)
    return len(records)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load raw Telegram JSON into PostgreSQL.")
    parser.add_argument("--raw-root", type=Path, default=Path("data/raw/telegram_messages"))
    parser.add_argument("--database-url", default=None)
    return parser.parse_args()


def main() -> None:
    load_dotenv()
    args = parse_args()
    database_url = args.database_url or os.environ["DATABASE_URL"]
    loaded = load(args.raw_root, database_url)
    print(f"Prepared {loaded} raw Telegram records for loading.")


if __name__ == "__main__":
    main()
