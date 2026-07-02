"""Scrape Telegram channel messages into partitioned raw JSON files."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Iterable

from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.errors import FloodWaitError


CHANNELS = ("CheMed123", "lobelia4cosmetics", "tikvahethiopia")


@dataclass(frozen=True)
class RawTelegramMessage:
    """Serializable raw Telegram message record."""

    channel_username: str
    channel_title: str
    message_id: int
    message_date: str
    message_text: str
    views: int
    forwards: int
    has_media: bool
    image_path: str | None


def configure_logging(log_dir: Path, run_date: date) -> None:
    log_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.FileHandler(log_dir / f"scrape_{run_date.isoformat()}.log", encoding="utf-8"),
            logging.StreamHandler(),
        ],
    )


def message_to_record(channel_username: str, channel_title: str, message, image_path: Path | None) -> RawTelegramMessage:
    message_date = message.date.astimezone(UTC) if message.date else datetime.now(UTC)
    return RawTelegramMessage(
        channel_username=channel_username,
        channel_title=channel_title,
        message_id=int(message.id),
        message_date=message_date.isoformat(),
        message_text=message.message or "",
        views=int(message.views or 0),
        forwards=int(message.forwards or 0),
        has_media=bool(message.media),
        image_path=str(image_path).replace("\\", "/") if image_path else None,
    )


async def scrape_channel(
    client: TelegramClient,
    channel_username: str,
    output_dir: Path,
    image_root: Path,
    limit: int,
    download_media: bool,
) -> list[RawTelegramMessage]:
    entity = await client.get_entity(channel_username)
    channel_title = getattr(entity, "title", channel_username)
    channel_image_dir = image_root / channel_username
    channel_image_dir.mkdir(parents=True, exist_ok=True)
    records: list[RawTelegramMessage] = []

    while True:
        try:
            async for message in client.iter_messages(entity, limit=limit):
                image_path = None
                if download_media and message.media:
                    image_path = channel_image_dir / f"{message.id}.jpg"
                    await client.download_media(message, file=image_path)
                records.append(message_to_record(channel_username, channel_title, message, image_path))
            break
        except FloodWaitError as exc:
            logging.warning("FloodWaitError for %s; sleeping %s seconds", channel_username, exc.seconds)
            await asyncio.sleep(exc.seconds + 1)

    partition_file = output_dir / f"{channel_username}.json"
    with partition_file.open("w", encoding="utf-8") as handle:
        json.dump([asdict(record) for record in records], handle, ensure_ascii=False, indent=2)
    logging.info("Wrote %s records for @%s to %s", len(records), channel_username, partition_file)
    return records


async def scrape(channels: Iterable[str], raw_root: Path, image_root: Path, limit: int, download_media: bool) -> None:
    load_dotenv()
    api_id = int(os.environ["TELEGRAM_API_ID"])
    api_hash = os.environ["TELEGRAM_API_HASH"]
    phone = os.environ.get("TELEGRAM_PHONE")
    run_date = datetime.now(UTC).date()
    partition_dir = raw_root / run_date.isoformat()
    partition_dir.mkdir(parents=True, exist_ok=True)

    async with TelegramClient("telegram_scraper", api_id, api_hash) as client:
        if phone:
            await client.start(phone=phone)
        for channel in channels:
            await scrape_channel(client, channel, partition_dir, image_root, limit, download_media)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Scrape configured Telegram channels.")
    parser.add_argument("--raw-root", type=Path, default=Path("data/raw/telegram_messages"))
    parser.add_argument("--image-root", type=Path, default=Path("data/raw/images"))
    parser.add_argument("--log-dir", type=Path, default=Path("logs"))
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--no-media", action="store_true", help="Skip media downloads.")
    parser.add_argument("--channels", nargs="*", default=list(CHANNELS))
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    run_date = datetime.now(UTC).date()
    configure_logging(args.log_dir, run_date)
    asyncio.run(scrape(args.channels, args.raw_root, args.image_root, args.limit, not args.no_media))


if __name__ == "__main__":
    main()
