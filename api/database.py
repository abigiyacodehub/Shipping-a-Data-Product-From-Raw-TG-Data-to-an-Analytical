"""SQLAlchemy engine and session dependency for the FastAPI application."""

from __future__ import annotations

import os
from typing import Generator

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

load_dotenv()

DATABASE_URL: str = os.environ.get(
    "DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5432/telegram_warehouse",
)

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,   # discard stale connections automatically
    pool_size=5,
    max_overflow=10,
)

SessionLocal = sessionmaker(
    bind=engine,
    autocommit=False,
    autoflush=False,
)


def get_db() -> Generator[Session, None, None]:
    """FastAPI dependency that yields a database session.

    Uses a try/finally block so the session is always closed — even when an
    unhandled exception escapes the route handler.
    """
    db: Session = SessionLocal()
    try:
        yield db
    finally:
        db.close()
