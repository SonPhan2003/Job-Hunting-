"""PostgreSQL connection and bronze upsert helpers.

Architecture:
  - SQLAlchemy  → manages bronze_jobs only (raw ingestion layer)
  - dbt         → manages silver_jobs and gold_* tables (transforms)
"""

import json
import os
from contextlib import contextmanager
from typing import Generator

from dotenv import load_dotenv
from loguru import logger
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session, sessionmaker

from storage.models import Base, BronzeJob, JobApplication  # noqa: F401 — triggers DDL listeners

load_dotenv()


def get_dsn() -> str:
    dsn = os.getenv("POSTGRES_DSN")
    if dsn:
        return dsn
    host     = os.getenv("POSTGRES_HOST", "localhost")
    port     = os.getenv("POSTGRES_PORT", "5432")
    user     = os.getenv("POSTGRES_USER", "jobpipeline")
    password = os.getenv("POSTGRES_PASSWORD", "jobpipeline")
    db       = os.getenv("POSTGRES_DB", "job_hunting")
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


_engine = None


def get_engine():
    global _engine
    if _engine is None:
        _engine = create_engine(get_dsn(), pool_pre_ping=True)
    return _engine


def init_db() -> None:
    """Create bronze_jobs table and its dedup index (idempotent)."""
    Base.metadata.create_all(get_engine())
    logger.info("Database tables ready.")


@contextmanager
def get_session() -> Generator[Session, None, None]:
    SessionLocal = sessionmaker(bind=get_engine(), expire_on_commit=False)
    session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def upsert_bronze(jobs: list[dict]) -> int:
    """
    Insert raw scraped rows into bronze_jobs.
    Skips duplicates (same source + source_id + same calendar day UTC).
    Returns the number of rows actually inserted.

    Uses raw SQL because the conflict target is an expression index
    (DATE(scraped_at AT TIME ZONE 'UTC')), which SQLAlchemy's ORM
    on_conflict_do_nothing(constraint=...) does not support.
    """
    if not jobs:
        return 0

    sql = text("""
        INSERT INTO bronze_jobs (source, source_id, job_url, raw_data, scraped_at)
        VALUES (:source, :source_id, :job_url, CAST(:raw_data AS jsonb), NOW())
        ON CONFLICT (source, source_id, DATE(scraped_at AT TIME ZONE 'UTC'))
        DO NOTHING
    """)

    params = [
        {
            "source":    j["source"],
            "source_id": j["source_id"],
            "job_url":   j["job_url"],
            "raw_data":  json.dumps(j["raw_data"], ensure_ascii=False),
        }
        for j in jobs
    ]

    with get_session() as session:
        result = session.execute(sql, params)
        inserted = result.rowcount

    logger.info(f"bronze_jobs: {inserted}/{len(jobs)} rows inserted.")
    return inserted


def upsert_job_application(source: str, source_id: str, status: str | None) -> None:
    """Set application status for a job. NULL status means 'not yet decided'."""
    sql = text("""
        INSERT INTO job_applications (source, source_id, status, updated_at)
        VALUES (:source, :source_id, :status, NOW())
        ON CONFLICT (source, source_id)
        DO UPDATE SET status = EXCLUDED.status, updated_at = NOW()
    """)
    with get_session() as session:
        session.execute(sql, {"source": source, "source_id": source_id, "status": status})
