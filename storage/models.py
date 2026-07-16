from datetime import datetime
from sqlalchemy import BigInteger, Column, DateTime, Index, String, Text
from sqlalchemy.schema import DDL
from sqlalchemy import event
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy import UniqueConstraint


class Base(DeclarativeBase):
    pass


class BronzeJob(Base):
    """Raw scraped rows — append-only. Silver/Gold are managed by dbt."""

    __tablename__ = "bronze_jobs"

    id         = Column(BigInteger, primary_key=True, autoincrement=True)
    source     = Column(String(50), nullable=False)
    source_id  = Column(String(255), nullable=False)
    job_url    = Column(Text, nullable=False)
    raw_data   = Column(JSONB, nullable=False)
    scraped_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)

    __table_args__ = (
        Index("idx_bronze_source", "source"),
        Index("idx_bronze_scraped_at", "scraped_at"),
    )

    def __repr__(self) -> str:
        return f"<BronzeJob source={self.source} source_id={self.source_id}>"


# SQLAlchemy UniqueConstraint doesn't support DATE() expressions,
# so we create the dedup index via raw DDL after table creation.
_bronze_dedup_ddl = DDL(
    "CREATE UNIQUE INDEX IF NOT EXISTS uq_bronze_source_id_day "
    "ON bronze_jobs (source, source_id, DATE(scraped_at AT TIME ZONE 'UTC'))"
)
event.listen(BronzeJob.__table__, "after_create", _bronze_dedup_ddl)


class NotificationLog(Base):
    """Tracks which jobs have already been sent via Telegram — prevents duplicate notifications."""

    __tablename__ = "notification_log"

    source      = Column(String(50), nullable=False, primary_key=True)
    source_id   = Column(String(255), nullable=False, primary_key=True)
    notified_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)


class JobApplication(Base):
    """User-tracked application status per job. Independent of dbt — never overwritten by transforms."""

    __tablename__ = "job_applications"

    source     = Column(String(50), nullable=False, primary_key=True)
    source_id  = Column(String(255), nullable=False, primary_key=True)
    status     = Column(String(50), nullable=True)   # 'applied' | 'not_interested' | NULL
    updated_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)
