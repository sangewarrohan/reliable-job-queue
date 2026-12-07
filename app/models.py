"""SQLAlchemy models for jobs and dead letters."""

from datetime import datetime
from typing import Any, Dict, Optional
from sqlalchemy import (
    BigInteger,
    DateTime,
    Index,
    Integer,
    String,
    Text,
    func,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.sqlite import JSON
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.types import TypeDecorator, JSON as SA_JSON

from app.db import Base


class JSONVariant(TypeDecorator):
    """Use JSONB for PostgreSQL, JSON for SQLite."""
    impl = SA_JSON
    cache_ok = True

    def load_dialect_impl(self, dialect):
        if dialect.name == "postgresql":
            return dialect.type_descriptor(JSONB())
        else:
            return dialect.type_descriptor(JSON())


class DateTimeTZ(TypeDecorator):
    """Use DateTime(timezone=True) for PostgreSQL, DateTime for SQLite."""
    impl = DateTime(timezone=True)
    cache_ok = True

    def load_dialect_impl(self, dialect):
        if dialect.name == "postgresql":
            return dialect.type_descriptor(DateTime(timezone=True))
        else:
            return dialect.type_descriptor(DateTime(timezone=False))


class Job(Base):
    """Job model representing a queued task."""

    __tablename__ = "jobs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    queue_name: Mapped[str] = mapped_column(String(100), nullable=False, default="default")
    payload: Mapped[Dict[str, Any]] = mapped_column(JSONVariant, nullable=False)
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending")
    attempt: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=5)
    run_at: Mapped[datetime] = mapped_column(
        DateTimeTZ, nullable=False, server_default=func.now()
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTimeTZ, nullable=True)
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTimeTZ, nullable=True)
    failed_at: Mapped[Optional[datetime]] = mapped_column(DateTimeTZ, nullable=True)
    last_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    worker_id: Mapped[Optional[str]] = mapped_column(String(100), nullable=True)
    lease_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTimeTZ, nullable=True)
    idempotency_key: Mapped[Optional[str]] = mapped_column(String(255), nullable=True, unique=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTimeTZ, nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTimeTZ, nullable=False, server_default=func.now(), onupdate=func.now()
    )

    __table_args__ = (
        Index("ix_jobs_queue_status_run_at", "queue_name", "status", "run_at"),
        Index("ix_jobs_status_run_at", "status", "run_at"),
        Index("ix_jobs_lease_expires_at", "lease_expires_at"),
        Index("ix_jobs_idempotency_key", "idempotency_key", unique=True),
    )

    def __repr__(self) -> str:
        return f"<Job(id={self.id}, status={self.status}, attempt={self.attempt})>"


class DeadLetter(Base):
    """Dead letter model for permanently failed jobs."""

    __tablename__ = "dead_letters"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    job_id: Mapped[int] = mapped_column(Integer, nullable=False)
    queue_name: Mapped[str] = mapped_column(String(100), nullable=False)
    payload: Mapped[Dict[str, Any]] = mapped_column(JSONVariant, nullable=False)
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    attempt: Mapped[int] = mapped_column(Integer, nullable=False)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False)
    last_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    worker_id: Mapped[Optional[str]] = mapped_column(String(100), nullable=True)
    failed_at: Mapped[datetime] = mapped_column(DateTimeTZ, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTimeTZ, nullable=False, server_default=func.now()
    )

    __table_args__ = (
        Index("ix_dead_letters_job_id", "job_id"),
        Index("ix_dead_letters_failed_at", "failed_at"),
    )

    def __repr__(self) -> str:
        return f"<DeadLetter(id={self.id}, job_id={self.job_id})>"