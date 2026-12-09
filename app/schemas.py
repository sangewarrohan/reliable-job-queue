"""Pydantic schemas for API requests and responses."""

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class JobCreate(BaseModel):
    """Request to create a new job."""

    payload: dict[str, Any] = Field(..., description="Job payload data")
    queue_name: str = Field(default="default", description="Queue name")
    priority: int = Field(default=0, description="Job priority (higher = more important)")
    run_at: datetime | None = Field(default=None, description="When to run the job (ISO format)")
    max_attempts: int | None = Field(default=None, ge=1, le=100, description="Max retry attempts")
    idempotency_key: str | None = Field(default=None, max_length=255, description="Idempotency key")


class JobResponse(BaseModel):
    """Job response model."""

    id: int
    queue_name: str
    payload: dict[str, Any]
    priority: int
    status: str
    attempt: int
    max_attempts: int
    run_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    failed_at: datetime | None = None
    last_error: str | None = None
    worker_id: str | None = None
    lease_expires_at: datetime | None = None
    idempotency_key: str | None = None
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True


class JobListResponse(BaseModel):
    """Paginated job list response."""

    jobs: list[JobResponse]
    total: int
    limit: int
    offset: int


class DeadLetterResponse(BaseModel):
    """Dead letter response model."""

    id: int
    job_id: int
    queue_name: str
    payload: dict[str, Any]
    priority: int
    attempt: int
    max_attempts: int
    last_error: str | None = None
    worker_id: str | None = None
    failed_at: datetime
    created_at: datetime

    class Config:
        from_attributes = True


class DeadLetterListResponse(BaseModel):
    """Paginated dead letter list response."""

    dead_letters: list[DeadLetterResponse]
    total: int
    limit: int
    offset: int


class QueueStatsResponse(BaseModel):
    """Queue statistics response."""

    queue_name: str
    pending: int
    scheduled: int
    running: int
    completed: int
    dead_letters: int


class HealthResponse(BaseModel):
    """Health check response."""

    status: str
    timestamp: datetime
    database: str
    queue_stats: QueueStatsResponse | None = None


class ReplayResponse(BaseModel):
    """Replay dead letter response."""

    success: bool
    new_job_id: int | None = None
    message: str


class MetricsResponse(BaseModel):
    """Prometheus metrics response."""

    # Raw text response