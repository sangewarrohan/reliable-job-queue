"""Pydantic schemas for API requests and responses."""

from datetime import datetime
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field, field_validator


class JobCreate(BaseModel):
    """Request to create a new job."""

    payload: Dict[str, Any] = Field(..., description="Job payload data")
    queue_name: str = Field(default="default", description="Queue name")
    priority: int = Field(default=0, description="Job priority (higher = more important)")
    run_at: Optional[datetime] = Field(default=None, description="When to run the job (ISO format)")
    max_attempts: Optional[int] = Field(default=None, ge=1, le=100, description="Max retry attempts")
    idempotency_key: Optional[str] = Field(default=None, max_length=255, description="Idempotency key")


class JobResponse(BaseModel):
    """Job response model."""

    id: int
    queue_name: str
    payload: Dict[str, Any]
    priority: int
    status: str
    attempt: int
    max_attempts: int
    run_at: datetime
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    failed_at: Optional[datetime] = None
    last_error: Optional[str] = None
    worker_id: Optional[str] = None
    lease_expires_at: Optional[datetime] = None
    idempotency_key: Optional[str] = None
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True


class JobListResponse(BaseModel):
    """Paginated job list response."""

    jobs: List[JobResponse]
    total: int
    limit: int
    offset: int


class DeadLetterResponse(BaseModel):
    """Dead letter response model."""

    id: int
    job_id: int
    queue_name: str
    payload: Dict[str, Any]
    priority: int
    attempt: int
    max_attempts: int
    last_error: Optional[str] = None
    worker_id: Optional[str] = None
    failed_at: datetime
    created_at: datetime

    class Config:
        from_attributes = True


class DeadLetterListResponse(BaseModel):
    """Paginated dead letter list response."""

    dead_letters: List[DeadLetterResponse]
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
    queue_stats: Optional[QueueStatsResponse] = None


class ReplayResponse(BaseModel):
    """Replay dead letter response."""

    success: bool
    new_job_id: Optional[int] = None
    message: str


class MetricsResponse(BaseModel):
    """Prometheus metrics response."""

    pass  # Raw text response