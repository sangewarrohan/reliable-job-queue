"""FastAPI application for the job queue."""

from contextlib import asynccontextmanager
from datetime import datetime

from fastapi import Depends, FastAPI, HTTPException, Query, Response
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.db import close_db, get_session, init_db
from app.logging import get_logger, setup_logging
from app.queue import JobQueue
from app.schemas import (
    DeadLetterListResponse,
    DeadLetterResponse,
    HealthResponse,
    JobCreate,
    JobListResponse,
    JobResponse,
    QueueStatsResponse,
    ReplayResponse,
)

# Prometheus metrics
JOBS_ENQUEUED = Counter("jobs_enqueued_total", "Total jobs enqueued", ["queue_name"])
JOBS_COMPLETED = Counter("jobs_completed_total", "Total jobs completed", ["queue_name"])
JOBS_FAILED = Counter("jobs_failed_total", "Total jobs failed", ["queue_name"])
JOBS_DEAD_LETTERED = Counter("jobs_dead_lettered_total", "Total jobs dead-lettered", ["queue_name"])
JOBS_RECLAIMED = Counter("jobs_reclaimed_total", "Total jobs reclaimed after lease expiry", ["queue_name"])
JOBS_REPLAYED = Counter("jobs_replayed_total", "Total dead letters replayed", ["queue_name"])

QUEUE_DEPTH = Gauge("queue_depth", "Current number of pending jobs", ["queue_name"])
QUEUE_SCHEDULED = Gauge("queue_scheduled", "Current number of scheduled jobs", ["queue_name"])
QUEUE_RUNNING = Gauge("queue_running", "Current number of running jobs", ["queue_name"])
QUEUE_COMPLETED = Gauge("queue_completed", "Total completed jobs", ["queue_name"])
QUEUE_DEAD_LETTERS = Gauge("queue_dead_letters", "Total dead-lettered jobs", ["queue_name"])

JOB_PROCESSING_DURATION = Histogram(
    "job_processing_duration_seconds",
    "Job processing duration in seconds",
    ["queue_name"],
    buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0],
)

JOB_ATTEMPTS = Histogram(
    "job_attempts",
    "Number of attempts per job",
    ["queue_name"],
    buckets=[1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
)


logger = get_logger(__name__)
settings = get_settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan handler."""
    setup_logging(settings.log_level)
    logger.info("application_starting")

    await init_db()
    logger.info("database_initialized")

    yield

    logger.info("application_shutting_down")
    await close_db()


app = FastAPI(
    title="Reliable Job Queue",
    description="PostgreSQL-backed job queue with dead-letter recovery and observability",
    version="0.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


async def get_job_queue(session: AsyncSession = Depends(get_session)) -> JobQueue:  # noqa: B008
    """Dependency to get JobQueue instance."""
    return JobQueue(session)


@app.post("/jobs", response_model=JobResponse, status_code=201)
async def create_job(
    job_data: JobCreate,
    queue: JobQueue = Depends(get_job_queue),  # noqa: B008
) -> JobResponse:
    """Enqueue a new job."""
    job = await queue.enqueue(
        payload=job_data.payload,
        queue_name=job_data.queue_name,
        priority=job_data.priority,
        run_at=job_data.run_at,
        max_attempts=job_data.max_attempts,
        idempotency_key=job_data.idempotency_key,
    )

    JOBS_ENQUEUED.labels(queue_name=job_data.queue_name).inc()

    return JobResponse.model_validate(job)


@app.get("/jobs/{job_id}", response_model=JobResponse)
async def get_job(
    job_id: int,
    queue: JobQueue = Depends(get_job_queue),  # noqa: B008
) -> JobResponse:
    """Get a job by ID."""
    job = await queue.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return JobResponse.model_validate(job)


@app.get("/jobs", response_model=JobListResponse)
async def list_jobs(
    queue_name: str = Query(default="default"),
    status: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    queue: JobQueue = Depends(get_job_queue),  # noqa: B008
) -> JobListResponse:
    """List jobs with optional filters."""
    jobs = await queue.list_jobs(queue_name, status, limit, offset)

    # Get total count
    from sqlalchemy import func, select

    from app.models import Job
    stmt = select(func.count(Job.id)).where(Job.queue_name == queue_name)
    if status:
        stmt = stmt.where(Job.status == status)
    total_result = await queue.session.execute(stmt)
    total = total_result.scalar() or 0

    return JobListResponse(
        jobs=[JobResponse.model_validate(j) for j in jobs],
        total=total,
        limit=limit,
        offset=offset,
    )


@app.get("/health", response_model=HealthResponse)
async def health_check(
    queue: JobQueue = Depends(get_job_queue),  # noqa: B008
) -> HealthResponse:
    """Health check endpoint."""
    try:
        # Test database connection
        await queue.session.execute(select(1))
        db_status = "healthy"
    except Exception:  # noqa: BLE001
        db_status = "unhealthy"

    stats = await queue.get_queue_stats("default")
    queue_stats = QueueStatsResponse(queue_name="default", **stats)

    # Update Prometheus gauges
    QUEUE_DEPTH.labels(queue_name="default").set(stats["pending"])
    QUEUE_SCHEDULED.labels(queue_name="default").set(stats["scheduled"])
    QUEUE_RUNNING.labels(queue_name="default").set(stats["running"])
    QUEUE_COMPLETED.labels(queue_name="default").set(stats["completed"])
    QUEUE_DEAD_LETTERS.labels(queue_name="default").set(stats["dead_letters"])

    return HealthResponse(
        status="healthy" if db_status == "healthy" else "degraded",
        timestamp=datetime.now(),
        database=db_status,
        queue_stats=queue_stats,
    )


@app.get("/metrics")
async def metrics() -> Response:
    """Prometheus metrics endpoint."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/dead-letters", response_model=DeadLetterListResponse)
async def list_dead_letters(
    queue_name: str = Query(default="default"),
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    queue: JobQueue = Depends(get_job_queue),  # noqa: B008
) -> DeadLetterListResponse:
    """List dead-lettered jobs."""
    dead_letters = await queue.list_dead_letters(queue_name, limit, offset)

    from sqlalchemy import func, select

    from app.models import DeadLetter
    stmt = select(func.count(DeadLetter.id)).where(DeadLetter.queue_name == queue_name)
    total_result = await queue.session.execute(stmt)
    total = total_result.scalar() or 0

    return DeadLetterListResponse(
        dead_letters=[DeadLetterResponse.model_validate(d) for d in dead_letters],
        total=total,
        limit=limit,
        offset=offset,
    )


@app.post("/dead-letters/{dead_letter_id}/replay", response_model=ReplayResponse)
async def replay_dead_letter(
    dead_letter_id: int,
    queue: JobQueue = Depends(get_job_queue),  # noqa: B008
) -> ReplayResponse:
    """Replay a dead-lettered job."""
    job = await queue.replay_dead_letter(dead_letter_id, "api-replay")

    if not job:
        raise HTTPException(status_code=404, detail="Dead letter not found")

    JOBS_REPLAYED.labels(queue_name=job.queue_name).inc()
    JOBS_ENQUEUED.labels(queue_name=job.queue_name).inc()

    return ReplayResponse(
        success=True,
        new_job_id=job.id,
        message=f"Dead letter replayed as job {job.id}",
    )


# Import select at the top for health check
from sqlalchemy import select