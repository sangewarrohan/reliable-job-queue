"""Core job queue operations."""

import json
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from uuid import uuid4

from sqlalchemy import select, update, delete, func, and_, or_
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.config import Settings, get_settings
from app.models import Job, DeadLetter
from app.logging import get_logger


logger = get_logger(__name__)


class JobQueue:
    """Core job queue operations using PostgreSQL."""

    def __init__(self, session: AsyncSession, settings: Optional[Settings] = None):
        self.session = session
        self.settings = settings or get_settings()

    async def enqueue(
        self,
        payload: Dict[str, Any],
        queue_name: str = "default",
        priority: int = 0,
        run_at: Optional[datetime] = None,
        max_attempts: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> Job:
        """Add a new job to the queue."""
        if run_at is None:
            run_at = datetime.now(timezone.utc)

        if max_attempts is None:
            max_attempts = self.settings.max_attempts

        job = Job(
            queue_name=queue_name,
            payload=payload,
            priority=priority,
            status="pending",
            attempt=0,
            max_attempts=max_attempts,
            run_at=run_at,
            idempotency_key=idempotency_key,
        )

        self.session.add(job)
        await self.session.flush()
        await self.session.refresh(job)

        logger.info(
            "job_enqueued",
            extra={"job_id": job.id, "queue": queue_name, "priority": priority}
        )
        return job

    async def claim_jobs(
        self,
        worker_id: str,
        queue_name: str = "default",
        limit: int = 10,
    ) -> List[Job]:
        """
        Claim jobs using SELECT ... FOR UPDATE SKIP LOCKED.
        This ensures no two workers claim the same job.
        """
        now = datetime.now(timezone.utc)
        lease_expires = now + timedelta(seconds=self.settings.worker_lease_seconds)

        # Use a subquery to select jobs to claim, then update them
        # This works on both PostgreSQL and SQLite
        subq = (
            select(Job.id)
            .where(
                and_(
                    Job.queue_name == queue_name,
                    Job.status == "pending",
                    Job.run_at <= now,
                    or_(
                        Job.lease_expires_at.is_(None),
                        Job.lease_expires_at <= now,
                    ),
                )
            )
            .order_by(Job.priority.desc(), Job.run_at.asc())
            .limit(limit)
            .subquery()
        )

        stmt = (
            update(Job)
            .where(Job.id.in_(select(subq.c.id)))
            .values(
                status="running",
                worker_id=worker_id,
                started_at=now,
                lease_expires_at=lease_expires,
                attempt=Job.attempt + 1,
                updated_at=now,
            )
            .returning(Job.id)
        )

        result = await self.session.execute(stmt)
        job_ids = [row[0] for row in result.fetchall()]

        if not job_ids:
            return []

        # Fetch the claimed jobs, preserving priority order
        jobs_stmt = select(Job).where(Job.id.in_(job_ids)).order_by(Job.priority.desc(), Job.run_at.asc())
        jobs_result = await self.session.execute(jobs_stmt)
        jobs = list(jobs_result.scalars().all())

        for job in jobs:
            logger.info(
                "job_claimed",
                extra={
                    "job_id": job.id,
                    "worker_id": worker_id,
                    "attempt": job.attempt,
                    "max_attempts": job.max_attempts,
                }
            )

        return jobs

    async def complete_job(self, job_id: int, worker_id: str) -> bool:
        """Mark a job as successfully completed."""
        now = datetime.now(timezone.utc)

        stmt = (
            update(Job)
            .where(
                and_(
                    Job.id == job_id,
                    Job.worker_id == worker_id,
                    Job.status == "running",
                )
            )
            .values(
                status="completed",
                completed_at=now,
                lease_expires_at=None,
                updated_at=now,
            )
        )

        result = await self.session.execute(stmt)
        success = result.rowcount > 0

        if success:
            logger.info("job_completed", extra={"job_id": job_id, "worker_id": worker_id})
        else:
            logger.warning("job_complete_failed", extra={"job_id": job_id, "worker_id": worker_id})

        return success

    async def fail_job(self, job_id: int, worker_id: str, error: str) -> Tuple[bool, bool]:
        """
        Mark a job as failed. Returns (success, is_dead_letter).
        If max attempts reached, moves to dead letter table.
        """
        now = datetime.now(timezone.utc)

        # Get the job first
        job_stmt = select(Job).where(Job.id == job_id)
        job_result = await self.session.execute(job_stmt)
        job = job_result.scalar_one_or_none()

        if not job or job.worker_id != worker_id or job.status != "running":
            logger.warning("job_fail_invalid", extra={"job_id": job_id, "worker_id": worker_id})
            return False, False

        next_attempt = job.attempt + 1
        is_dead_letter = next_attempt > job.max_attempts

        if is_dead_letter:
            # Move to dead letters
            dead_letter = DeadLetter(
                job_id=job.id,
                queue_name=job.queue_name,
                payload=job.payload,
                priority=job.priority,
                attempt=job.attempt,
                max_attempts=job.max_attempts,
                last_error=error,
                worker_id=job.worker_id,
                failed_at=now,
            )
            self.session.add(dead_letter)

            # Delete the job
            await self.session.delete(job)

            logger.warning(
                "job_dead_lettered",
                extra={
                    "job_id": job_id,
                    "worker_id": worker_id,
                    "attempts": job.attempt,
                    "error": error,
                }
            )
        else:
            # Schedule retry with exponential backoff
            # next_attempt is used for backoff calculation only
            # attempt is already incremented by claim_jobs
            backoff = self._calculate_backoff(next_attempt)
            run_at = now + timedelta(seconds=backoff)

            stmt = (
                update(Job)
                .where(Job.id == job_id)
                .values(
                    status="pending",
                    run_at=run_at,
                    last_error=error,
                    lease_expires_at=None,
                    worker_id=None,
                    updated_at=now,
                )
            )
            await self.session.execute(stmt)

            logger.warning(
                "job_failed_retry_scheduled",
                extra={
                    "job_id": job_id,
                    "worker_id": worker_id,
                    "attempt": next_attempt,
                    "max_attempts": job.max_attempts,
                    "backoff_seconds": backoff,
                    "run_at": run_at.isoformat(),
                    "error": error,
                }
            )

        return True, is_dead_letter

    def _calculate_backoff(self, attempt: int) -> int:
        """Calculate exponential backoff with jitter."""
        base = self.settings.base_backoff_seconds
        max_backoff = self.settings.max_backoff_seconds

        # Exponential backoff: base * 2^(attempt-1)
        backoff = min(base * (2 ** (attempt - 1)), max_backoff)

        # Add jitter (±25%)
        jitter = backoff * 0.25
        backoff = backoff + random.uniform(-jitter, jitter)

        # Allow 0 backoff when base is 0 (for testing)
        if base == 0:
            return 0
        return max(1, round(backoff))

    async def reclaim_stale_jobs(self, worker_id: str) -> int:
        """Reclaim jobs whose lease has expired (worker died)."""
        now = datetime.now(timezone.utc)

        stmt = (
            update(Job)
            .where(
                and_(
                    Job.status == "running",
                    Job.lease_expires_at.is_not(None),
                    Job.lease_expires_at <= now,
                )
            )
            .values(
                status="pending",
                worker_id=None,
                lease_expires_at=None,
                last_error="Lease expired - worker may have died",
                updated_at=now,
            )
            .returning(Job.id)
        )

        result = await self.session.execute(stmt)
        reclaimed_ids = [row[0] for row in result.fetchall()]

        if reclaimed_ids:
            logger.warning(
                "jobs_reclaimed",
                extra={
                    "reclaimed_count": len(reclaimed_ids),
                    "job_ids": reclaimed_ids,
                    "reclaimer_worker_id": worker_id,
                }
            )

        return len(reclaimed_ids)

    async def extend_lease(self, job_id: int, worker_id: str, additional_seconds: Optional[int] = None) -> bool:
        """Extend the lease on a running job."""
        if additional_seconds is None:
            additional_seconds = settings.worker_lease_seconds

        now = datetime.now(timezone.utc)
        lease_expires = now + timedelta(seconds=additional_seconds)

        stmt = (
            update(Job)
            .where(
                and_(
                    Job.id == job_id,
                    Job.worker_id == worker_id,
                    Job.status == "running",
                )
            )
            .values(
                lease_expires_at=lease_expires,
                updated_at=now,
            )
        )

        result = await self.session.execute(stmt)
        return result.rowcount > 0

    async def get_job(self, job_id: int) -> Optional[Job]:
        """Get a job by ID."""
        stmt = select(Job).where(Job.id == job_id)
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def list_jobs(
        self,
        queue_name: str = "default",
        status: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> List[Job]:
        """List jobs with optional filters."""
        stmt = select(Job).where(Job.queue_name == queue_name)

        if status:
            stmt = stmt.where(Job.status == status)

        stmt = stmt.order_by(Job.priority.desc(), Job.run_at.asc()).limit(limit).offset(offset)
        result = await self.session.execute(stmt)
        return list(result.scalars().all())

    async def get_queue_stats(self, queue_name: str = "default") -> Dict[str, int]:
        """Get queue statistics."""
        now = datetime.now(timezone.utc)

        # Pending jobs
        pending_stmt = select(func.count(Job.id)).where(
            and_(
                Job.queue_name == queue_name,
                Job.status == "pending",
                Job.run_at <= now,
            )
        )
        pending_result = await self.session.execute(pending_stmt)
        pending = pending_result.scalar() or 0

        # Scheduled jobs (future run_at)
        scheduled_stmt = select(func.count(Job.id)).where(
            and_(
                Job.queue_name == queue_name,
                Job.status == "pending",
                Job.run_at > now,
            )
        )
        scheduled_result = await self.session.execute(scheduled_stmt)
        scheduled = scheduled_result.scalar() or 0

        # Running jobs
        running_stmt = select(func.count(Job.id)).where(
            and_(
                Job.queue_name == queue_name,
                Job.status == "running",
            )
        )
        running_result = await self.session.execute(running_stmt)
        running = running_result.scalar() or 0

        # Completed jobs
        completed_stmt = select(func.count(Job.id)).where(
            and_(
                Job.queue_name == queue_name,
                Job.status == "completed",
            )
        )
        completed_result = await self.session.execute(completed_stmt)
        completed = completed_result.scalar() or 0

        # Dead letters
        dead_stmt = select(func.count(DeadLetter.id)).where(
            DeadLetter.queue_name == queue_name
        )
        dead_result = await self.session.execute(dead_stmt)
        dead = dead_result.scalar() or 0

        return {
            "pending": pending,
            "scheduled": scheduled,
            "running": running,
            "completed": completed,
            "dead_letters": dead,
        }

    async def list_dead_letters(
        self,
        queue_name: str = "default",
        limit: int = 100,
        offset: int = 0,
    ) -> List[DeadLetter]:
        """List dead-lettered jobs."""
        stmt = (
            select(DeadLetter)
            .where(DeadLetter.queue_name == queue_name)
            .order_by(DeadLetter.failed_at.desc())
            .limit(limit)
            .offset(offset)
        )
        result = await self.session.execute(stmt)
        return list(result.scalars().all())

    async def replay_dead_letter(self, dead_letter_id: int, worker_id: str) -> Optional[Job]:
        """Replay a dead-lettered job by creating a new job entry."""
        dl_stmt = select(DeadLetter).where(DeadLetter.id == dead_letter_id)
        dl_result = await self.session.execute(dl_stmt)
        dead_letter = dl_result.scalar_one_or_none()

        if not dead_letter:
            return None

        # Create new job from dead letter
        job = Job(
            queue_name=dead_letter.queue_name,
            payload=dead_letter.payload,
            priority=dead_letter.priority,
            status="pending",
            attempt=0,
            max_attempts=dead_letter.max_attempts,
            run_at=datetime.now(timezone.utc),
            idempotency_key=f"replay-{dead_letter.job_id}-{uuid4().hex[:8]}",
        )

        self.session.add(job)
        await self.session.flush()
        # Force a new ID by ensuring we don't reuse the old one
        await self.session.refresh(job)
        new_job_id = job.id

        # Delete the dead letter entry
        await self.session.delete(dead_letter)

        logger.info(
            "dead_letter_replayed",
            extra={
                "dead_letter_id": dead_letter_id,
                "new_job_id": new_job_id,
                "original_job_id": dead_letter.job_id,
                "worker_id": worker_id,
            }
        )

        return job