"""Worker process for claiming and executing jobs."""

import asyncio
import signal
import time
from contextlib import AsyncExitStack
from types import TracebackType
from typing import TYPE_CHECKING

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import get_settings
from app.db import close_db, get_session
from app.handlers import get_handler
from app.logging import LogContext, get_logger, setup_logging
from app.queue import JobQueue

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession as AsyncSessionType

logger = get_logger(__name__)
settings = get_settings()


class Worker:
    """Background worker that claims and processes jobs."""

    def __init__(
        self,
        worker_id: str,
        queue_name: str = "default",
        poll_interval: float = 1.0,
        batch_size: int = 10,
        session_maker: async_sessionmaker | None = None,
    ):
        self.worker_id = worker_id
        self.queue_name = queue_name
        self.poll_interval = poll_interval
        self.batch_size = batch_size
        self.running = False
        self.session: AsyncSession | None = None
        self.queue: JobQueue | None = None
        self._shutdown_event = asyncio.Event()
        self._lease_extension_task: asyncio.Task | None = None
        self._current_job_id: int | None = None
        self._session_maker = session_maker
        self._owns_session = session_maker is None
        self._session_ctx: AsyncExitStack | None = None

    async def start(self) -> None:
        """Start the worker."""
        self.running = True
        if self._owns_session:
            self._session_ctx = AsyncExitStack()
            self.session = await self._session_ctx.enter_async_context(get_session())
        else:
            assert self._session_maker is not None
            self.session = self._session_maker()
            self._session_ctx = AsyncExitStack()
            await self._session_ctx.enter_async_context(self.session)
        self.queue = JobQueue(self.session)

        # Register signal handlers (only if not Windows / main thread)
        loop = asyncio.get_running_loop()
        try:
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.add_signal_handler(sig, lambda: asyncio.create_task(self.stop()))
        except NotImplementedError:
            pass

        logger.info("worker_started", extra={"queue": self.queue_name})

        # Start main loop
        await self._run_loop()

    async def stop(self) -> None:
        """Stop the worker gracefully."""
        if not self.running:
            return

        logger.info("worker_stopping")
        self.running = False
        self._shutdown_event.set()

        # Cancel lease extension if running
        if self._lease_extension_task:
            self._lease_extension_task.cancel()
            try:
                await self._lease_extension_task
            except asyncio.CancelledError:
                pass

        # Wait for current job to finish (with timeout)
        if self._current_job_id:
            logger.info("waiting_for_current_job")
            try:
                await asyncio.wait_for(self._shutdown_event.wait(), timeout=30.0)
            except TimeoutError:
                logger.warning("shutdown_timeout")

        if self._session_ctx:
            try:
                await self._session_ctx.__aexit__(None, None, None)
            except Exception as e:  # noqa: BLE001
                logger.error("session_cleanup_error", extra={"error": str(e)})

        if self._owns_session:
            await close_db()
        logger.info("worker_stopped")

    async def _run_loop(self) -> None:
        """Main worker loop."""
        assert self.queue is not None
        assert self.session is not None
        while self.running:
            try:
                # Reclaim stale jobs first
                reclaimed = await self.queue.reclaim_stale_jobs(self.worker_id)
                if reclaimed:
                    logger.info("reclaimed_stale_jobs", extra={"count": reclaimed})

                # Claim new jobs
                jobs = await self.queue.claim_jobs(
                    worker_id=self.worker_id,
                    queue_name=self.queue_name,
                    limit=self.batch_size,
                )

                if jobs:
                    # Process jobs concurrently
                    await asyncio.gather(
                        *[self._process_job(job) for job in jobs],
                        return_exceptions=True,
                    )
                    # Commit the session after processing batch
                    if not self._owns_session:
                        await self.session.commit()
                else:
                    # No jobs available, wait before polling again
                    await asyncio.sleep(self.poll_interval)

            except asyncio.CancelledError:
                break
            except Exception as e:  # noqa: BLE001
                logger.error("worker_loop_error", extra={"error": str(e)})
                await asyncio.sleep(self.poll_interval)

    async def _process_job(self, job) -> None:
        """Process a single job."""
        self._current_job_id = job.id
        start_time = time.time()

        with LogContext(logger, job_id=job.id, attempt=job.attempt, worker_id=self.worker_id, queue_name=self.queue_name):
            logger.info("job_processing_started", extra={"payload": job.payload})

            # Start lease extension task
            self._lease_extension_task = asyncio.create_task(
                self._extend_lease_periodically(job.id)
            )

            try:
                # Get handler for this job type
                handler = get_handler(job.payload.get("type", "default"))
                if handler is None:
                    raise RuntimeError(f"No handler registered for job type: {job.payload.get('type', 'default')}")

                # Execute the handler
                await handler(job.payload, job.idempotency_key)

                # Mark job as completed
                assert self.queue is not None
                success = await self.queue.complete_job(job.id, self.worker_id)

                if success:
                    duration = time.time() - start_time
                    logger.info("job_completed", extra={"duration_seconds": duration})
                else:
                    logger.warning("job_complete_failed_maybe_already_handled")

            except Exception as e:  # noqa: BLE001
                error_msg = f"{type(e).__name__}: {e!s}"
                logger.error("job_failed", extra={"error": error_msg})

                assert self.queue is not None
                success, is_dead = await self.queue.fail_job(job.id, self.worker_id, error_msg)

                if is_dead:
                    logger.error("job_moved_to_dead_letter", extra={"job_id": job.id})
            finally:
                # Cancel lease extension
                if self._lease_extension_task:
                    self._lease_extension_task.cancel()
                    try:
                        await self._lease_extension_task
                    except asyncio.CancelledError:
                        pass

                self._current_job_id = None
                self._lease_extension_task = None

    async def _extend_lease_periodically(self, job_id: int) -> None:
        """Periodically extend the lease on a running job."""
        assert self.queue is not None
        try:
            while self.running and self._current_job_id == job_id:
                # Extend lease at 50% of lease duration
                await asyncio.sleep(settings.worker_lease_seconds / 2)

                if self._current_job_id != job_id:
                    break

                success = await self.queue.extend_lease(job_id, self.worker_id)
                if not success:
                    logger.warning("lease_extension_failed", extra={"job_id": job_id})
                    break

                logger.debug("lease_extended", extra={"job_id": job_id})
        except asyncio.CancelledError:
            pass
        except Exception as e:  # noqa: BLE001
            logger.error("lease_extension_error", extra={"job_id": job_id, "error": str(e)})


async def run_worker(
    worker_id: str = "worker-1",
    queue_name: str = "default",
    poll_interval: float = 1.0,
    batch_size: int = 10,
) -> None:
    """Run a worker instance."""
    worker = Worker(
        worker_id=worker_id,
        queue_name=queue_name,
        poll_interval=poll_interval,
        batch_size=batch_size,
    )
    await worker.start()


if __name__ == "__main__":
    import os

    worker_id = os.getenv("WORKER_ID", "worker-1")
    queue_name = os.getenv("QUEUE_NAME", "default")
    poll_interval = float(os.getenv("POLL_INTERVAL", "1.0"))
    batch_size = int(os.getenv("BATCH_SIZE", "10"))

    setup_logging(os.getenv("LOG_LEVEL", "INFO"))

    asyncio.run(run_worker(worker_id, queue_name, poll_interval, batch_size))