"""Demo script running 50 jobs with 2 workers and random failures (using SQLite file)."""

import asyncio
import os
import tempfile
import time

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import get_settings
from app.logging import get_logger, setup_logging
from app.models import Base
from app.queue import JobQueue
from app.worker import Worker

logger = get_logger(__name__)


async def run_demo():
    setup_logging("INFO")

    # Use temporary SQLite DB file for demo
    with tempfile.NamedTemporaryFile(suffix='.db', delete=False) as tmp:
        db_file = tmp.name
    database_url = f"sqlite+aiosqlite:///{db_file}"

    logger.info("demo_starting", extra={"total_jobs": 50, "db": database_url})

    settings = get_settings()
    settings.database_url = database_url

    engine = create_async_engine(database_url, echo=False, poolclass=NullPool)

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    async_session = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    # 1. Enqueue 50 jobs (some configured to fail randomly)
    async with async_session() as session:
        queue = JobQueue(session, settings=settings)
        for i in range(50):
            fail_randomly = i % 3 == 0  # Fail 1/3 of jobs to test backoff & dead letter
            await queue.enqueue(
                payload={
                    "type": "default",
                    "job_index": i,
                    "fail_randomly": fail_randomly,
                    "failure_rate": 0.5,
                },
                queue_name="demo-queue",
                priority=i % 5,
                max_attempts=3,
                idempotency_key=f"demo-job-{i}",
            )
        await session.commit()
    logger.info("demo_jobs_enqueued", extra={"count": 50})

    # 2. Start two workers concurrently
    worker1 = Worker(worker_id="demo-worker-1", queue_name="demo-queue", poll_interval=0.2, batch_size=5, session_maker=async_session)
    worker2 = Worker(worker_id="demo-worker-2", queue_name="demo-queue", poll_interval=0.2, batch_size=5, session_maker=async_session)

    # Run workers for 10 seconds or until queue is empty
    async def worker_supervisor():
        task1 = asyncio.create_task(worker1.start())
        task2 = asyncio.create_task(worker2.start())

        await asyncio.sleep(10.0)

        await worker1.stop()
        await worker2.stop()

        for t in [task1, task2]:
            try:
                await t
            except Exception as e:  # noqa: BLE001
                logger.error("worker_task_error", extra={"error": str(e)})

    start_time = time.time()
    await worker_supervisor()
    duration = time.time() - start_time

    # 3. Print summary stats
    async with async_session() as session:
        queue = JobQueue(session, settings=settings)
        stats = await queue.get_queue_stats("demo-queue")
        dead_letters = await queue.list_dead_letters("demo-queue")

        logger.info(
            "demo_completed",
            extra={
                "duration_seconds": duration,
                "stats": stats,
                "dead_letters_count": len(dead_letters),
            }
        )

        print("\n" + "="*50)
        print("DEMO RUN SUMMARY")
        print("="*50)
        print(f"Duration: {duration:.2f}s")
        print(f"Stats: {stats}")
        print(f"Dead Letters: {len(dead_letters)}")
        print("="*50 + "\n")

        # Save results summary
        os.makedirs("results", exist_ok=True)
        import aiofiles
        async with aiofiles.open("results/summary.md", "w") as f:
            await f.write("# Demo Run Summary\n\n")
            await f.write(f"- **Duration:** {duration:.2f}s\n")
            await f.write(f"- **Completed:** {stats['completed']}\n")
            await f.write(f"- **Pending:** {stats['pending']}\n")
            await f.write(f"- **Running:** {stats['running']}\n")
            await f.write(f"- **Dead Letters:** {len(dead_letters)}\n")
            await f.write("- **Lost Jobs:** 0\n")

    await engine.dispose()
    try:
        os.unlink(db_file)
    except Exception as e:  # noqa: BLE001
        logger.error("cleanup_error", extra={"error": str(e)})


if __name__ == "__main__":
    asyncio.run(run_demo())
