"""Pytest configuration and fixtures."""

import asyncio
import os
import tempfile
from typing import AsyncGenerator, Generator

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import Settings
from app.db import Base, get_session
from app.main import app
from app.models import Job, DeadLetter
from app.queue import JobQueue


# Test database URL (uses SQLite for testing - file-based to persist across connections)
import tempfile
TEST_DB_FILE = tempfile.NamedTemporaryFile(suffix='.db', delete=False).name
TEST_DATABASE_URL = f"sqlite+aiosqlite:///{TEST_DB_FILE}"


@pytest.fixture(scope="session")
def event_loop() -> Generator[asyncio.AbstractEventLoop, None, None]:
    """Create an event loop for the test session."""
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()


@pytest.fixture(scope="session")
async def test_engine():
    """Create test database engine."""
    engine = create_async_engine(
        TEST_DATABASE_URL,
        echo=False,
        poolclass=NullPool,
    )

    # Create all tables
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    yield engine

    # Clean up
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)

    await engine.dispose()
    import os
    os.unlink(TEST_DB_FILE)


@pytest.fixture
async def test_session(test_engine) -> AsyncGenerator[AsyncSession, None]:
    """Create a test database session with transaction rollback."""
    async_session = async_sessionmaker(test_engine, class_=AsyncSession, expire_on_commit=False)

    async with async_session() as session:
        # Begin a transaction
        async with session.begin():
            yield session
            # Rollback after each test
            await session.rollback()


@pytest.fixture
async def job_queue(test_session: AsyncSession, settings: Settings) -> JobQueue:
    """Create a JobQueue instance for testing with custom settings."""
    return JobQueue(test_session, settings=settings)


@pytest.fixture
async def client(test_session: AsyncSession) -> AsyncGenerator[AsyncClient, None]:
    """Create an async test client with overridden dependencies."""

    async def override_get_session() -> AsyncGenerator[AsyncSession, None]:
        yield test_session

    app.dependency_overrides[get_session] = override_get_session

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as ac:
        yield ac

    app.dependency_overrides.clear()


@pytest.fixture
def settings() -> Settings:
    """Get test settings."""
    return Settings(
        database_url=TEST_DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://"),
        log_level="DEBUG",
        worker_lease_seconds=5,  # Short lease for testing
        max_attempts=3,
        base_backoff_seconds=0,  # No backoff for testing so retries can be claimed immediately
        max_backoff_seconds=10,
    )


# Helper functions for tests
async def create_test_job(
    job_queue: JobQueue,
    payload: dict = None,
    queue_name: str = "default",
    priority: int = 0,
    run_at: str = None,
    max_attempts: int = 3,
    idempotency_key: str = None,
) -> Job:
    """Create a test job."""
    if payload is None:
        payload = {"type": "default", "data": "test"}

    return await job_queue.enqueue(
        payload=payload,
        queue_name=queue_name,
        priority=priority,
        run_at=run_at,
        max_attempts=max_attempts,
        idempotency_key=idempotency_key,
    )


async def assert_job_status(job_queue: JobQueue, job_id: int, expected_status: str) -> Job:
    """Assert a job has the expected status."""
    job = await job_queue.get_job(job_id)
    assert job is not None, f"Job {job_id} not found"
    assert job.status == expected_status, f"Expected status {expected_status}, got {job.status}"
    return job