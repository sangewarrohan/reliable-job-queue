"""Tests for job enqueueing."""

import pytest
from datetime import datetime, timezone, timedelta

from tests.conftest import create_test_job, assert_job_status


class TestEnqueue:
    """Tests for enqueueing jobs."""

    @pytest.mark.asyncio
    async def test_enqueue_basic(self, job_queue):
        """Test basic job enqueueing."""
        job = await create_test_job(job_queue, payload={"type": "test", "value": 42})

        assert job.id is not None
        assert job.status == "pending"
        assert job.attempt == 0
        assert job.max_attempts == 3
        assert job.queue_name == "default"
        assert job.payload == {"type": "test", "value": 42}
        assert job.priority == 0

    @pytest.mark.asyncio
    async def test_enqueue_with_custom_queue(self, job_queue):
        """Test enqueueing to a specific queue."""
        job = await create_test_job(job_queue, queue_name="emails", payload={"to": "test@example.com"})

        assert job.queue_name == "emails"

    @pytest.mark.asyncio
    async def test_enqueue_with_priority(self, job_queue):
        """Test enqueueing with priority."""
        job = await create_test_job(job_queue, priority=10, payload={"urgent": True})

        assert job.priority == 10

    @pytest.mark.asyncio
    async def test_enqueue_with_run_at(self, job_queue):
        """Test enqueueing with scheduled run time."""
        future = datetime.now(timezone.utc) + timedelta(hours=1)
        job = await create_test_job(job_queue, run_at=future, payload={"scheduled": True})

        assert job.run_at.replace(tzinfo=None) == future.replace(tzinfo=None)
        assert job.status == "pending"

    @pytest.mark.asyncio
    async def test_enqueue_with_max_attempts(self, job_queue):
        """Test enqueueing with custom max attempts."""
        job = await create_test_job(job_queue, max_attempts=10, payload={"retries": 10})

        assert job.max_attempts == 10

    @pytest.mark.asyncio
    async def test_enqueue_with_idempotency_key(self, job_queue):
        """Test enqueueing with idempotency key."""
        job = await create_test_job(job_queue, idempotency_key="unique-key-123", payload={"data": "test"})

        assert job.idempotency_key == "unique-key-123"

    @pytest.mark.asyncio
    async def test_enqueue_idempotency_prevents_duplicate(self, job_queue):
        """Test that duplicate idempotency keys are rejected."""
        await create_test_job(job_queue, idempotency_key="duplicate-key", payload={"data": "test1"})

        # Second enqueue with same key should fail
        from sqlalchemy.exc import IntegrityError
        with pytest.raises(IntegrityError):
            await create_test_job(job_queue, idempotency_key="duplicate-key", payload={"data": "test2"})

    @pytest.mark.asyncio
    async def test_enqueue_defaults(self, job_queue):
        """Test default values are applied correctly."""
        job = await create_test_job(job_queue)

        assert job.status == "pending"
        assert job.attempt == 0
        assert job.max_attempts == 3  # from test settings
        assert job.priority == 0
        assert job.queue_name == "default"
        assert job.worker_id is None
        assert job.lease_expires_at is None
        assert job.last_error is None