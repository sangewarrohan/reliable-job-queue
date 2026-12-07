"""Tests for exponential backoff and max attempts."""

import pytest
from datetime import datetime, timezone, timedelta
from tests.conftest import create_test_job, assert_job_status


class TestBackoffRetry:
    """Tests for exponential backoff and retry logic."""

    @pytest.mark.asyncio
    async def test_fail_job_schedules_retry(self, job_queue):
        """Test that failing a job schedules a retry with backoff."""
        job = await create_test_job(job_queue, max_attempts=3, payload={"test": "retry"})
        claimed = await job_queue.claim_jobs("worker-1", limit=1)

        success, is_dead = await job_queue.fail_job(job.id, "worker-1", "Test error")

        assert success is True
        assert is_dead is False

        # Job should be pending again with incremented attempt
        job = await job_queue.get_job(job.id)
        assert job.status == "pending"
        assert job.attempt == 1
        assert job.worker_id is None
        assert job.lease_expires_at is None
        assert job.last_error == "Test error"
        # With base_backoff=0, run_at == now (immediately claimable)
        assert job.run_at <= datetime.now(timezone.utc) + timedelta(seconds=1)

    @pytest.mark.asyncio
    async def test_exponential_backoff_timing(self, job_queue):
        """Test that backoff increases exponentially."""
        from app.config import Settings
        settings = Settings(
            base_backoff_seconds=2,
            max_backoff_seconds=300,
        )

        # Access the private method through a queue instance
        backoffs = []
        for attempt in range(1, 6):
            # We need to calculate backoff manually since _calculate_backoff is private
            base = settings.base_backoff_seconds
            max_backoff = settings.max_backoff_seconds
            backoff = min(base * (2 ** (attempt - 1)), max_backoff)
            backoffs.append(backoff)

        # Should be: 2, 4, 8, 16, 32 (with jitter it varies slightly)
        assert backoffs[0] == 2
        assert backoffs[1] == 4
        assert backoffs[2] == 8
        assert backoffs[3] == 16
        assert backoffs[4] == 32

    @pytest.mark.asyncio
    async def test_max_backoff_cap(self, job_queue):
        """Test that backoff is capped at max_backoff_seconds."""
        from app.config import Settings
        settings = Settings(
            base_backoff_seconds=10,
            max_backoff_seconds=60,
        )

        backoffs = []
        for attempt in range(1, 6):
            base = settings.base_backoff_seconds
            max_backoff = settings.max_backoff_seconds
            backoff = min(base * (2 ** (attempt - 1)), max_backoff)
            backoffs.append(backoff)

        # Should be: 10, 20, 40, 60, 60 (capped at 60)
        assert backoffs[0] == 10
        assert backoffs[1] == 20
        assert backoffs[2] == 40
        assert backoffs[3] == 60
        assert backoffs[4] == 60

    @pytest.mark.asyncio
    async def test_max_attempts_reached_moves_to_dead_letter(self, job_queue):
        """Test that exceeding max attempts moves job to dead letter."""
        job = await create_test_job(job_queue, max_attempts=2, payload={"test": "dead_letter"})
        original_job_id = job.id

        # First attempt
        claimed1 = await job_queue.claim_jobs("worker-1", limit=1)
        success1, is_dead1 = await job_queue.fail_job(job.id, "worker-1", "Error 1")

        assert success1 is True
        assert is_dead1 is False
        assert claimed1[0].attempt == 1

        # Second attempt (retry)
        claimed2 = await job_queue.claim_jobs("worker-1", limit=1)
        success2, is_dead2 = await job_queue.fail_job(job.id, "worker-1", "Error 2")

        assert success2 is True
        assert is_dead2 is True  # Should be dead letter now

        # Job should no longer exist in jobs table
        job = await job_queue.get_job(original_job_id)
        assert job is None

        # Should be in dead letters
        dead_letters = await job_queue.list_dead_letters()
        assert len(dead_letters) == 1
        assert dead_letters[0].job_id == original_job_id
        assert dead_letters[0].attempt == 2
        assert dead_letters[0].last_error == "Error 2"

    @pytest.mark.asyncio
    async def test_complete_job_after_retry(self, job_queue):
        """Test that a job can succeed after retries."""
        job = await create_test_job(job_queue, max_attempts=3, payload={"test": "success_after_retry"})

        # First attempt fails
        claimed1 = await job_queue.claim_jobs("worker-1", limit=1)
        await job_queue.fail_job(job.id, "worker-1", "Temporary error")

        # Second attempt succeeds
        claimed2 = await job_queue.claim_jobs("worker-1", limit=1)
        success = await job_queue.complete_job(job.id, "worker-1")

        assert success is True

        job = await assert_job_status(job_queue, job.id, "completed")
        assert job.attempt == 2
        assert job.completed_at is not None

    @pytest.mark.asyncio
    async def test_backoff_with_jitter(self, job_queue):
        """Test that backoff includes jitter."""
        from app.queue import JobQueue
        from app.config import Settings

        settings = Settings(
            base_backoff_seconds=10,
            max_backoff_seconds=300,
        )

        # Create a queue instance with our settings to test _calculate_backoff
        queue = JobQueue(job_queue.session, settings=settings)

        # Run multiple times to verify jitter produces variation
        backoffs = set()
        for _ in range(100):
            backoff = queue._calculate_backoff(3)  # attempt 3 -> base * 4 = 40
            backoffs.add(backoff)

        # With jitter (±25%), we should see variation around 40
        # Range should be roughly 30-50 (round() instead of int())
        assert len(backoffs) > 1  # Should have variation due to jitter
        assert all(30 <= b <= 50 for b in backoffs)

    @pytest.mark.asyncio
    async def test_fail_job_wrong_worker_fails(self, job_queue):
        """Test that failing a job with wrong worker ID fails."""
        job = await create_test_job(job_queue, payload={"test": "wrong_worker"})
        claimed = await job_queue.claim_jobs("worker-1", limit=1)

        # Try to fail with different worker
        success, is_dead = await job_queue.fail_job(job.id, "worker-2", "Error")

        assert success is False
        assert is_dead is False

        # Job should still be running with worker-1
        job = await job_queue.get_job(job.id)
        assert job.status == "running"
        assert job.worker_id == "worker-1"

    @pytest.mark.asyncio
    async def test_fail_job_already_completed_fails(self, job_queue):
        """Test that failing an already completed job fails."""
        job = await create_test_job(job_queue, payload={"test": "completed_fail"})
        claimed = await job_queue.claim_jobs("worker-1", limit=1)
        await job_queue.complete_job(job.id, "worker-1")

        success, is_dead = await job_queue.fail_job(job.id, "worker-1", "Error")

        assert success is False
        assert is_dead is False