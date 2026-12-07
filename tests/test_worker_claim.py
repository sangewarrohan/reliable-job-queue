"""Tests for worker job claiming with SKIP LOCKED."""

import pytest
from tests.conftest import create_test_job, assert_job_status


class TestWorkerClaim:
    """Tests for worker job claiming."""

    @pytest.mark.asyncio
    async def test_claim_single_job(self, job_queue):
        """Test claiming a single job."""
        job = await create_test_job(job_queue, payload={"type": "test"})

        claimed = await job_queue.claim_jobs("worker-1", limit=1)

        assert len(claimed) == 1
        assert claimed[0].id == job.id
        assert claimed[0].status == "running"
        assert claimed[0].worker_id == "worker-1"
        assert claimed[0].attempt == 1
        assert claimed[0].lease_expires_at is not None

    @pytest.mark.asyncio
    async def test_claim_multiple_jobs(self, job_queue):
        """Test claiming multiple jobs at once."""
        jobs = []
        for i in range(5):
            job = await create_test_job(job_queue, payload={"index": i})
            jobs.append(job)

        claimed = await job_queue.claim_jobs("worker-1", limit=10)

        assert len(claimed) == 5
        claimed_ids = {j.id for j in claimed}
        expected_ids = {j.id for j in jobs}
        assert claimed_ids == expected_ids

    @pytest.mark.asyncio
    async def test_claim_respects_limit(self, job_queue):
        """Test that claim respects the limit parameter."""
        for i in range(10):
            await create_test_job(job_queue, payload={"index": i})

        claimed = await job_queue.claim_jobs("worker-1", limit=3)

        assert len(claimed) == 3

    @pytest.mark.asyncio
    async def test_two_workers_never_claim_same_job(self, job_queue):
        """Critical test: two workers never claim the same job."""
        # Create 10 jobs
        for i in range(10):
            await create_test_job(job_queue, payload={"index": i})

        # Both workers claim simultaneously
        worker1_jobs = await job_queue.claim_jobs("worker-1", limit=10)
        worker2_jobs = await job_queue.claim_jobs("worker-2", limit=10)

        worker1_ids = {j.id for j in worker1_jobs}
        worker2_ids = {j.id for j in worker2_jobs}

        # No overlap
        overlap = worker1_ids & worker2_ids
        assert len(overlap) == 0, f"Workers claimed same jobs: {overlap}"

        # All jobs claimed (10 total)
        total_claimed = len(worker1_ids) + len(worker2_ids)
        assert total_claimed == 10

    @pytest.mark.asyncio
    async def test_claim_only_pending_jobs(self, job_queue):
        """Test that only pending jobs are claimed."""
        # Create jobs in different states
        pending_job = await create_test_job(job_queue, payload={"state": "pending"})

        # Create a running job manually
        from app.models import Job
        from datetime import datetime, timezone, timedelta
        running_job = Job(
            queue_name="default",
            payload={"state": "running"},
            status="running",
            worker_id="other-worker",
            attempt=1,
            max_attempts=3,
            run_at=datetime.now(timezone.utc),
            started_at=datetime.now(timezone.utc),
            lease_expires_at=datetime.now(timezone.utc) + timedelta(seconds=30),
        )
        job_queue.session.add(running_job)
        await job_queue.session.flush()

        # Create a completed job
        completed_job = Job(
            queue_name="default",
            payload={"state": "completed"},
            status="completed",
            attempt=1,
            max_attempts=3,
            run_at=datetime.now(timezone.utc),
            started_at=datetime.now(timezone.utc),
            completed_at=datetime.now(timezone.utc),
        )
        job_queue.session.add(completed_job)
        await job_queue.session.flush()

        claimed = await job_queue.claim_jobs("worker-1", limit=10)

        assert len(claimed) == 1
        assert claimed[0].id == pending_job.id

    @pytest.mark.asyncio
    async def test_claim_respects_run_at(self, job_queue):
        """Test that jobs with future run_at are not claimed."""
        from datetime import datetime, timezone, timedelta

        # Job ready now
        await create_test_job(job_queue, payload={"ready": True})

        # Job scheduled for future
        future = datetime.now(timezone.utc) + timedelta(hours=1)
        await create_test_job(job_queue, run_at=future, payload={"scheduled": True})

        claimed = await job_queue.claim_jobs("worker-1", limit=10)

        assert len(claimed) == 1
        assert claimed[0].payload["ready"] is True

    @pytest.mark.asyncio
    async def test_claim_respects_queue_name(self, job_queue):
        """Test that workers only claim from their queue."""
        await create_test_job(job_queue, queue_name="default", payload={"queue": "default"})
        await create_test_job(job_queue, queue_name="emails", payload={"queue": "emails"})
        await create_test_job(job_queue, queue_name="webhooks", payload={"queue": "webhooks"})

        claimed = await job_queue.claim_jobs("worker-1", queue_name="emails", limit=10)

        assert len(claimed) == 1
        assert claimed[0].queue_name == "emails"

    @pytest.mark.asyncio
    async def test_claim_priority_order(self, job_queue):
        """Test that higher priority jobs are claimed first."""
        await create_test_job(job_queue, priority=0, payload={"priority": "low"})
        await create_test_job(job_queue, priority=10, payload={"priority": "high"})
        await create_test_job(job_queue, priority=5, payload={"priority": "medium"})

        claimed = await job_queue.claim_jobs("worker-1", limit=10)

        assert len(claimed) == 3
        # Should be ordered by priority desc
        assert claimed[0].priority == 10
        assert claimed[1].priority == 5
        assert claimed[2].priority == 0

    @pytest.mark.asyncio
    async def test_claim_updates_attempt_count(self, job_queue):
        """Test that attempt count is incremented on claim."""
        job = await create_test_job(job_queue, payload={"test": "attempt"})

        claimed = await job_queue.claim_jobs("worker-1", limit=1)

        assert claimed[0].attempt == 1

        # Complete and fail to test retry attempt increment
        await job_queue.complete_job(claimed[0].id, "worker-1")

        # Create new job and fail it
        job2 = await create_test_job(job_queue, payload={"test": "retry"})
        claimed2 = await job_queue.claim_jobs("worker-1", limit=1)
        await job_queue.fail_job(claimed2[0].id, "worker-1", "Test error")

        # Claim again - should be attempt 2
        claimed3 = await job_queue.claim_jobs("worker-1", limit=1)
        assert claimed3[0].attempt == 2