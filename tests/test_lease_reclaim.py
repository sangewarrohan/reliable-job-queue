"""Tests for lease expiry and job reclaim."""

import pytest
from datetime import datetime, timezone, timedelta
from tests.conftest import create_test_job, assert_job_status


class TestLeaseReclaim:
    """Tests for lease expiry and reclaiming stale jobs."""

    @pytest.mark.asyncio
    async def test_reclaim_expired_lease(self, job_queue):
        """Test that expired leases are reclaimed."""
        # Create and claim a job
        job = await create_test_job(job_queue, payload={"test": "lease"})
        claimed = await job_queue.claim_jobs("worker-1", limit=1)
        assert claimed[0].status == "running"
        assert claimed[0].worker_id == "worker-1"

        # Manually expire the lease
        from app.models import Job
        from sqlalchemy import update
        expired_time = datetime.now(timezone.utc) - timedelta(seconds=10)
        stmt = update(Job).where(Job.id == job.id).values(lease_expires_at=expired_time)
        await job_queue.session.execute(stmt)
        await job_queue.session.commit()

        # Reclaim stale jobs
        reclaimed_count = await job_queue.reclaim_stale_jobs("worker-2")

        assert reclaimed_count == 1

        # Verify job is back to pending
        job = await assert_job_status(job_queue, job.id, "pending")
        assert job.worker_id is None
        assert job.lease_expires_at is None
        assert "Lease expired" in job.last_error

    @pytest.mark.asyncio
    async def test_reclaim_does_not_affect_active_leases(self, job_queue):
        """Test that active leases are not reclaimed."""
        job = await create_test_job(job_queue, payload={"test": "active_lease"})
        claimed = await job_queue.claim_jobs("worker-1", limit=1)

        # Lease is still valid (not expired)
        reclaimed_count = await job_queue.reclaim_stale_jobs("worker-2")

        assert reclaimed_count == 0

        # Job should still be running with worker-1
        job = await job_queue.get_job(job.id)
        assert job.status == "running"
        assert job.worker_id == "worker-1"

    @pytest.mark.asyncio
    async def test_reclaim_only_running_jobs(self, job_queue):
        """Test that only running jobs are reclaimed."""
        # Pending job (should not be reclaimed)
        await create_test_job(job_queue, payload={"state": "pending"})

        # Completed job (should not be reclaimed)
        from app.models import Job
        completed = Job(
            queue_name="default",
            payload={"state": "completed"},
            status="completed",
            attempt=1,
            max_attempts=3,
            run_at=datetime.now(timezone.utc),
            started_at=datetime.now(timezone.utc),
            completed_at=datetime.now(timezone.utc),
        )
        job_queue.session.add(completed)
        await job_queue.session.flush()

        # Running job with expired lease (should be reclaimed)
        running_expired = Job(
            queue_name="default",
            payload={"state": "running_expired"},
            status="running",
            worker_id="dead-worker",
            attempt=1,
            max_attempts=3,
            run_at=datetime.now(timezone.utc),
            started_at=datetime.now(timezone.utc),
            lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=10),
        )
        job_queue.session.add(running_expired)
        await job_queue.session.flush()

        reclaimed_count = await job_queue.reclaim_stale_jobs("worker-2")

        assert reclaimed_count == 1

        # Verify only the expired running job was reclaimed
        reclaimed_job = await job_queue.get_job(running_expired.id)
        assert reclaimed_job.status == "pending"
        assert reclaimed_job.worker_id is None

    @pytest.mark.asyncio
    async def test_extend_lease(self, job_queue):
        """Test extending a job lease."""
        job = await create_test_job(job_queue, payload={"test": "extend"})
        claimed = await job_queue.claim_jobs("worker-1", limit=1)
        original_lease = claimed[0].lease_expires_at

        # Extend lease
        success = await job_queue.extend_lease(job.id, "worker-1", additional_seconds=60)

        assert success is True

        # Verify lease was extended
        job = await job_queue.get_job(job.id)
        assert job.lease_expires_at > original_lease

    @pytest.mark.asyncio
    async def test_extend_lease_wrong_worker_fails(self, job_queue):
        """Test that extending lease with wrong worker fails."""
        job = await create_test_job(job_queue, payload={"test": "extend_fail"})
        await job_queue.claim_jobs("worker-1", limit=1)

        # Try to extend with different worker
        success = await job_queue.extend_lease(job.id, "worker-2", additional_seconds=60)

        assert success is False

    @pytest.mark.asyncio
    async def test_extend_lease_completed_job_fails(self, job_queue):
        """Test that extending lease on completed job fails."""
        job = await create_test_job(job_queue, payload={"test": "extend_completed"})
        claimed = await job_queue.claim_jobs("worker-1", limit=1)
        await job_queue.complete_job(job.id, "worker-1")

        success = await job_queue.extend_lease(job.id, "worker-1", additional_seconds=60)

        assert success is False

    @pytest.mark.asyncio
    async def test_multiple_reclaims_tracked(self, job_queue):
        """Test that multiple reclaims are tracked correctly."""
        # Create multiple jobs with expired leases
        job_ids = []
        for i in range(3):
            job = await create_test_job(job_queue, payload={"index": i})
            claimed = await job_queue.claim_jobs("worker-1", limit=1)
            job_ids.append(claimed[0].id)

        # Expire all leases
        from app.models import Job
        from sqlalchemy import update
        expired_time = datetime.now(timezone.utc) - timedelta(seconds=10)
        for jid in job_ids:
            stmt = update(Job).where(Job.id == jid).values(lease_expires_at=expired_time)
            await job_queue.session.execute(stmt)
        await job_queue.session.commit()

        # Reclaim all
        reclaimed_count = await job_queue.reclaim_stale_jobs("worker-2")

        assert reclaimed_count == 3

        # Verify all are back to pending
        for jid in job_ids:
            job = await assert_job_status(job_queue, jid, "pending")
            assert job.worker_id is None