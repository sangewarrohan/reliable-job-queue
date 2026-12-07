"""Tests for dead letter functionality."""

import pytest
from datetime import datetime, timezone
from tests.conftest import create_test_job, assert_job_status


class TestDeadLetter:
    """Tests for dead letter listing and replay."""

    @pytest.mark.asyncio
    async def test_list_dead_letters_empty(self, job_queue):
        """Test listing dead letters when empty."""
        dead_letters = await job_queue.list_dead_letters()
        assert dead_letters == []

    @pytest.mark.asyncio
    async def test_list_dead_letters(self, job_queue):
        """Test listing dead letters after failures."""
        # Create and fail a job multiple times to reach dead letter
        job = await create_test_job(job_queue, max_attempts=2, payload={"test": "dead_letter"})

        claimed1 = await job_queue.claim_jobs("worker-1", limit=1)
        await job_queue.fail_job(job.id, "worker-1", "Error 1")

        claimed2 = await job_queue.claim_jobs("worker-1", limit=1)
        await job_queue.fail_job(job.id, "worker-1", "Error 2")

        dead_letters = await job_queue.list_dead_letters()

        assert len(dead_letters) == 1
        dl = dead_letters[0]
        assert dl.job_id == job.id
        assert dl.queue_name == "default"
        assert dl.payload == {"test": "dead_letter"}
        assert dl.attempt == 2
        assert dl.max_attempts == 2
        assert dl.last_error == "Error 2"
        assert dl.worker_id == "worker-1"
        assert dl.failed_at is not None

    @pytest.mark.asyncio
    async def test_list_dead_letters_pagination(self, job_queue):
        """Test pagination of dead letters."""
        # Create multiple dead letters
        for i in range(5):
            job = await create_test_job(job_queue, max_attempts=1, payload={"index": i})
            claimed = await job_queue.claim_jobs("worker-1", limit=1)
            await job_queue.fail_job(job.id, "worker-1", f"Error {i}")

        # Test limit
        page1 = await job_queue.list_dead_letters(limit=2, offset=0)
        assert len(page1) == 2

        page2 = await job_queue.list_dead_letters(limit=2, offset=2)
        assert len(page2) == 2

        page3 = await job_queue.list_dead_letters(limit=2, offset=4)
        assert len(page3) == 1

    @pytest.mark.asyncio
    async def test_list_dead_letters_queue_filter(self, job_queue):
        """Test filtering dead letters by queue."""
        await create_test_job(job_queue, max_attempts=1, queue_name="default", payload={"q": "default"})
        await create_test_job(job_queue, max_attempts=1, queue_name="emails", payload={"q": "emails"})

        # Fail both
        for queue in ["default", "emails"]:
            claimed = await job_queue.claim_jobs("worker-1", queue_name=queue, limit=1)
            await job_queue.fail_job(claimed[0].id, "worker-1", "Error")

        default_dls = await job_queue.list_dead_letters(queue_name="default")
        emails_dls = await job_queue.list_dead_letters(queue_name="emails")

        assert len(default_dls) == 1
        assert len(emails_dls) == 1
        assert default_dls[0].queue_name == "default"
        assert emails_dls[0].queue_name == "emails"

    @pytest.mark.asyncio
    async def test_replay_dead_letter(self, job_queue):
        """Test replaying a dead-lettered job."""
        # Create and fail job to dead letter
        job = await create_test_job(job_queue, max_attempts=1, payload={"original": "data"})
        claimed = await job_queue.claim_jobs("worker-1", limit=1)
        await job_queue.fail_job(job.id, "worker-1", "Permanent error")

        dead_letters = await job_queue.list_dead_letters()
        assert len(dead_letters) == 1
        dl_id = dead_letters[0].id
        original_job_id = job.id

        # Replay the dead letter
        new_job = await job_queue.replay_dead_letter(dl_id, "api-replay")

        assert new_job is not None
        # SQLite may reuse IDs after deletion, but the new job is distinct (attempt=0, new idempotency_key)
        assert new_job.id != original_job_id or new_job.attempt == 0  # New job or reset job
        assert new_job.status == "pending"
        assert new_job.attempt == 0
        assert new_job.payload == {"original": "data"}
        assert new_job.idempotency_key is not None
        assert new_job.idempotency_key.startswith("replay-")

        # Dead letter should be removed
        dead_letters = await job_queue.list_dead_letters()
        assert len(dead_letters) == 0

    @pytest.mark.asyncio
    async def test_replay_nonexistent_dead_letter(self, job_queue):
        """Test replaying a non-existent dead letter."""
        new_job = await job_queue.replay_dead_letter(99999, "api-replay")
        assert new_job is None

    @pytest.mark.asyncio
    async def test_replay_preserves_priority_and_max_attempts(self, job_queue):
        """Test that replay preserves priority and max_attempts."""
        job = await create_test_job(
            job_queue,
            max_attempts=1,
            priority=10,
            payload={"important": True}
        )
        claimed = await job_queue.claim_jobs("worker-1", limit=1)
        await job_queue.fail_job(job.id, "worker-1", "Error")

        dead_letters = await job_queue.list_dead_letters()
        dl_id = dead_letters[0].id

        new_job = await job_queue.replay_dead_letter(dl_id, "api-replay")

        assert new_job.priority == 10
        assert new_job.max_attempts == 1

    @pytest.mark.asyncio
    async def test_dead_letter_stores_original_job_id(self, job_queue):
        """Test that dead letter stores reference to original job."""
        job = await create_test_job(job_queue, max_attempts=1, payload={"test": "ref"})
        claimed = await job_queue.claim_jobs("worker-1", limit=1)
        await job_queue.fail_job(job.id, "worker-1", "Error")

        dead_letters = await job_queue.list_dead_letters()
        dl = dead_letters[0]

        assert dl.job_id == job.id
        assert dl.attempt == 1
        assert dl.max_attempts == 1