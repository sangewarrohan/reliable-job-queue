# Architectural Decisions — Reliable Job Queue with Dead-Letter Recovery

## 1. PostgreSQL-Backed Queue with `SELECT FOR UPDATE SKIP LOCKED`
- **Decision**: Use PostgreSQL as the sole datastore for the queue rather than introducing Redis, RabbitMQ, or Celery+Redis.
- **Rationale**: Keeps architecture simple, transactional, and robust. SQLite is used as a compatibility layer for local development and testing. `SELECT ... FOR UPDATE SKIP LOCKED` provides atomic, lock-free job claiming across multiple worker processes without race conditions.

## 2. Lease-Based Concurrency & Worker Dead Man's Switch
- **Decision**: Jobs assigned to workers have a visibility timeout (`lease_expires_at`). Workers must periodically extend their lease or finish the job.
- **Rationale**: If a worker crashes or loses network connectivity mid-job, its lease expires. The next worker polling or running a reclaim cycle automatically resets the stale job back to `pending` with an incremented attempt count and error message ("Lease expired - worker may have died").

## 3. Exponential Backoff with Jitter
- **Decision**: Failed jobs are retried with exponential backoff (`base * 2^(attempt-1)`) capped at `max_backoff_seconds`, combined with $\pm 25\%$ randomized jitter.
- **Rationale**: Jitter prevents the "thundering herd" problem where hundreds of failed jobs retry simultaneously and overwhelm downstream services.

## 4. Dead-Letter Queue & Replay Capability
- **Decision**: Jobs exceeding `max_attempts` are moved to a dedicated `dead_letters` table and removed from the active `jobs` table. Replaying a dead letter creates a brand-new job entry with a generated idempotency key prefix (`replay-...`).
- **Rationale**: Isolates poison pill jobs from blocking the active queue while preserving full payload, error history, and stack traces for debugging and manual/automated replay.

## 5. Idempotency & Deduplication
- **Decision**: Enforced at both database level (`idempotency_key` unique constraint) and handler level (`_idempotency_store` tracking unique operations).
- **Rationale**: Prevents duplicate job enqueuing and ensures at-least-once job execution semantics do not cause duplicate side effects in downstream systems.

## 6. Observability (Prometheus + Structured JSON Logging)
- **Decision**: Built-in Prometheus metrics (`/metrics`) tracking enqueued, completed, failed, dead-lettered, and reclaimed jobs alongside queue depths, processing durations, and attempt histograms. Structured JSON logging with correlation IDs (`job_id`, `worker_id`).
- **Rationale**: Provides deep production visibility and metrics scrape endpoints for Grafana/Prometheus dashboards.
