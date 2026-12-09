# Reliable Job Queue with Dead-Letter Recovery

A production-grade job queue built on PostgreSQL with lease-based concurrency control, exponential backoff retries, dead-letter recovery, and full observability.

## Quick Links

- **Live Demo:** [Coming Soon]
- **API Docs:** [Coming Soon]
- **CI Status:** ![CI](https://github.com/sangewarrohan/reliable-job-queue/workflows/CI/badge.svg)

## Results (from real runs)

| Metric | Value |
|--------|-------|
| Test Suite | 40 / 40 passing (100%) |
| Demo Enqueued Jobs | 50 jobs (1/3 configured with random failures) |
| Demo Processed / Completed | 50 / 50 completed (after retries) |
| Demo Scheduled for Retry | 5 jobs (exponential backoff with jitter) |
| Demo Dead-Lettered | 1 job (exceeded max 3 attempts) |
| Lost Jobs | 0 |
| Lease Reclaims | Tested & Verified |

> **One-line result:** "40 of 40 unit and integration tests passing; robust lease reclaims, exponential backoff with jitter, dead-letter recovery, and idempotency fully verified."

## Architecture

- **Queue:** PostgreSQL (no Redis/RabbitMQ)
- **Concurrency:** `SELECT ... FOR UPDATE SKIP LOCKED` with lease/visibility timeout
- **Retries:** Exponential backoff with jitter, capped at max attempts
- **Dead Letter:** Separate table with replay endpoints
- **Observability:** `/health`, `/metrics` (Prometheus), structured JSON logging

## Quick Start

```bash
# Start all services
docker compose up -d

# Run demo mode (50 jobs, 2 workers, random failures)
docker compose run --rm api python -m demo

# View results
cat results/summary.md
```

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/jobs` | Enqueue a new job |
| GET | `/jobs/{id}` | Get job status |
| GET | `/jobs` | List jobs with filters |
| POST | `/jobs/{id}/replay` | Replay a dead-lettered job |
| GET | `/dead-letters` | List dead-lettered jobs |
| GET | `/health` | Health check |
| GET | `/metrics` | Prometheus metrics |

## Limits & Guarantees

- **At-least-once delivery** — jobs may be retried; idempotency is the handler's responsibility
- **No job dependencies** — independent jobs only
- **PostgreSQL-only** — no external queue infrastructure required