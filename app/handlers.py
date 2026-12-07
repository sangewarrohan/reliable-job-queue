"""Job handlers with idempotency support."""

import asyncio
import hashlib
import json
import random
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Optional, Set
from uuid import uuid4

from app.logging import get_logger


logger = get_logger(__name__)

# Registry of job handlers
_handlers: Dict[str, Callable] = {}

# In-memory idempotency store (in production, use Redis or database)
_idempotency_store: Set[str] = set()


def register_handler(job_type: str, handler: Callable) -> None:
    """Register a handler for a job type."""
    _handlers[job_type] = handler
    logger.info("handler_registered", extra={"job_type": job_type})


def get_handler(job_type: str) -> Callable:
    """Get handler for a job type, default to 'default'."""
    return _handlers.get(job_type, _handlers.get("default"))


async def default_handler(payload: Dict[str, Any], idempotency_key: Optional[str] = None) -> None:
    """Default handler that simulates work."""
    # Simulate work with random duration
    duration = random.uniform(0.1, 0.5)
    await asyncio.sleep(duration)

    # Simulate random failure (for demo/testing)
    if payload.get("fail_randomly", False):
        failure_rate = payload.get("failure_rate", 0.3)
        if random.random() < failure_rate:
            raise Exception(f"Simulated failure (rate: {failure_rate})")

    logger.info("default_handler_completed", extra={"duration": duration, "payload_keys": list(payload.keys())})


register_handler("default", default_handler)


async def idempotent_counter_handler(payload: Dict[str, Any], idempotency_key: Optional[str] = None) -> None:
    """
    Idempotent counter increment handler.

    This demonstrates how to make a job idempotent:
    1. Use an idempotency key to track if we've already processed this job
    2. Store the result externally (in production, use a database)
    3. Return the same result on retries without double-applying side effects
    """
    counter_name = payload.get("counter", "default")
    increment = payload.get("increment", 1)

    # Create a unique key for this specific operation
    if idempotency_key:
        operation_key = f"counter:{counter_name}:{idempotency_key}"
    else:
        # Fallback: use job payload hash (less reliable)
        payload_hash = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:16]
        operation_key = f"counter:{counter_name}:{payload_hash}"

    # Check if already processed
    if operation_key in _idempotency_store:
        logger.info("idempotent_skip", extra={"operation_key": operation_key, "counter": counter_name})
        return

    # Simulate work
    await asyncio.sleep(random.uniform(0.05, 0.2))

    # Simulate random failure (for testing retries)
    if payload.get("fail_randomly", False):
        failure_rate = payload.get("failure_rate", 0.3)
        if random.random() < failure_rate:
            # Don't add to idempotency store on failure - allow retry
            raise Exception(f"Simulated failure (rate: {failure_rate})")

    # Record successful completion
    _idempotency_store.add(operation_key)

    logger.info(
        "idempotent_counter_incremented",
        extra={
            "operation_key": operation_key,
            "counter": counter_name,
            "increment": increment,
            "total_operations": len(_idempotency_store),
        }
    )


register_handler("idempotent_counter", idempotent_counter_handler)


async def idempotent_webhook_handler(payload: Dict[str, Any], idempotency_key: Optional[str] = None) -> None:
    """
    Idempotent webhook delivery handler.

    Simulates delivering a webhook with idempotency:
    - Uses idempotency key to prevent duplicate deliveries
    - On retry, returns the same response without calling the external service again
    """
    url = payload.get("url", "https://example.com/webhook")
    event_type = payload.get("event_type", "unknown")

    if not idempotency_key:
        raise ValueError("idempotency_key required for webhook delivery")

    operation_key = f"webhook:{url}:{idempotency_key}"

    # Check if already delivered
    if operation_key in _idempotency_store:
        logger.info("webhook_idempotent_skip", extra={"operation_key": operation_key, "url": url})
        return

    # Simulate HTTP call
    await asyncio.sleep(random.uniform(0.1, 0.3))

    # Simulate random failure
    if payload.get("fail_randomly", False):
        failure_rate = payload.get("failure_rate", 0.2)
        if random.random() < failure_rate:
            raise Exception(f"Webhook delivery failed (rate: {failure_rate})")

    # Record successful delivery
    _idempotency_store.add(operation_key)

    logger.info(
        "webhook_delivered",
        extra={
            "operation_key": operation_key,
            "url": url,
            "event_type": event_type,
        }
    )


register_handler("idempotent_webhook", idempotent_webhook_handler)


async def failing_handler(payload: Dict[str, Any], idempotency_key: Optional[str] = None) -> None:
    """Handler that always fails (for testing dead letters)."""
    await asyncio.sleep(0.1)
    raise Exception("This handler always fails")


register_handler("always_fail", failing_handler)


def clear_idempotency_store() -> None:
    """Clear the idempotency store (for testing)."""
    global _idempotency_store
    _idempotency_store = set()


def get_idempotency_store_size() -> int:
    """Get the size of the idempotency store."""
    return len(_idempotency_store)