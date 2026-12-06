import asyncio
from uuid import uuid4

import pytest
from conftest import Services
from redis.asyncio import Redis

from relay.ratelimit import TokenBucketLimiter


@pytest.mark.integration
async def test_burst_refill_cost_and_isolation(services: Services) -> None:
    prefix = f"test:{uuid4()}"
    now = 1000.0
    async with Redis.from_url(services.redis_url) as redis:
        try:
            limiter = TokenBucketLimiter(redis, prefix=prefix, clock=lambda: now)
            first = await limiter.allow("a", rate=2, burst=3, cost=2)
            assert first.allowed
            assert first.remaining == pytest.approx(1)
            second = await limiter.allow("a", rate=2, burst=3)
            assert second.allowed
            assert second.remaining == pytest.approx(0)
            denied = await limiter.allow("a", rate=2, burst=3, cost=2)
            assert not denied.allowed
            assert denied.retry_after == pytest.approx(1)
            assert denied.remaining == pytest.approx(0)
            independent = await limiter.allow("b", rate=2, burst=3, cost=3)
            assert independent.allowed
            now += 0.25
            partial = await limiter.allow("a", rate=2, burst=3, cost=2)
            assert not partial.allowed
            assert partial.remaining == pytest.approx(0.5)
            assert partial.retry_after == pytest.approx(0.75)
            now += 0.75
            refilled = await limiter.allow("a", rate=2, burst=3, cost=2)
            assert refilled.allowed
            assert refilled.retry_after == 0
            assert refilled.remaining == pytest.approx(0)
            now += 10
            capped = await limiter.allow("a", rate=2, burst=3)
            assert capped.remaining == pytest.approx(2)
        finally:
            await redis.delete(f"{prefix}:rate:a", f"{prefix}:rate:b")


@pytest.mark.integration
async def test_concurrent_requests_do_not_over_admit(services: Services) -> None:
    prefix = f"test:{uuid4()}"
    async with Redis.from_url(services.redis_url) as redis:
        try:
            limiter = TokenBucketLimiter(redis, prefix=prefix, clock=lambda: 1000.0)
            decisions = await asyncio.gather(
                *(limiter.allow("shared", rate=1, burst=7) for _ in range(60))
            )
            assert sum(decision.allowed for decision in decisions) == 7
            assert all(
                decision.retry_after == pytest.approx(1)
                for decision in decisions
                if not decision.allowed
            )
        finally:
            await redis.delete(f"{prefix}:rate:shared")
