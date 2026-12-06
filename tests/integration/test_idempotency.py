import asyncio
from uuid import uuid4

import pytest
from conftest import Services
from redis.asyncio import Redis

from relay.idempotency import EnqueueDeduper


@pytest.mark.integration
async def test_concurrent_claims_return_one_winner_with_ttl(services: Services) -> None:
    prefix = f"test:{uuid4()}"
    key = f"{prefix}:idem:request"
    async with Redis.from_url(services.redis_url) as redis:
        try:
            deduper = EnqueueDeduper(redis, prefix=prefix, ttl_s=60)
            candidates = [uuid4() for _ in range(40)]
            winners = await asyncio.gather(*(deduper.claim("request", job) for job in candidates))
            assert len(set(winners)) == 1
            assert (
                sum(
                    candidate == winner
                    for candidate, winner in zip(candidates, winners, strict=True)
                )
                == 1
            )
            assert 0 < await redis.ttl(key) <= 60
            assert await deduper.claim("request", uuid4()) == winners[0]
        finally:
            await redis.delete(key)
