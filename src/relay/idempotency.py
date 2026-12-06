from uuid import UUID

from redis.asyncio import Redis


class EnqueueDeduper:
    """Claim a client idempotency key for the lifetime of its Redis entry."""

    def __init__(self, redis: Redis, *, prefix: str = "relay", ttl_s: int = 86400) -> None:
        self._redis = redis
        self._prefix = prefix
        self._ttl_s = ttl_s

    async def claim(self, key: str, job_id: UUID) -> UUID:
        redis_key = f"{self._prefix}:idem:{key}"
        while True:
            if await self._redis.set(redis_key, str(job_id), nx=True, ex=self._ttl_s):
                return job_id
            winner = await self._redis.get(redis_key)
            if winner is not None:
                return UUID(winner.decode() if isinstance(winner, bytes) else winner)
            # The key expired between SET and GET; compete for a fresh claim.
