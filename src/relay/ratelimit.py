import time
from collections.abc import Awaitable, Callable
from typing import cast

from redis.asyncio import Redis
from redis.exceptions import NoScriptError

from relay.ports import RateDecision

# Redis Lua returns numeric replies as integers, so fractional values are strings.
TOKEN_BUCKET_SCRIPT = """
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local now = tonumber(ARGV[4])
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1]) or burst
local ts = tonumber(state[2]) or now
local elapsed = math.max(0, now - ts)
tokens = math.min(burst, tokens + rate * elapsed)
local allowed = 0
local retry_after = 0
if tokens >= cost then
    tokens = tokens - cost
    allowed = 1
else
    retry_after = (cost - tokens) / rate
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(math.max(ts, now)))
return {allowed, tostring(retry_after), tostring(tokens)}
"""


class TokenBucketLimiter:
    """An atomic Redis token bucket, using the supplied clock for refill times."""

    def __init__(
        self,
        redis: Redis,
        *,
        prefix: str = "relay",
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._redis = redis
        self._prefix = prefix
        self._clock = clock
        self._sha: str | None = None

    async def allow(self, key: str, *, rate: float, burst: int, cost: int = 1) -> RateDecision:
        if rate <= 0 or burst <= 0 or cost <= 0:
            raise ValueError("rate, burst and cost must be positive")
        if self._sha is None:
            self._sha = await self._redis.script_load(TOKEN_BUCKET_SCRIPT)
        args = (f"{self._prefix}:rate:{key}", str(rate), str(burst), str(cost), str(self._clock()))
        try:
            result = await cast(
                Awaitable[list[int | bytes | str]], self._redis.evalsha(self._sha, 1, *args)
            )
        except NoScriptError:
            self._sha = await self._redis.script_load(TOKEN_BUCKET_SCRIPT)
            result = await cast(
                Awaitable[list[int | bytes | str]], self._redis.evalsha(self._sha, 1, *args)
            )
        return RateDecision(
            allowed=bool(int(result[0])),
            retry_after=float(result[1]),
            remaining=float(result[2]),
        )
