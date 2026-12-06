from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import httpx
import psycopg
import pytest
import pytest_asyncio
from conftest import Services
from psycopg import sql
from psycopg_pool import AsyncConnectionPool
from redis.asyncio import Redis

from relay.api import create_app
from relay.idempotency import EnqueueDeduper
from relay.jobs import Job
from relay.ratelimit import TokenBucketLimiter
from relay.redis_broker import RedisStreamsBroker
from relay.store import PostgresStore
from relay.worker import Worker

pytestmark = pytest.mark.integration


@pytest_asyncio.fixture
async def api_services(
    services: Services,
) -> AsyncIterator[tuple[httpx.AsyncClient, RedisStreamsBroker, PostgresStore]]:
    prefix = f"test_api:{uuid4().hex}"
    schema = f"test_api_{uuid4().hex}"
    async with await psycopg.AsyncConnection.connect(
        services.postgres_dsn, autocommit=True
    ) as admin:
        await admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            async with Redis.from_url(services.redis_url) as redis:
                try:
                    async with AsyncConnectionPool(
                        services.postgres_dsn,
                        kwargs={"options": f"-c search_path={schema}"},
                        min_size=1,
                        max_size=4,
                        open=False,
                    ) as pool:
                        store = PostgresStore(pool)
                        await store.create_schema()
                        broker = RedisStreamsBroker(redis, prefix=prefix)
                        app = create_app(
                            broker,
                            deduper=EnqueueDeduper(redis, prefix=prefix),
                            limiter=TokenBucketLimiter(redis, prefix=prefix),
                            rate=0.01,
                            burst=10,
                            dead_letters=store,
                        )
                        async with httpx.AsyncClient(
                            transport=httpx.ASGITransport(app=app), base_url="http://relay"
                        ) as client:
                            yield client, broker, store
                finally:
                    async for key in redis.scan_iter(match=f"{prefix}:*"):
                        await redis.delete(key)
        finally:
            await admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


async def test_idempotency_and_priority_order(
    api_services: tuple[httpx.AsyncClient, RedisStreamsBroker, PostgresStore],
) -> None:
    client, broker, _ = api_services
    low = await client.post("/jobs", json={"priority": "low", "idempotency_key": "same-request"})
    duplicate = await client.post(
        "/jobs", json={"priority": "low", "idempotency_key": "same-request"}
    )
    high = await client.post("/jobs", json={"priority": "high"})
    normal = await client.post("/jobs", json={"priority": "normal"})
    assert all(response.status_code == 202 for response in (low, duplicate, high, normal))
    assert low.json()["duplicate"] is False
    assert duplicate.json() == {"id": low.json()["id"], "duplicate": True}
    assert await broker.depth("default") == 3

    seen: list[UUID] = []

    async def record(job: Job) -> None:
        seen.append(job.id)

    worker = Worker(broker, record, consumer="priority-test")
    for _ in range(3):
        assert await worker.run_one()
    assert not await worker.run_one()
    assert seen == [UUID(high.json()["id"]), UUID(normal.json()["id"]), UUID(low.json()["id"])]
    assert (await client.get(f"/jobs/{low.json()['id']}")).json()["status"] == "succeeded"


async def test_dead_letter_list_and_replay(
    api_services: tuple[httpx.AsyncClient, RedisStreamsBroker, PostgresStore],
) -> None:
    client, broker, store = api_services
    response = await client.post("/jobs", json={"payload": {"value": 1}, "max_attempts": 1})
    assert response.status_code == 202
    job_id = response.json()["id"]

    async def fail(job: Job) -> None:
        raise ValueError("poison job")

    worker = Worker(broker, fail, consumer="dlq-test", dead_letters=store)
    assert await worker.run_one()
    assert (await client.get(f"/jobs/{job_id}")).json()["status"] == "dead"
    letters = await client.get("/dlq")
    assert letters.status_code == 200
    assert [(item["id"], item["error"], item["replayed_at"]) for item in letters.json()] == [
        (job_id, "poison job", None)
    ]
    replay = await client.post(f"/dlq/{job_id}/replay")
    assert replay.status_code == 202
    replay_id = UUID(replay.json()["id"])
    assert str(replay_id) != job_id
    view = await broker.get(replay_id)
    assert view is not None
    assert view.job.payload == {"value": 1}
    assert view.job.attempts == 0
    assert (await client.get(f"/jobs/{replay_id}")).json()["status"] == "queued"
    assert (await client.post(f"/dlq/{job_id}/replay")).status_code == 409
    assert (await client.get("/dlq")).json()[0]["replayed_at"] is not None
    assert (await client.post(f"/dlq/{uuid4()}/replay")).status_code == 404


async def test_rate_limit_returns_retry_after(
    api_services: tuple[httpx.AsyncClient, RedisStreamsBroker, PostgresStore],
) -> None:
    client, _, _ = api_services

    async def enqueue(client_id: str) -> httpx.Response:
        return await client.post("/jobs", json={}, headers={"X-Client-Id": client_id})

    for _ in range(10):
        assert (await enqueue("limited")).status_code == 202
    response = await enqueue("limited")
    assert response.status_code == 429
    assert int(response.headers["Retry-After"]) > 0
    assert (await enqueue("other")).status_code == 202
