import random
from typing import cast
from uuid import UUID

import httpx

from relay.api import create_app
from relay.broker import MemoryBroker
from relay.jobs import Job, Status
from relay.retry import ExponentialBackoff, FixedDelay
from relay.worker import Worker


async def test_posted_job_can_be_processed_and_read() -> None:
    broker = MemoryBroker()
    handled: list[str] = []

    async def handler(job: Job) -> None:
        handled.append(cast(str, job.payload["message"]))

    worker = Worker(broker, handler, consumer="worker")
    transport = httpx.ASGITransport(app=create_app(broker))
    async with httpx.AsyncClient(transport=transport, base_url="http://relay") as client:
        response = await client.post("/jobs", json={"payload": {"message": "hello"}})
        assert response.status_code == 202
        job_id = UUID(response.json()["id"])
        assert (await client.get(f"/jobs/{job_id}")).json()["status"] == "queued"
        assert await worker.run_one()
        assert (await client.get(f"/jobs/{job_id}")).json()["status"] == "succeeded"
    assert handled == ["hello"]


async def test_worker_parks_failure_then_retries_when_due() -> None:
    now = 100.0
    broker = MemoryBroker(clock=lambda: now)
    seen: list[int] = []

    async def handler(job: Job) -> None:
        seen.append(job.attempts)
        if job.attempts == 1:
            raise RuntimeError("temporary failure")

    job = Job(created_at=now, run_at=now)
    await broker.enqueue(job)
    worker = Worker(broker, handler, consumer="worker", retry_policies={"default": FixedDelay(3)})
    assert await worker.run_one()
    view = await broker.get(job.id)
    assert view is not None and view.status == Status.SCHEDULED
    now = 102.9
    assert await broker.promote_due() == 0
    assert not await worker.run_one()
    now = 103.0
    assert await broker.promote_due() == 1
    assert await worker.run_one()
    view = await broker.get(job.id)
    assert view is not None and view.status == Status.SUCCEEDED
    assert seen == [1, 2]


def test_full_jitter_ranges_expand_then_are_capped() -> None:
    policy = ExponentialBackoff(base=2, cap=5, rng=random.Random(42))
    assert policy.delay(1) == 1.2788535969157675
    assert policy.delay(2) == 0.10004302089066774
    assert policy.delay(3) == 1.3751465918455963
