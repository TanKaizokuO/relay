import asyncio
from uuid import UUID, uuid4

import httpx
from fastapi import FastAPI

from relay.api import create_app
from relay.broker import MemoryBroker
from relay.jobs import Job, Priority, Status
from relay.memory import InMemoryDeduper, InMemoryLimiter, InMemoryStore, RecordingMetrics


def _client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://relay")


async def test_duplicate_key_returns_original_id_without_enqueuing_again() -> None:
    broker = MemoryBroker()
    metrics = RecordingMetrics()
    async with _client(create_app(broker, deduper=InMemoryDeduper(), metrics=metrics)) as client:
        first = await client.post(
            "/jobs", json={"idempotency_key": "same-key", "payload": {"message": "original"}}
        )
        duplicate = await client.post(
            "/jobs", json={"idempotency_key": "same-key", "payload": {"message": "replacement"}}
        )

    assert first.status_code == duplicate.status_code == 202
    job_id = first.json()["id"]
    assert first.json() == {"id": job_id, "duplicate": False}
    assert duplicate.json() == {"id": job_id, "duplicate": True}
    delivery = await broker.dequeue("default", "test")
    assert delivery is not None and delivery.job.id == UUID(job_id)
    assert delivery.job.payload == {"message": "original"}
    assert await broker.dequeue("default", "test") is None
    assert metrics.calls.count(("job_enqueued", "default")) == 1


async def test_rate_limit_is_scoped_by_queue_and_client_and_returns_retry_after() -> None:
    now = 100.0
    broker = MemoryBroker(clock=lambda: now)
    limiter = InMemoryLimiter(clock=lambda: now)
    async with _client(create_app(broker, limiter=limiter, rate=2.0, burst=1)) as client:
        alice = {"X-Client-Id": "alice"}
        mail = {"queue": "mail"}
        assert (await client.post("/jobs", json=mail, headers=alice)).status_code == 202
        now = 100.1
        denied = await client.post("/jobs", json=mail, headers=alice)
        assert denied.status_code == 429
        assert denied.headers["Retry-After"] == "1"
        assert await broker.depth("mail") == 1
        assert (await client.post("/jobs", json=mail)).status_code == 202
        assert (await client.post("/jobs", json=mail)).status_code == 429
        other_queue = await client.post("/jobs", json={"queue": "images"}, headers=alice)
        assert other_queue.status_code == 202
        now = 100.5
        assert (await client.post("/jobs", json=mail, headers=alice)).status_code == 202


async def test_dlq_replay_is_a_fresh_job_and_only_one_request_can_replay() -> None:
    broker = MemoryBroker(clock=lambda: 100.0)
    store = InMemoryStore()
    job = Job(
        queue="billing",
        priority=Priority.HIGH,
        payload={"invoice": 123},
        attempts=3,
        max_attempts=3,
        created_at=1.0,
        run_at=4.0,
    )
    await store.add(job, "invoice unavailable")
    async with _client(create_app(broker, dead_letters=store)) as client:
        before = await client.get("/dlq")
        assert before.status_code == 200
        listing = before.json()
        assert len(listing) == 1
        assert listing[0]["id"] == str(job.id)
        assert listing[0]["error"] == "invoice unavailable"
        assert listing[0]["failed_at"] is not None
        assert listing[0]["replayed_at"] is None
        assert (await client.post(f"/dlq/{uuid4()}/replay")).status_code == 404

        path = f"/dlq/{job.id}/replay"
        results = await asyncio.gather(client.post(path), client.post(path))
        replay, conflict = sorted(results, key=lambda response: response.status_code)
        assert replay.status_code == 202
        assert conflict.status_code == 409
        listing = (await client.get("/dlq")).json()
        assert listing[0]["replayed_at"] is not None

    replayed_id = UUID(replay.json()["id"])
    assert replayed_id != job.id
    assert await broker.depth("billing") == 1
    view = await broker.get(replayed_id)
    assert view is not None and view.status is Status.QUEUED
    assert view.job.attempts == 0
    assert view.job.created_at == view.job.run_at == 100.0
    assert view.job.max_attempts == 3
    assert view.job.priority is Priority.HIGH
    assert view.job.payload == {"invoice": 123}


async def test_delayed_job_uses_broker_time_and_reports_scheduled_status() -> None:
    broker = MemoryBroker(clock=lambda: 100.0)
    async with _client(create_app(broker)) as client:
        response = await client.post("/jobs", json={"delay_s": 5.5})
        assert response.status_code == 202
        job_id = response.json()["id"]
        status = await client.get(f"/jobs/{job_id}")
        assert status.status_code == 200
        assert status.json() == {
            "id": job_id,
            "status": "scheduled",
            "attempts": 0,
            "error": None,
            "created_at": 100.0,
            "completed_at": None,
        }
        assert (await client.get(f"/jobs/{uuid4()}")).status_code == 404

    view = await broker.get(UUID(job_id))
    assert view is not None and view.job.run_at == 105.5


async def test_health_is_available_without_optional_integrations() -> None:
    async with _client(create_app(MemoryBroker())) as client:
        health = await client.get("/healthz")
        assert health.status_code == 200
        assert health.json() == {"ok": True}
        assert (await client.get("/dlq")).status_code == 404
        assert (await client.post(f"/dlq/{uuid4()}/replay")).status_code == 404
        assert (await client.get("/metrics")).status_code == 404


async def test_metrics_are_served_as_prometheus_text() -> None:
    sample = 'relay_jobs_enqueued_total{queue="default"} 1\n'
    metrics = RecordingMetrics(rendered=sample.encode())
    async with _client(create_app(MemoryBroker(), metrics=metrics)) as client:
        response = await client.get("/metrics")
        assert response.status_code == 200
        assert response.headers["Content-Type"].startswith("text/plain;")
        assert response.text == sample
