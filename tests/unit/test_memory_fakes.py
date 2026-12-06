import asyncio
from uuid import uuid4

import pytest

from relay.jobs import Job
from relay.memory import InMemoryDeduper, InMemoryLimiter, InMemoryStore, RecordingMetrics
from relay.ports import RateDecision


async def test_deduper_retains_first_job_per_key() -> None:
    deduper = InMemoryDeduper()
    first, second = uuid4(), uuid4()
    assert await deduper.claim("first", first) == first
    assert await deduper.claim("first", second) == first
    assert await deduper.claim("second", second) == second


async def test_only_one_concurrent_completion_runs_the_effect() -> None:
    store = InMemoryStore()
    job = Job()
    started = asyncio.Event()
    finish = asyncio.Event()
    effects: list[str] = []

    async def original_effect() -> None:
        started.set()
        await finish.wait()
        effects.append("original")

    async def duplicate_effect() -> None:
        effects.append("duplicate")

    async with asyncio.TaskGroup() as group:
        original = group.create_task(store.execute_once(job, original_effect))
        await started.wait()
        duplicate = group.create_task(store.execute_once(job, duplicate_effect))
        cancelled = group.create_task(store.execute_once(job, duplicate_effect))
        await asyncio.sleep(0)
        assert not duplicate.done()
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        finish.set()

    assert original.result() is True
    assert duplicate.result() is False
    assert effects == ["original"]


async def test_failed_completion_is_not_recorded() -> None:
    store = InMemoryStore()
    job = Job()
    effects: list[str] = []

    async def fail() -> None:
        raise RuntimeError("write failed")

    async def succeed() -> None:
        effects.append("recorded")

    with pytest.raises(RuntimeError, match="write failed"):
        await store.execute_once(job, fail)
    assert await store.execute_once(job, succeed)
    assert not await store.execute_once(job, succeed)
    assert effects == ["recorded"]


async def test_dead_letters_keep_first_failure_and_replay_once() -> None:
    now = 100.0
    store = InMemoryStore(clock=lambda: now)
    first = Job(created_at=now)
    latest = Job(created_at=now)
    assert await store.get(first.id) is None
    assert not await store.mark_replayed(first.id)
    await store.add(first, "first error")
    now = 101.0
    await store.add(first, "later error for same job")
    await store.add(latest, "latest error")

    (most_recent,) = await store.list(limit=1)
    assert most_recent.job.id == latest.id
    letter = await store.get(first.id)
    assert letter is not None
    assert (letter.error, letter.failed_at, letter.replayed_at) == ("first error", 100.0, None)
    now = 102.0
    assert await store.mark_replayed(first.id)
    now = 103.0
    assert not await store.mark_replayed(first.id)
    letter = await store.get(first.id)
    assert letter is not None and letter.replayed_at == 102.0


async def test_limiter_refills_fractionally_and_independently_per_key() -> None:
    now = 100.0
    limiter = InMemoryLimiter(clock=lambda: now)
    assert await limiter.allow("a", rate=2, burst=3, cost=2) == RateDecision(True, 0, 1)
    assert await limiter.allow("a", rate=2, burst=3, cost=3) == RateDecision(False, 1, 1)
    assert await limiter.allow("b", rate=2, burst=3, cost=3) == RateDecision(True, 0, 0)
    now = 100.25
    assert await limiter.allow("a", rate=2, burst=3, cost=2) == RateDecision(False, 0.25, 1.5)
    now = 100.5
    assert await limiter.allow("a", rate=2, burst=3, cost=2) == RateDecision(True, 0, 0)
    now = 110.0
    assert await limiter.allow("a", rate=2, burst=3) == RateDecision(True, 0, 2)


async def test_limiter_does_not_refill_twice_when_clock_moves_backward() -> None:
    now = 100.0
    limiter = InMemoryLimiter(clock=lambda: now)
    assert (await limiter.allow("a", rate=1, burst=1)).allowed
    now = 101.0
    assert (await limiter.allow("a", rate=1, burst=1)).allowed
    now = 100.0
    assert not (await limiter.allow("a", rate=1, burst=1)).allowed
    now = 101.0
    assert not (await limiter.allow("a", rate=1, burst=1)).allowed


def test_recording_metrics_exposes_order_and_arguments() -> None:
    metrics = RecordingMetrics(rendered=b"metrics output")
    metrics.job_enqueued("default")
    metrics.set_depth("default", 3)
    metrics.job_retried("default")
    metrics.job_dead("default")
    metrics.job_finished("default", "dead", 0.5)
    assert metrics.render() == b"metrics output"
    assert metrics.calls == [
        ("job_enqueued", "default"),
        ("set_depth", "default", 3),
        ("job_retried", "default"),
        ("job_dead", "default"),
        ("job_finished", "default", "dead", 0.5),
        ("render",),
    ]
