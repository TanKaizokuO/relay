import asyncio

import pytest

from relay.broker import MemoryBroker
from relay.dispatcher import PriorityDispatcher
from relay.jobs import Delivery, Job, Priority
from relay.worker import Worker


class CountingBroker(MemoryBroker):
    def __init__(self) -> None:
        super().__init__(clock=lambda: 100.0)
        self.deliveries = 0
        self.prefetched = asyncio.Event()

    async def dequeue(self, queue: str, consumer: str, *, block_ms: int = 0) -> Delivery | None:
        delivery = await super().dequeue(queue, consumer, block_ms=block_ms)
        if delivery is not None:
            self.deliveries += 1
            if self.deliveries >= 5:
                self.prefetched.set()
        return delivery


async def test_dispatcher_orders_by_priority_run_at_and_fifo() -> None:
    broker = MemoryBroker(clock=lambda: 100.0)
    jobs = [
        Job(priority=Priority.LOW, created_at=0, run_at=0),
        Job(priority=Priority.NORMAL, created_at=0, run_at=2),
        Job(priority=Priority.HIGH, created_at=0, run_at=3),
        Job(priority=Priority.HIGH, created_at=0, run_at=1),
        Job(priority=Priority.HIGH, created_at=0, run_at=1),
        Job(priority=Priority.NORMAL, created_at=0, run_at=1),
    ]
    for job in jobs:
        await broker.enqueue(job)
    seen: list[Job] = []
    stop = asyncio.Event()

    async def handler(job: Job) -> None:
        seen.append(job)
        if len(seen) == len(jobs):
            stop.set()

    dispatcher = PriorityDispatcher(Worker(broker, handler, consumer="test"), concurrency=1)
    await asyncio.wait_for(dispatcher.run(stop), 2)
    assert [job.id for job in seen] == [jobs[i].id for i in (3, 4, 2, 5, 1, 0)]


async def test_concurrency_prefetch_bound_and_graceful_stop() -> None:
    broker = CountingBroker()
    jobs = [Job(created_at=0, run_at=0) for _ in range(10)]
    for job in jobs:
        await broker.enqueue(job)
    started = asyncio.Event()
    finish = asyncio.Event()
    stop = asyncio.Event()
    active = 0
    peak = 0
    processed: list[Job] = []

    async def handler(job: Job) -> None:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        processed.append(job)
        if active == 2:
            started.set()
        await finish.wait()
        active -= 1

    dispatcher = PriorityDispatcher(
        Worker(broker, handler, consumer="test"), concurrency=2, prefetch=3
    )
    task = asyncio.create_task(dispatcher.run(stop))
    try:
        await asyncio.wait_for(started.wait(), 2)
        await asyncio.wait_for(broker.prefetched.wait(), 2)
        assert broker.deliveries == 5
        assert peak == 2
        stop.set()
        finish.set()
        await asyncio.wait_for(task, 2)
        assert len(processed) == 2
        assert await broker.depth("default") == 8
        remaining = []
        while delivery := await broker.dequeue("default", "next"):
            remaining.append(delivery.job.id)
        assert set(remaining) == {job.id for job in jobs} - {job.id for job in processed}
    finally:
        finish.set()
        stop.set()
        if not task.done():
            await task


def test_dispatcher_rejects_nonpositive_limits() -> None:
    async def handler(job: Job) -> None:
        pass

    worker = Worker(MemoryBroker(), handler, consumer="test")
    with pytest.raises(ValueError):
        PriorityDispatcher(worker, concurrency=0)
    with pytest.raises(ValueError):
        PriorityDispatcher(worker, prefetch=0)
