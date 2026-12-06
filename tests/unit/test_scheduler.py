import asyncio

from relay.broker import MemoryBroker
from relay.jobs import Job, Status
from relay.memory import InMemoryDeduper
from relay.scheduler import Scheduler


class Clock:
    def __init__(self, now: float = 0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


async def test_cron_fires_each_elapsed_slot_once_for_multiple_entries() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    scheduler = Scheduler(broker)
    scheduler.add_cron("minute", "* * * * *", lambda: Job(created_at=clock()))
    scheduler.add_cron("two-minutes", "*/2 * * * *", lambda: Job(created_at=clock()))

    await scheduler.tick()
    assert await broker.depth("default") == 0
    clock.now = 120
    await scheduler.tick()
    assert await broker.depth("default") == 3
    await scheduler.tick()
    assert await broker.depth("default") == 3
    clock.now = 180
    await scheduler.tick()
    assert await broker.depth("default") == 4


async def test_tick_promotes_delayed_jobs_at_exact_due_time() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    scheduler = Scheduler(broker)
    job = Job(created_at=0, run_at=60)
    await broker.enqueue(job)
    clock.now = 59
    await scheduler.tick()
    view = await broker.get(job.id)
    assert view is not None and view.status == Status.SCHEDULED
    clock.now = 60
    await scheduler.tick()
    view = await broker.get(job.id)
    assert view is not None and view.status == Status.QUEUED
    assert await broker.dequeue("default", "worker") is not None


async def test_shared_deduper_claims_each_slot_once() -> None:
    clock = Clock()
    broker = MemoryBroker(clock)
    deduper = InMemoryDeduper()
    first = Scheduler(broker, deduper=deduper)
    second = Scheduler(broker, deduper=deduper)
    for scheduler in (first, second):
        scheduler.add_cron("report", "* * * * *", lambda: Job(created_at=clock()))
    clock.now = 120
    await asyncio.gather(first.tick(), second.tick())
    assert await broker.depth("default") == 2
    await asyncio.gather(first.tick(), second.tick())
    assert await broker.depth("default") == 2


async def test_scheduler_run_forever_stops_promptly() -> None:
    broker = MemoryBroker(Clock())
    scheduler = Scheduler(broker)
    stop = asyncio.Event()
    task = asyncio.create_task(scheduler.run_forever(stop, tick_s=3600))
    await asyncio.sleep(0)
    stop.set()
    await asyncio.wait_for(task, timeout=1)
