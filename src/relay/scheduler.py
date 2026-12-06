import asyncio
import contextlib
from collections.abc import Callable
from dataclasses import dataclass

from croniter import croniter

from relay.broker import Broker
from relay.jobs import Job
from relay.ports import Deduper


@dataclass
class _CronEntry:
    name: str
    iterator: croniter
    make_job: Callable[[], Job]
    next_slot: float


class Scheduler:
    """Promote delayed jobs and enqueue cron slots after registration.

    Without a shared deduper, separate schedulers may enqueue the same slot. A
    deduper prevents duplicate claims, but claiming and enqueueing are not
    atomic: a crash between them can lose that slot. Deduper expiry also bounds
    how long claims protect against a late scheduler.
    """

    def __init__(self, broker: Broker, *, deduper: Deduper | None = None) -> None:
        self._broker = broker
        self._deduper = deduper
        self._entries: dict[str, _CronEntry] = {}
        self._tick_lock = asyncio.Lock()

    def add_cron(self, name: str, expr: str, make_job: Callable[[], Job]) -> None:
        if name in self._entries:
            raise ValueError(f"cron entry already exists: {name}")
        iterator = croniter(expr, self._broker.now())
        self._entries[name] = _CronEntry(name, iterator, make_job, iterator.get_next(float))

    async def tick(self) -> None:
        async with self._tick_lock:
            await self._broker.promote_due()
            now = self._broker.now()
            for entry in self._entries.values():
                while entry.next_slot <= now:
                    job = entry.make_job()
                    if (
                        self._deduper is None
                        or await self._deduper.claim(
                            f"cron:{entry.name}:{int(entry.next_slot)}", job.id
                        )
                        == job.id
                    ):
                        await self._broker.enqueue(job)
                    entry.next_slot = entry.iterator.get_next(float)

    async def run_forever(self, stop: asyncio.Event, tick_s: float = 0.5) -> None:
        while not stop.is_set():
            await self.tick()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=tick_s)
