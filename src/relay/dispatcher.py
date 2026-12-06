import asyncio
from heapq import heappop, heappush
from itertools import count

from relay.jobs import Delivery, Priority
from relay.worker import Worker

_RANK = {Priority.HIGH: 0, Priority.NORMAL: 1, Priority.LOW: 2}


class PriorityDispatcher:
    """Bound local reservations and execute their highest-priority jobs first."""

    def __init__(self, worker: Worker, *, concurrency: int = 8, prefetch: int = 32) -> None:
        if concurrency < 1 or prefetch < 1:
            raise ValueError("concurrency and prefetch must be positive")
        self.worker = worker
        self.concurrency = concurrency
        self.prefetch = prefetch

    async def run(self, stop: asyncio.Event) -> None:
        heap: list[tuple[int, float, int, Delivery]] = []
        sequence = count()
        running: set[asyncio.Task[None]] = set()

        async def wait_for_stop() -> None:
            await stop.wait()

        stopped = asyncio.create_task(wait_for_stop())
        try:
            while not stop.is_set():
                # Nonblocking reads let the heap order a complete prefetch batch.
                while len(heap) < self.prefetch and not stop.is_set():
                    delivery = await self.worker.broker.dequeue(
                        self.worker.queue, self.worker.consumer
                    )
                    if delivery is None:
                        break
                    heappush(
                        heap,
                        (
                            _RANK[delivery.job.priority],
                            delivery.job.run_at,
                            next(sequence),
                            delivery,
                        ),
                    )

                while heap and len(running) < self.concurrency and not stop.is_set():
                    _, _, _, delivery = heappop(heap)
                    running.add(asyncio.create_task(self.worker.process(delivery)))

                if stop.is_set():
                    break
                # Poll for new work while handlers run or the queue is empty.
                done, _ = await asyncio.wait(
                    {*running, stopped}, timeout=0.1, return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    if task is not stopped:
                        running.remove(task)
                        task.result()
        finally:
            stopped.cancel()
            await asyncio.gather(stopped, return_exceptions=True)
            try:
                for _, _, _, delivery in heap:
                    await self.worker.broker.release(delivery)
            finally:
                if running:
                    await asyncio.gather(*running)
