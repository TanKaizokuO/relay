"""Locust scenario: enqueue jobs through POST /jobs with a mix of priorities.

Configuration comes from environment variables so the same file serves smoke runs and
ramp-to-failure runs:

    RELAY_BENCH_RATE      enqueues per second per simulated user (default 5)
    RELAY_BENCH_HIGH      weight of high-priority jobs (default 1)
    RELAY_BENCH_NORMAL    weight of normal-priority jobs (default 3)
    RELAY_BENCH_LOW       weight of low-priority jobs (default 6)
    RELAY_BENCH_QUEUE     queue name to enqueue into (default "default")
"""

import os
import uuid

from locust import HttpUser, constant_throughput, task

RATE = float(os.getenv("RELAY_BENCH_RATE", "5"))
QUEUE = os.getenv("RELAY_BENCH_QUEUE", "default")
WEIGHTS = {
    "high": int(os.getenv("RELAY_BENCH_HIGH", "1")),
    "normal": int(os.getenv("RELAY_BENCH_NORMAL", "3")),
    "low": int(os.getenv("RELAY_BENCH_LOW", "6")),
}


class Enqueuer(HttpUser):
    wait_time = constant_throughput(RATE)

    def on_start(self) -> None:
        # The API rate-limits per queue and X-Client-Id, so each user gets its own bucket.
        self.client_id = f"locust-{uuid.uuid4().hex}"

    def enqueue(self, priority: str) -> None:
        self.client.post(
            "/jobs",
            json={"queue": QUEUE, "priority": priority, "payload": {"bench": True}},
            headers={"X-Client-Id": self.client_id},
            name=f"POST /jobs ({priority})",
        )

    @task(WEIGHTS["high"])
    def enqueue_high(self) -> None:
        self.enqueue("high")

    @task(WEIGHTS["normal"])
    def enqueue_normal(self) -> None:
        self.enqueue("normal")

    @task(WEIGHTS["low"])
    def enqueue_low(self) -> None:
        self.enqueue("low")
