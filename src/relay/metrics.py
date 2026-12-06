from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest


class Metrics:
    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry if registry is not None else CollectorRegistry()
        self._enqueued = Counter(
            "relay_jobs_enqueued_total", "Jobs enqueued", ["queue"], registry=self.registry
        )
        self._finished = Counter(
            "relay_jobs_finished_total",
            "Jobs finished",
            ["queue", "status"],
            registry=self.registry,
        )
        self._retries = Counter(
            "relay_job_retries_total", "Jobs retried", ["queue"], registry=self.registry
        )
        self._dead = Counter(
            "relay_dead_letters_total",
            "Jobs sent to dead letters",
            ["queue"],
            registry=self.registry,
        )
        self._depth = Gauge(
            "relay_queue_depth", "Ready jobs in the queue", ["queue"], registry=self.registry
        )
        self._latency = Histogram(
            "relay_job_latency_seconds",
            "Time from enqueue to completion",
            ["queue"],
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
            registry=self.registry,
        )

    def job_enqueued(self, queue: str) -> None:
        self._enqueued.labels(queue=queue).inc()

    def job_finished(self, queue: str, status: str, latency_s: float | None) -> None:
        self._finished.labels(queue=queue, status=status).inc()
        if latency_s is not None:
            self._latency.labels(queue=queue).observe(latency_s)

    def job_retried(self, queue: str) -> None:
        self._retries.labels(queue=queue).inc()

    def job_dead(self, queue: str) -> None:
        self._dead.labels(queue=queue).inc()

    def set_depth(self, queue: str, depth: int) -> None:
        self._depth.labels(queue=queue).set(depth)

    def render(self) -> bytes:
        return generate_latest(self.registry)
