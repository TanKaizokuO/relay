# Relay

A background-job service that never loses work: jobs survive worker crashes, retries don't cause duplicate effects, and every stage is measured.

> **Status:** in development (started 2 Oct 2026). The build plan is in [`PLAN.md`](PLAN.md).

## Features (planned)

- **At-least-once delivery** on Redis Streams, with a visibility timeout and a reaper that requeues jobs from dead workers
- **Idempotency** at two layers: enqueue dedup (`SET NX EX`) and execution dedup (a completion row written in the handler's transaction)
- **Dead-letter queue** in PostgreSQL, with a replay endpoint
- **Pluggable retry policies:** exponential backoff with jitter, fixed delay
- **Token-bucket rate limiting** per queue and per client (atomic Lua script)
- **Priority queues** plus delayed and cron scheduling
- **Observability:** Prometheus `/metrics` (depth, throughput, retry rate, p50/p95/p99) and a provisioned Grafana dashboard

## Stack

Python 3.11 · asyncio · FastAPI · Redis Streams · PostgreSQL · Docker Compose · Prometheus · Grafana · Locust · pytest · GitHub Actions

## Quick start

```bash
docker compose up   # coming in M0: API, workers, Redis, Postgres, Prometheus, Grafana
```

## Results

Numbers will be filled in once they're measured (Locust load test and chaos test).

| Metric | Value |
|---|---|
| Throughput (jobs/s) | not measured yet |
| p95 enqueue → complete | not measured yet |
| Jobs lost when workers are killed mid-run | not measured yet |
| Duplicate effects under chaos | not measured yet |
| Test coverage | not measured yet |
