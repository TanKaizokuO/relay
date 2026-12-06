import argparse
import asyncio
import signal
from collections.abc import Iterator, Sequence
from contextlib import contextmanager

import uvicorn
from prometheus_client import CollectorRegistry, start_http_server
from psycopg_pool import AsyncConnectionPool
from redis.asyncio import Redis

from relay.api import create_app
from relay.config import Settings
from relay.dispatcher import PriorityDispatcher
from relay.handlers import ensure_effects_table, get_handler
from relay.idempotency import EnqueueDeduper
from relay.metrics import Metrics
from relay.ratelimit import TokenBucketLimiter
from relay.reaper import Reaper
from relay.redis_broker import RedisStreamsBroker
from relay.scheduler import Scheduler
from relay.store import PostgresStore
from relay.worker import Handler, Worker


def _positive_int(value: str) -> int:
    try:
        number = int(value)
        if number > 0:
            return number
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("must be a positive integer")


def _handler(value: str) -> Handler:
    try:
        return get_handler(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="relay", description="Run Relay services")
    commands = parser.add_subparsers(dest="command", required=True)
    api = commands.add_parser("api", help="serve the HTTP API")
    api.add_argument("--host", default="127.0.0.1")
    api.add_argument("--port", type=_positive_int, default=8000)
    worker = commands.add_parser("worker", help="run a job worker")
    worker.add_argument("--queue", default=None)
    worker.add_argument("--handler", type=_handler, default=get_handler("noop"))
    worker.add_argument("--concurrency", type=_positive_int, default=8)
    worker.add_argument("--metrics-port", type=_positive_int, default=None)
    commands.add_parser("reaper", help="reclaim stale jobs")
    commands.add_parser("scheduler", help="promote scheduled jobs")
    return parser


class _Server(uvicorn.Server):
    @contextmanager
    def capture_signals(self) -> Iterator[None]:
        # The shared event owns signal handling for every runtime mode.
        yield


async def _serve(server: uvicorn.Server, stop: asyncio.Event) -> None:
    async def request_shutdown() -> None:
        await stop.wait()
        server.should_exit = True

    shutdown = asyncio.create_task(request_shutdown())
    try:
        await server.serve()
    finally:
        shutdown.cancel()
        await asyncio.gather(shutdown, return_exceptions=True)


async def run(args: argparse.Namespace, settings: Settings) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    redis = Redis.from_url(settings.redis_url)
    try:
        async with AsyncConnectionPool(settings.postgres_dsn, open=False) as pool:
            store = PostgresStore(pool)
            await store.create_schema()
            broker = RedisStreamsBroker(redis)
            deduper = EnqueueDeduper(redis)
            registry = CollectorRegistry()
            metrics = Metrics(registry=registry)
            if args.command == "api":
                app = create_app(
                    broker,
                    deduper=deduper,
                    limiter=TokenBucketLimiter(redis),
                    dead_letters=store,
                    metrics=metrics,
                )
                server = _Server(uvicorn.Config(app, host=args.host, port=args.port))
                await _serve(server, stop)
            elif args.command == "worker":
                await ensure_effects_table(pool)
                worker = Worker(
                    broker,
                    args.handler,
                    consumer=settings.consumer,
                    queue=args.queue or settings.queue,
                    completions=store,
                    dead_letters=store,
                    metrics=metrics,
                )
                http_server, thread = start_http_server(
                    args.metrics_port or settings.metrics_port, registry=registry
                )
                try:
                    await PriorityDispatcher(worker, concurrency=args.concurrency).run(stop)
                finally:
                    await asyncio.to_thread(http_server.shutdown)
                    http_server.server_close()
                    await asyncio.to_thread(thread.join)
            elif args.command == "reaper":
                reaper = Reaper(
                    broker,
                    [settings.queue],
                    min_idle_ms=settings.visibility_ms,
                    dead_letters=store,
                    metrics=metrics,
                )
                await reaper.run_forever(stop)
            else:
                await Scheduler(broker, deduper=deduper).run_forever(stop)
    finally:
        await redis.aclose()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    asyncio.run(run(args, Settings.from_env()))
