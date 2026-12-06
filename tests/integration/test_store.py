import asyncio
from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import psycopg
import pytest
import pytest_asyncio
from conftest import Services
from psycopg import AsyncConnection, sql
from psycopg_pool import AsyncConnectionPool

from relay.jobs import Job
from relay.store import PostgresStore, current_tx

pytestmark = pytest.mark.integration


@pytest_asyncio.fixture
async def store(
    services: Services,
) -> AsyncIterator[tuple[PostgresStore, AsyncConnectionPool[AsyncConnection[Any]]]]:
    schema = f"test_store_{uuid4().hex}"
    async with await psycopg.AsyncConnection.connect(
        services.postgres_dsn, autocommit=True
    ) as admin:
        await admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            async with AsyncConnectionPool(
                services.postgres_dsn,
                kwargs={"options": f"-c search_path={schema}"},
                min_size=1,
                max_size=4,
                open=False,
            ) as pool:
                instance = PostgresStore(pool)
                await instance.create_schema()
                await instance.create_schema()
                async with pool.connection() as connection:
                    await connection.execute(
                        "CREATE TABLE effects (job_id uuid NOT NULL, value text NOT NULL)"
                    )
                yield instance, pool
        finally:
            await admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


async def test_execute_once_commits_effect_and_skips_duplicate(
    store: tuple[PostgresStore, AsyncConnectionPool[AsyncConnection[Any]]],
) -> None:
    instance, pool = store
    job = Job()
    calls = 0

    async def effect() -> None:
        nonlocal calls
        calls += 1
        await current_tx().execute("INSERT INTO effects VALUES (%s, %s)", (job.id, "done"))

    assert await instance.execute_once(job, effect) is True
    assert await instance.execute_once(job, effect) is False
    assert calls == 1
    async with pool.connection() as connection:
        effects = await connection.execute("SELECT job_id, value FROM effects")
        assert await effects.fetchall() == [(job.id, "done")]
        completions = await connection.execute("SELECT job_id FROM completions")
        assert await completions.fetchall() == [(job.id,)]
    with pytest.raises(LookupError):
        current_tx()


async def test_effect_failure_rolls_back_and_allows_retry(
    store: tuple[PostgresStore, AsyncConnectionPool[AsyncConnection[Any]]],
) -> None:
    instance, pool = store
    job = Job()

    async def failing_effect() -> None:
        await current_tx().execute("INSERT INTO effects VALUES (%s, %s)", (job.id, "failed"))
        raise ValueError("effect failed")

    with pytest.raises(ValueError, match="effect failed"):
        await instance.execute_once(job, failing_effect)
    with pytest.raises(LookupError):
        current_tx()
    async with pool.connection() as connection:
        effects = await connection.execute("SELECT job_id FROM effects")
        assert await effects.fetchall() == []
        completions = await connection.execute("SELECT job_id FROM completions")
        assert await completions.fetchall() == []

    async def successful_effect() -> None:
        await current_tx().execute("INSERT INTO effects VALUES (%s, %s)", (job.id, "retry"))

    assert await instance.execute_once(job, successful_effect) is True
    async with pool.connection() as connection:
        effects = await connection.execute("SELECT job_id, value FROM effects")
        assert await effects.fetchall() == [(job.id, "retry")]


async def test_concurrent_duplicate_has_one_effect(
    store: tuple[PostgresStore, AsyncConnectionPool[AsyncConnection[Any]]],
) -> None:
    instance, pool = store
    job = Job()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def effect() -> None:
        entered.set()
        await release.wait()
        await current_tx().execute("INSERT INTO effects VALUES (%s, %s)", (job.id, "done"))

    first = asyncio.create_task(instance.execute_once(job, effect))
    await entered.wait()
    second = asyncio.create_task(instance.execute_once(job, effect))
    await asyncio.sleep(0)
    release.set()
    first_result, second_result = await asyncio.gather(first, second)
    assert first_result is True
    assert second_result is False
    async with pool.connection() as connection:
        effects = await connection.execute("SELECT job_id, value FROM effects")
        assert await effects.fetchall() == [(job.id, "done")]


async def test_dead_letters_and_replay(
    store: tuple[PostgresStore, AsyncConnectionPool[AsyncConnection[Any]]],
) -> None:
    instance, _ = store
    job = Job(payload={"key": "value"})
    unknown = uuid4()
    assert await instance.get(unknown) is None
    assert await instance.mark_replayed(unknown) is False
    assert await instance.list() == []

    await instance.add(job, "failed")
    letter = await instance.get(job.id)
    assert letter is not None
    assert letter.job == job
    assert letter.error == "failed"
    assert letter.failed_at > 0
    assert letter.replayed_at is None
    assert await instance.list() == [letter]
    assert await instance.list(limit=0) == []
    assert await instance.mark_replayed(job.id) is True
    assert await instance.mark_replayed(job.id) is False
    replayed = await instance.get(job.id)
    assert replayed is not None
    assert replayed.replayed_at is not None
    assert replayed.replayed_at >= replayed.failed_at
    assert await instance.list() == [replayed]
