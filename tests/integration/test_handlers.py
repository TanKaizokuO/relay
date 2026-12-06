from uuid import uuid4

import psycopg
import pytest
from conftest import Services
from psycopg import sql
from psycopg_pool import AsyncConnectionPool

from relay.handlers import effect_handler, ensure_effects_table
from relay.jobs import Job
from relay.store import PostgresStore

pytestmark = pytest.mark.integration


async def test_effect_is_committed_once(services: Services) -> None:
    schema = f"test_handlers_{uuid4().hex}"
    async with await psycopg.AsyncConnection.connect(
        services.postgres_dsn, autocommit=True
    ) as admin:
        await admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            async with AsyncConnectionPool(
                services.postgres_dsn,
                kwargs={"options": f"-c search_path={schema}"},
                open=False,
            ) as pool:
                store = PostgresStore(pool)
                await store.create_schema()
                await ensure_effects_table(pool)
                await ensure_effects_table(pool)
                job = Job()
                assert await store.execute_once(job, lambda: effect_handler(job)) is True
                assert await store.execute_once(job, lambda: effect_handler(job)) is False
                async with pool.connection() as connection:
                    cursor = await connection.execute("SELECT job_id FROM effects")
                    assert await cursor.fetchall() == [(job.id,)]
        finally:
            await admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
