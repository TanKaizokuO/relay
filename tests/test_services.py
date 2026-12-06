import psycopg
import pytest
from conftest import Services
from redis.asyncio import Redis


@pytest.mark.integration
async def test_started_services_accept_connections(services: Services) -> None:
    async with Redis.from_url(services.redis_url) as redis:
        assert await redis.execute_command("PING") is True
    async with await psycopg.AsyncConnection.connect(services.postgres_dsn) as connection:
        cursor = await connection.execute("SELECT current_database()")
        assert await cursor.fetchone() == ("relay",)
