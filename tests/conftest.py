import os
from dataclasses import dataclass

import pytest


@dataclass(frozen=True)
class Services:
    redis_url: str
    postgres_dsn: str


@pytest.fixture(scope="session")
def services() -> Services:
    redis_url = os.environ.get("RELAY_REDIS_URL")
    postgres_dsn = os.environ.get("RELAY_POSTGRES_DSN")
    if not (redis_url and postgres_dsn):
        pytest.skip("use bash tests/run-with-services.sh to start Redis and PostgreSQL")
    return Services(redis_url, postgres_dsn)
