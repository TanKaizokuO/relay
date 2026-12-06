import socket

import pytest

from relay.config import Settings


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "RELAY_REDIS_URL",
        "RELAY_POSTGRES_DSN",
        "RELAY_QUEUE",
        "RELAY_CONSUMER",
        "RELAY_VISIBILITY_MS",
        "RELAY_METRICS_PORT",
    ):
        monkeypatch.delenv(name, raising=False)


def test_defaults(clean_env: None) -> None:
    assert Settings.from_env() == Settings(
        redis_url="redis://localhost:6379/0",
        postgres_dsn="postgresql://relay@localhost:5432/relay",
        queue="default",
        consumer=socket.gethostname(),
        visibility_ms=30000,
        metrics_port=9100,
    )


def test_environment_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    values = {
        "RELAY_REDIS_URL": "redis://redis:6379/1",
        "RELAY_POSTGRES_DSN": "postgresql://db/app",
        "RELAY_QUEUE": "urgent",
        "RELAY_CONSUMER": "worker-a",
        "RELAY_VISIBILITY_MS": "1500",
        "RELAY_METRICS_PORT": "9200",
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    assert Settings.from_env() == Settings(
        redis_url="redis://redis:6379/1",
        postgres_dsn="postgresql://db/app",
        queue="urgent",
        consumer="worker-a",
        visibility_ms=1500,
        metrics_port=9200,
    )
