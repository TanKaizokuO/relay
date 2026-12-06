import os
import socket
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    redis_url: str = "redis://localhost:6379/0"
    postgres_dsn: str = "postgresql://relay@localhost:5432/relay"
    queue: str = "default"
    consumer: str = socket.gethostname()
    visibility_ms: int = 30000
    metrics_port: int = 9100

    @classmethod
    def from_env(cls) -> "Settings":
        defaults = cls()
        return cls(
            redis_url=os.getenv("RELAY_REDIS_URL", defaults.redis_url),
            postgres_dsn=os.getenv("RELAY_POSTGRES_DSN", defaults.postgres_dsn),
            queue=os.getenv("RELAY_QUEUE", defaults.queue),
            consumer=os.getenv("RELAY_CONSUMER", defaults.consumer),
            visibility_ms=int(os.getenv("RELAY_VISIBILITY_MS", str(defaults.visibility_ms))),
            metrics_port=int(os.getenv("RELAY_METRICS_PORT", str(defaults.metrics_port))),
        )
