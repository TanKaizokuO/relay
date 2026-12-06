import time
from dataclasses import dataclass
from enum import StrEnum
from typing import cast
from uuid import UUID, uuid4

from pydantic import BaseModel, Field


class Priority(StrEnum):
    HIGH = "high"
    NORMAL = "normal"
    LOW = "low"


class Status(StrEnum):
    QUEUED = "queued"
    SCHEDULED = "scheduled"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    DEAD = "dead"


def _default_run_at(data: dict[str, object]) -> float:
    # Pydantic has already validated created_at when it calls this factory.
    return cast(float, data["created_at"])


class Job(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    queue: str = "default"
    priority: Priority = Priority.NORMAL
    payload: dict[str, object] = Field(default_factory=dict)
    idempotency_key: str | None = None
    attempts: int = 0
    max_attempts: int = 5
    created_at: float = Field(default_factory=time.time)
    run_at: float = Field(default_factory=_default_run_at)


class JobView(BaseModel):
    job: Job
    status: Status
    error: str | None = None
    updated_at: float
    completed_at: float | None = None


@dataclass(frozen=True)
class Delivery:
    job: Job
    receipt: str
    queue: str
    consumer: str
    delivered_at: float
