import math
import random
from abc import ABC, abstractmethod


class RetryPolicy(ABC):
    @abstractmethod
    def delay(self, attempt: int) -> float:
        """Return the delay in seconds after a 1-based attempt count."""
        ...


class FixedDelay(RetryPolicy):
    def __init__(self, seconds: float) -> None:
        self._seconds = seconds

    def delay(self, attempt: int) -> float:
        return self._seconds


class ExponentialBackoff(RetryPolicy):
    def __init__(
        self, base: float = 1.0, cap: float = 60.0, rng: random.Random | None = None
    ) -> None:
        self._base = base
        self._cap = cap
        self._rng = random.Random() if rng is None else rng

    def delay(self, attempt: int) -> float:
        try:
            ceiling = math.ldexp(self._base, attempt - 1)
        except OverflowError:
            ceiling = math.copysign(math.inf, self._base)
        return self._rng.uniform(0.0, min(self._cap, ceiling))
