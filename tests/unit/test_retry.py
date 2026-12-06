import random

from relay.retry import ExponentialBackoff, FixedDelay


class UpperBoundRandom(random.Random):
    def uniform(self, a: float, b: float) -> float:
        return b


def test_fixed_delay_does_not_grow_between_attempts() -> None:
    policy = FixedDelay(2.5)
    assert policy.delay(1) == 2.5
    assert policy.delay(40) == 2.5


def test_exponential_backoff_stays_capped_for_very_large_attempts() -> None:
    policy = ExponentialBackoff(base=2.0, cap=5.0, rng=UpperBoundRandom())
    assert policy.delay(1) == 2.0
    assert policy.delay(2) == 4.0
    assert policy.delay(3) == 5.0
    assert policy.delay(10_000) == 5.0
