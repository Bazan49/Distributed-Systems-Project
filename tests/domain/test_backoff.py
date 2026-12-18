"""The waits between attempts: exponential, capped, with equal jitter."""

from __future__ import annotations

import random

import pytest

from source.domain.backoff import Backoff


def test_the_ceiling_doubles_after_each_failure_up_to_the_cap() -> None:
    backoff = Backoff(base_ms=1_000, cap_ms=8_000)
    assert [backoff.ceiling_ms(n) for n in range(1, 7)] == [
        1_000,
        2_000,
        4_000,
        8_000,
        8_000,
        8_000,
    ]


def test_a_huge_number_of_failures_builds_no_huge_integer() -> None:
    assert Backoff(base_ms=1_000, cap_ms=5_000).ceiling_ms(10**9) == 5_000


def test_every_wait_is_between_half_the_ceiling_and_the_ceiling() -> None:
    backoff = Backoff(base_ms=1_000, cap_ms=8_000)
    rng = random.Random(7)
    for failures in range(1, 8):
        ceiling = backoff.ceiling_ms(failures)
        waits = {backoff.wait_ms(failures, rng) for _ in range(200)}
        assert all(ceiling // 2 <= wait <= ceiling for wait in waits)
        assert len(waits) > 1  # spread out, not one fixed value


@pytest.mark.parametrize(
    ("base", "cap"),
    [(0, 1_000), (1_000, 0), (2_000, 1_000), (1.5, 1_000), (True, 1_000)],
)
def test_invalid_waits_are_rejected(base: object, cap: object) -> None:
    with pytest.raises(ValueError):
        Backoff(base_ms=base, cap_ms=cap)


@pytest.mark.parametrize("failures", [0, -1, 1.5])
def test_the_count_of_failures_starts_at_one(failures: object) -> None:
    with pytest.raises(ValueError):
        Backoff(base_ms=1_000, cap_ms=8_000).ceiling_ms(failures)
