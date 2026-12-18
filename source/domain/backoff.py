"""Exponential backoff with jitter: how long to wait before trying again.

Used wherever the client retries something that failed and must not insist:
the delivery of a message (``DeliveryService``) and the renewal of the
presence (``DirectoryClient``).

The wait after the n-th failure in a row is drawn uniformly from ``[c/2, c]``
("equal jitter"), with the ceiling ``c = min(cap, base * 2^(n-1))``:

* the ceiling doubles with each failure, so a problem that lasts costs fewer
  and fewer attempts, and stops at ``cap``;
* the random half spreads clients that failed together, so they do not all
  retry at the same instant when a node comes back;
* the fixed half keeps the waits growing.

Pure standard library: the random source is passed in.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from source.domain.canonical import is_int

if TYPE_CHECKING:
    from random import Random

__all__ = ["Backoff"]


@dataclass(frozen=True)
class Backoff:
    """The waits between attempts. Immutable, validated on creation.

    Attributes:
        base_ms: ceiling of the wait after the first failure.
        cap_ms: the ceiling never grows beyond this.
    """

    base_ms: int
    cap_ms: int

    def __post_init__(self) -> None:
        for name in ("base_ms", "cap_ms"):
            value = getattr(self, name)
            if not is_int(value) or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if self.cap_ms < self.base_ms:
            raise ValueError("cap_ms must be >= base_ms")

    def ceiling_ms(self, failures: int) -> int:
        """The longest wait after ``failures`` (>= 1) failures in a row."""
        if not is_int(failures) or failures < 1:
            raise ValueError("failures must be an integer >= 1")
        # Cap the exponent first: shifting by a huge n builds a huge integer.
        doublings = min(failures - 1, self.cap_ms.bit_length())
        return min(self.cap_ms, self.base_ms << doublings)

    def wait_ms(self, failures: int, rng: Random) -> int:
        """A wait after ``failures`` failures in a row, drawn from ``[c/2, c]``."""
        ceiling = self.ceiling_ms(failures)
        return rng.randint(ceiling // 2, ceiling)
