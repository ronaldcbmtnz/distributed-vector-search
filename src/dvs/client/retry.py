"""Retry and gateway failover policies of the HTTP clients.

``RetryPolicy``: bounded exponential backoff with full jitter for transient failures.
``FailoverPolicy``: how long a gateway that did not answer is skipped (its cooldown).
"""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Retry configuration. ``max_retries`` excludes the initial attempt."""

    max_retries: int = 3
    base_delay_s: float = 0.05
    max_delay_s: float = 1.0

    def __post_init__(self) -> None:
        if (
            isinstance(self.max_retries, bool)
            or not isinstance(self.max_retries, int)
            or self.max_retries < 0
        ):
            raise ValueError("max_retries must be non-negative")
        if (
            not math.isfinite(self.base_delay_s)
            or not math.isfinite(self.max_delay_s)
            or self.base_delay_s < 0
            or self.max_delay_s < 0
        ):
            raise ValueError("retry delays must be non-negative")
        if self.max_delay_s < self.base_delay_s:
            raise ValueError("max_delay_s must be greater than or equal to base_delay_s")

    def delay(self, retry_number: int, random_value: float) -> float:
        """Return full-jitter delay for a zero-based retry number."""
        if retry_number < 0:
            raise ValueError("retry_number must be non-negative")
        jitter = min(1.0, max(0.0, random_value))
        ceiling = min(self.max_delay_s, self.base_delay_s * (2**retry_number))
        return ceiling * jitter


@dataclass(frozen=True, slots=True)
class FailoverPolicy:
    """Cooldown of a gateway that did not answer (refused, cut or timed-out connection).

    The client skips a suspected gateway until its cooldown ends, then tries it again with a real
    request. The cooldown starts at ``base_cooldown_s`` and doubles with every further failure,
    up to ``max_cooldown_s``; any HTTP answer from the gateway clears the suspicion.
    """

    base_cooldown_s: float = 1.0
    max_cooldown_s: float = 10.0

    def __post_init__(self) -> None:
        if (
            not math.isfinite(self.base_cooldown_s)
            or not math.isfinite(self.max_cooldown_s)
            or self.base_cooldown_s < 0
            or self.max_cooldown_s < 0
        ):
            raise ValueError("cooldowns must be non-negative finite numbers")
        if self.max_cooldown_s < self.base_cooldown_s:
            raise ValueError("max_cooldown_s must be greater than or equal to base_cooldown_s")

    def cooldown(self, consecutive_failures: int) -> float:
        """Cooldown after ``consecutive_failures`` (1 or more) failures without an answer."""
        if consecutive_failures < 1:
            raise ValueError("consecutive_failures must be at least 1")
        doublings = min(consecutive_failures - 1, 60)  # past the cap anyway; avoids overflow
        return min(self.max_cooldown_s, self.base_cooldown_s * (2**doublings))
