from __future__ import annotations

import logging
import random
import time
from typing import Callable, TypeVar

logger = logging.getLogger(__name__)

T = TypeVar("T")


def retry_with_backoff(
    operation: Callable[[], T],
    max_retries: int = 4,
    base_delay: float = 0.5,
    max_delay: float = 8.0,
    retryable_exceptions: tuple[type[BaseException], ...] = (Exception,),
    sleep_fn: Callable[[float], None] = time.sleep,
    jitter: bool = True,
    label: str = "operation",
) -> T:
    """Run an operation with exponential backoff on transient failures."""
    attempt = 0
    while True:
        try:
            return operation()
        except retryable_exceptions as exc:
            if attempt >= max_retries:
                logger.error(
                    "%s failed permanently after %d retries: %s",
                    label,
                    max_retries,
                    exc,
                )
                raise
            delay = min(max_delay, base_delay * (2**attempt))
            if jitter:
                delay = delay * (0.8 + random.random() * 0.4)
            attempt += 1
            logger.warning(
                "%s failed (attempt %d/%d): %s — retrying in %.2fs",
                label,
                attempt,
                max_retries,
                exc,
                delay,
            )
            sleep_fn(delay)
