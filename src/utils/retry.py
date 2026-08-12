"""
retry.py - Small dependency-free retry decorator with exponential backoff.

Used by the API extractor to satisfy the "API timeouts / connection failures"
edge case and the "retry mechanisms" functional requirement, without pulling
in a heavier library like tenacity for something this simple.
"""
from __future__ import annotations

import functools
import time
from typing import Callable, Tuple, Type, TypeVar

from src.utils.logging_config import get_logger

logger = get_logger(__name__)

F = TypeVar("F", bound=Callable)


def retry_with_backoff(
    exceptions: Tuple[Type[BaseException], ...],
    max_attempts: int = 3,
    base_delay_seconds: float = 1.0,
) -> Callable[[F], F]:
    """
    Retry a function on the given exception types, waiting
    base_delay_seconds * 2**attempt between tries. Re-raises the last
    exception once max_attempts is exhausted, so callers/Airflow can still
    see the failure and act on it (retry the task, alert, etc).
    """

    def decorator(func: F) -> F:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            attempt = 0
            while True:
                try:
                    return func(*args, **kwargs)
                except exceptions as exc:
                    attempt += 1
                    if attempt >= max_attempts:
                        logger.error(
                            "%s failed after %d attempts: %s",
                            func.__name__, attempt, exc,
                        )
                        raise
                    delay = base_delay_seconds * (2 ** (attempt - 1))
                    logger.warning(
                        "%s failed (attempt %d/%d): %s -- retrying in %.1fs",
                        func.__name__, attempt, max_attempts, exc, delay,
                    )
                    time.sleep(delay)
        return wrapper  # type: ignore[return-value]
    return decorator
