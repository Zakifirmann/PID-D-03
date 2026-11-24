"""Shared startup retry helper for bridge and raw consumer services."""

from __future__ import annotations

import time
from typing import Callable, TypeVar

T = TypeVar("T")


def retry_with_backoff(label: str, connect_fn: Callable[[], T]) -> T:
    """Execute connect_fn with bounded exponential backoff until it succeeds."""
    delay = 1.0
    while True:
        try:
            return connect_fn()
        except Exception as exc:
            print(f"Waiting for {label} ({exc})", flush=True)
            time.sleep(delay)
            delay = min(delay * 2.0, 5.0)
