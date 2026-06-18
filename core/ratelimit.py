"""Async token-bucket rate limiter.

Each API gets its own ``RateLimiter(rate, per_seconds)`` instance.
``await limiter.acquire()`` blocks until a token is available, then
consumes it.  Safe under concurrent asyncio tasks: the ``asyncio.Lock``
serialises callers, and the pre-advance trick (``_last = now + wait``)
ensures every waiting task sees zero elapsed time when it next picks up
the lock, forcing each to sleep its full slot.
"""
from __future__ import annotations

import asyncio


class RateLimiter:
    """Token-bucket rate limiter for a single API endpoint/key pair.

    Args:
        rate:        Number of tokens (requests) allowed per window.
        per_seconds: Length of the replenishment window in seconds.

    Example::

        limiter = RateLimiter(rate=10, per_seconds=1.0)  # 10 req/s
        async def call():
            await limiter.acquire()
            ...
    """

    def __init__(self, rate: float, per_seconds: float = 1.0,
                 start_full: bool = True) -> None:
        if rate <= 0 or per_seconds <= 0:
            raise ValueError("rate and per_seconds must be positive")
        self._rate = rate
        self._per = per_seconds
        # ``start_full=True`` lets the first burst up to ``rate`` fire instantly.
        # For sustained external APIs pass ``start_full=False``: a full bucket let
        # e.g. 250 DexScreener / 25 Gecko requests fire at once whenever the
        # bucket had refilled (notably when recover() floods the due-queue on
        # restart), tripping provider rate limits even though the per-minute
        # average is legal — the real cause of the 429 storms.
        self._tokens: float = rate if start_full else 0.0
        # Initialised lazily on first acquire() (needs a running loop).
        self._last: float | None = None
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        """Block until a token is available, then consume it."""
        async with self._lock:
            loop = asyncio.get_running_loop()
            now = loop.time()

            if self._last is None:
                self._last = now

            # Refill tokens proportional to elapsed wall-clock time.
            elapsed = now - self._last
            self._tokens = min(
                self._rate,
                self._tokens + elapsed * (self._rate / self._per),
            )
            self._last = now

            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return

            # Pre-advance `_last` so the *next* waiter in line sees 0 elapsed
            # time and must sleep its own full slot — achieving exact pacing.
            deficit = 1.0 - self._tokens
            wait = deficit * (self._per / self._rate)
            self._tokens = 0.0
            self._last = now + wait
            await asyncio.sleep(wait)
