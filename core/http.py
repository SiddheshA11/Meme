"""Shared async HTTP client with retry/backoff and rate-limiter support.

One ``HTTPClient`` (and one underlying ``aiohttp.ClientSession``) is
shared for the lifetime of the process via the module-level singleton.
Callers import ``get_client()`` / ``close_client()`` rather than
constructing instances directly.

Retry policy
------------
- Retryable: HTTP 429, any 5xx, connection errors, and timeouts.
- Non-retryable: any other 4xx — raised immediately as ``APIError``.
- Up to ``_MAX_RETRIES`` additional attempts (4 → 5 total).
- Delay: full-jitter exponential backoff capped at ``_MAX_DELAY``.
- Every retry is logged at WARNING level with the reason.
"""
from __future__ import annotations

import asyncio
import logging
import random
from typing import Any, Optional

import aiohttp

from core.ratelimit import RateLimiter

logger = logging.getLogger(__name__)

_MAX_RETRIES = 4
# 429 (rate limit) gets its OWN small budget: hammering a rate-limited endpoint
# with the full retry count just deepens the storm (and burns the shared limiter
# budget on doomed attempts). One gentle retry, then surface it — the caller's
# own cadence (e.g. the forward scheduler's 5s re-poll) is the real retry path.
_MAX_RETRIES_429 = 1
_BASE_DELAY = 0.5   # seconds
_RATE_LIMIT_MIN_DELAY = 2.0  # floor for a 429 backoff when no Retry-After header
_MAX_DELAY = 30.0   # seconds
_DEFAULT_TIMEOUT = 10.0  # seconds

_RETRYABLE_STATUSES: frozenset[int] = frozenset({429}) | frozenset(range(500, 600))


def _retry_after_secs(headers: Any) -> Optional[float]:
    """Parse a ``Retry-After`` header (delta-seconds form), capped at _MAX_DELAY."""
    try:
        raw = headers.get("Retry-After")
    except AttributeError:
        return None
    if not raw:
        return None
    try:
        return min(_MAX_DELAY, float(raw))
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------------------
# Typed exception
# ---------------------------------------------------------------------------

class APIError(Exception):
    """Raised when an HTTP call fails after all retries are exhausted."""

    def __init__(self, url: str, status: Optional[int], message: str) -> None:
        label = str(status) if status is not None else "timeout/conn"
        super().__init__(f"[{label}] {url}: {message}")
        self.url = url
        self.status = status
        self.message = message


# ---------------------------------------------------------------------------
# Backoff helper
# ---------------------------------------------------------------------------

def _jitter_delay(attempt: int) -> float:
    """Full-jitter exponential backoff: uniform(0, min(cap, BASE * 2^attempt))."""
    cap = min(_MAX_DELAY, _BASE_DELAY * (2 ** attempt))
    return random.uniform(0, cap)


# ---------------------------------------------------------------------------
# Client
# ---------------------------------------------------------------------------

class HTTPClient:
    """Async HTTP client wrapping a single ``aiohttp.ClientSession``.

    Args:
        timeout: Per-request total timeout in seconds.
    """

    def __init__(self, timeout: float = _DEFAULT_TIMEOUT) -> None:
        self._timeout = aiohttp.ClientTimeout(total=timeout)
        self._session: Optional[aiohttp.ClientSession] = None

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=self._timeout)
        return self._session

    async def get_json(
        self,
        url: str,
        *,
        limiter: Optional[RateLimiter] = None,
        params: Optional[dict[str, Any]] = None,
        headers: Optional[dict[str, str]] = None,
    ) -> Any:
        """GET ``url`` and return the parsed JSON body."""
        return await self._request_json("GET", url, limiter=limiter,
                                        params=params, headers=headers)

    async def post_json(
        self,
        url: str,
        *,
        json_body: Optional[dict[str, Any]] = None,
        limiter: Optional[RateLimiter] = None,
        headers: Optional[dict[str, str]] = None,
    ) -> Any:
        """POST ``json_body`` to ``url`` and return the parsed JSON body.

        Same retry/backoff/limiter semantics as ``get_json``. Used for
        JSON-RPC endpoints (e.g. Helius).
        """
        return await self._request_json("POST", url, limiter=limiter,
                                        json_body=json_body, headers=headers)

    async def _request_json(
        self,
        method: str,
        url: str,
        *,
        limiter: Optional[RateLimiter] = None,
        params: Optional[dict[str, Any]] = None,
        headers: Optional[dict[str, str]] = None,
        json_body: Optional[dict[str, Any]] = None,
    ) -> Any:
        """Shared GET/POST request loop with retry/backoff.

        Respects ``limiter`` before every attempt (including retries).
        Raises ``APIError`` on permanent failure.
        """
        last_exc: Optional[BaseException] = None

        for attempt in range(_MAX_RETRIES + 1):
            if limiter is not None:
                await limiter.acquire()

            try:
                session = await self._ensure_session()
                async with session.request(
                    method, url, params=params, headers=headers, json=json_body,
                ) as resp:
                    if resp.status == 200:
                        return await resp.json()

                    body = await resp.text()

                    if resp.status not in _RETRYABLE_STATUSES:
                        raise APIError(url, resp.status, body)

                    is_rate_limit = resp.status == 429
                    max_for_status = _MAX_RETRIES_429 if is_rate_limit else _MAX_RETRIES
                    if attempt >= max_for_status:
                        raise APIError(url, resp.status, body)

                    if is_rate_limit:
                        # Respect Retry-After; else back off at least a couple of
                        # seconds (a rate limit needs seconds, not sub-second jitter).
                        delay = _retry_after_secs(resp.headers)
                        if delay is None:
                            delay = max(_RATE_LIMIT_MIN_DELAY, _jitter_delay(attempt))
                    else:
                        delay = _jitter_delay(attempt)
                    logger.warning(
                        "Retrying %s (attempt %d/%d) after HTTP %d — sleeping %.2fs",
                        url, attempt + 1, max_for_status, resp.status, delay,
                    )
                    await asyncio.sleep(delay)

            except APIError:
                raise

            except (aiohttp.ServerTimeoutError, asyncio.TimeoutError) as exc:
                last_exc = exc
                if attempt == _MAX_RETRIES:
                    raise APIError(url, None, "request timed out") from exc
                delay = _jitter_delay(attempt)
                logger.warning(
                    "Retrying %s (attempt %d/%d) after timeout — sleeping %.2fs",
                    url, attempt + 1, _MAX_RETRIES, delay,
                )
                await asyncio.sleep(delay)

            except aiohttp.ClientConnectionError as exc:
                last_exc = exc
                if attempt == _MAX_RETRIES:
                    raise APIError(url, None, str(exc)) from exc
                delay = _jitter_delay(attempt)
                logger.warning(
                    "Retrying %s (attempt %d/%d) after connection error — sleeping %.2fs",
                    url, attempt + 1, _MAX_RETRIES, delay,
                )
                await asyncio.sleep(delay)

        # Should be unreachable, but keeps the type checker happy.
        raise APIError(url, None, str(last_exc))

    async def close(self) -> None:
        """Close the underlying session. Call this on scanner shutdown."""
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None


# ---------------------------------------------------------------------------
# Process-wide singleton
# ---------------------------------------------------------------------------

_client: Optional[HTTPClient] = None


def get_client(timeout: float = _DEFAULT_TIMEOUT) -> HTTPClient:
    """Return the process-wide ``HTTPClient``, creating it on first call."""
    global _client
    if _client is None:
        _client = HTTPClient(timeout=timeout)
    return _client


async def close_client() -> None:
    """Close and discard the process-wide client. Safe to call multiple times."""
    global _client
    if _client is not None:
        await _client.close()
        _client = None
