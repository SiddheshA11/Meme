"""Tests for core/http.py and core/ratelimit.py.

Uses aioresponses to mock aiohttp responses without real network calls.
asyncio.sleep is patched in HTTP tests so retries complete instantly.
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from aioresponses import aioresponses

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from core.http import APIError, HTTPClient
from core.ratelimit import RateLimiter

_URL = "https://test.example.com/endpoint"


# ---------------------------------------------------------------------------
# HTTP retry / backoff tests
# ---------------------------------------------------------------------------

class TestBackoffOn429:
    """429 responses trigger retries; eventual 200 returns parsed JSON."""

    async def test_succeeds_after_one_429(self) -> None:
        """429 gets a single gentle retry (budget _MAX_RETRIES_429=1)."""
        with aioresponses() as m:
            m.get(_URL, status=429)
            m.get(_URL, status=200, payload={"token": "abc"})

            with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
                client = HTTPClient()
                result = await client.get_json(_URL)
                await client.close()

        assert result == {"token": "abc"}
        assert mock_sleep.call_count == 1  # exactly one backoff before the retry

    async def test_two_429s_exhaust_budget_and_raise(self) -> None:
        """A rate limit is surfaced fast (no 4x hammering) — caller cadence retries."""
        with aioresponses() as m:
            m.get(_URL, status=429)
            m.get(_URL, status=429)

            with patch("asyncio.sleep", new_callable=AsyncMock):
                client = HTTPClient()
                with pytest.raises(APIError) as exc_info:
                    await client.get_json(_URL)
                await client.close()

        assert exc_info.value.status == 429

    async def test_sleep_delay_is_non_negative(self) -> None:
        with aioresponses() as m:
            m.get(_URL, status=429)
            m.get(_URL, status=200, payload={})

            with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
                client = HTTPClient()
                await client.get_json(_URL)
                await client.close()

        delay = mock_sleep.call_args[0][0]
        assert delay >= 0

    async def test_5xx_also_retries(self) -> None:
        with aioresponses() as m:
            m.get(_URL, status=503)
            m.get(_URL, status=200, payload={"ok": True})

            with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
                client = HTTPClient()
                result = await client.get_json(_URL)
                await client.close()

        assert result == {"ok": True}
        assert mock_sleep.call_count == 1


class TestMaxRetriesRaisesAPIError:
    """After 4 retries (5 total attempts) the client raises APIError."""

    async def test_raises_on_persistent_500(self) -> None:
        with aioresponses() as m:
            for _ in range(5):           # 1 initial + 4 retries
                m.get(_URL, status=500)

            with patch("asyncio.sleep", new_callable=AsyncMock):
                client = HTTPClient()
                with pytest.raises(APIError) as exc_info:
                    await client.get_json(_URL)
                await client.close()

        assert exc_info.value.status == 500
        assert _URL in str(exc_info.value)

    async def test_raises_on_persistent_429(self) -> None:
        with aioresponses() as m:
            for _ in range(5):
                m.get(_URL, status=429)

            with patch("asyncio.sleep", new_callable=AsyncMock):
                client = HTTPClient()
                with pytest.raises(APIError) as exc_info:
                    await client.get_json(_URL)
                await client.close()

        assert exc_info.value.status == 429

    async def test_non_retryable_4xx_raises_immediately(self) -> None:
        """404 should raise without any retry."""
        with aioresponses() as m:
            m.get(_URL, status=404)       # only one response registered

            with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
                client = HTTPClient()
                with pytest.raises(APIError) as exc_info:
                    await client.get_json(_URL)
                await client.close()

        assert exc_info.value.status == 404
        assert mock_sleep.call_count == 0   # no backoff, immediate raise

    async def test_api_error_carries_url(self) -> None:
        with aioresponses() as m:
            for _ in range(5):
                m.get(_URL, status=500)

            with patch("asyncio.sleep", new_callable=AsyncMock):
                client = HTTPClient()
                with pytest.raises(APIError) as exc_info:
                    await client.get_json(_URL)
                await client.close()

        err = exc_info.value
        assert err.url == _URL
        assert err.message is not None


# ---------------------------------------------------------------------------
# Rate-limiter throttle test
# ---------------------------------------------------------------------------

class TestRateLimiterThrottles:
    """Concurrent callers are paced to the configured token rate."""

    async def test_n_concurrent_calls_are_throttled(self) -> None:
        # 2 tokens per 0.1 s = 20 req/s burst=2.
        # 6 tasks: first 2 free, remaining 4 each wait 0.05 s → ≥0.20 s total.
        limiter = RateLimiter(rate=2, per_seconds=0.1)

        loop = asyncio.get_running_loop()
        start = loop.time()
        await asyncio.gather(*[limiter.acquire() for _ in range(6)])
        elapsed = loop.time() - start

        # Allow 30 ms slack for scheduler jitter; theoretical minimum is 0.20 s.
        assert elapsed >= 0.17, (
            f"Limiter did not throttle: 6 calls finished in {elapsed:.3f}s, "
            "expected ≥0.17s"
        )

    async def test_burst_capacity_is_immediate(self) -> None:
        """First `rate` calls must complete with no sleep delay."""
        limiter = RateLimiter(rate=3, per_seconds=10.0)

        loop = asyncio.get_running_loop()
        start = loop.time()
        await asyncio.gather(*[limiter.acquire() for _ in range(3)])
        elapsed = loop.time() - start

        assert elapsed < 0.05, (
            f"Initial burst should be instant, took {elapsed:.3f}s"
        )

    async def test_single_acquire_is_instant_when_full(self) -> None:
        limiter = RateLimiter(rate=5, per_seconds=1.0)
        loop = asyncio.get_running_loop()
        start = loop.time()
        await limiter.acquire()
        elapsed = loop.time() - start
        assert elapsed < 0.02

    async def test_invalid_rate_raises(self) -> None:
        with pytest.raises(ValueError):
            RateLimiter(rate=0, per_seconds=1.0)
        with pytest.raises(ValueError):
            RateLimiter(rate=5, per_seconds=-1.0)

    async def test_limiter_passed_to_http_client(self) -> None:
        """HTTPClient calls limiter.acquire() once per attempt."""
        limiter = RateLimiter(rate=100, per_seconds=1.0)   # effectively unlimited

        with aioresponses() as m:
            m.get(_URL, status=200, payload={"hit": 1})

            with patch.object(
                limiter, "acquire", wraps=limiter.acquire
            ) as spy:
                client = HTTPClient()
                await client.get_json(_URL, limiter=limiter)
                await client.close()

        assert spy.await_count == 1
