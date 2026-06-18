"""Tests for the GeckoTerminal new-pools poller (broad DEX discovery)."""
from __future__ import annotations

import asyncio
from unittest.mock import patch

import pytest
import pytest_asyncio
from aioresponses import aioresponses

from core.http import HTTPClient
from core.ratelimit import RateLimiter
from ingest.dedup import Deduplicator
from ingest.geckopoller import (
    GeckoDiscoveryPoller,
    _extract_base_pools,
    _NEW_POOLS_URL,
    _TRENDING_URL,
)

_MINT_A = "AAaa11111111111111111111111111111111111pump"
_MINT_B = "BBbb22222222222222222222222222222222222pump"


def _pool(mint: str, pool_addr: str = "pool1") -> dict:
    return {
        "id": f"solana_{pool_addr}",
        "type": "pool",
        "attributes": {
            "name": "X / SOL", "fdv_usd": "2000", "reserve_in_usd": "1500",
            "address": pool_addr, "base_token_price_usd": "0.0001",
        },
        "relationships": {
            "base_token": {"data": {"id": f"solana_{mint}", "type": "token"}},
            "quote_token": {"data": {"id": "solana_So111", "type": "token"}},
            "dex": {"data": {"id": "meteora", "type": "dex"}},
        },
    }


def _response(*mints: str) -> dict:
    return {"data": [_pool(m, f"pool{i}") for i, m in enumerate(mints)]}


class TestExtraction:
    def test_extracts_mint_and_reserve_stripping_prefix(self) -> None:
        pools = _extract_base_pools(_response(_MINT_A, _MINT_B))
        assert [(p.mint, p.reserve_usd) for p in pools] == [
            (_MINT_A, 1500.0), (_MINT_B, 1500.0)
        ]

    def test_captures_full_pool_state(self) -> None:
        [p] = _extract_base_pools(_response(_MINT_A))
        assert p.pool_address == "pool0"
        assert p.dex == "meteora"
        assert p.quote_mint == "So111"
        assert p.base_price_usd == 0.0001

    def test_dedupes_within_response_keeping_max_reserve(self) -> None:
        data = {"data": [_pool(_MINT_A, "p0"), _pool(_MINT_A, "p1")]}
        data["data"][1]["attributes"]["reserve_in_usd"] = "9000"
        [p] = _extract_base_pools(data)
        assert (p.mint, p.reserve_usd, p.pool_address) == (_MINT_A, 9000.0, "p1")

    def test_missing_reserve_yields_none(self) -> None:
        data = _response(_MINT_A)
        data["data"][0]["attributes"].pop("reserve_in_usd")
        [p] = _extract_base_pools(data)
        assert p.mint == _MINT_A and p.reserve_usd is None

    def test_malformed_shapes_yield_empty(self) -> None:
        assert _extract_base_pools({}) == []
        assert _extract_base_pools({"data": "nope"}) == []
        assert _extract_base_pools({"data": [{}, {"relationships": {}}]}) == []
        assert _extract_base_pools("garbage") == []


@pytest_asyncio.fixture
async def http():
    client = HTTPClient()
    try:
        yield client
    finally:
        await client.close()


_MINT_C = "CCcc33333333333333333333333333333333333pump"


class TestPoller:
    async def test_poll_queues_from_both_feeds(self, http) -> None:
        queue: asyncio.Queue = asyncio.Queue()
        dedup = Deduplicator(db_path=":memory:")
        fast = RateLimiter(rate=100_000, per_seconds=1.0)
        poller = GeckoDiscoveryPoller(queue, dedup, limiter=fast)

        with aioresponses() as m:
            m.get(f"{_NEW_POOLS_URL}?page=1", payload=_response(_MINT_A, _MINT_B))
            m.get(f"{_TRENDING_URL}?page=1", payload=_response(_MINT_C))
            await poller._poll_once()

        assert queue.qsize() == 3
        toks = [queue.get_nowait() for _ in range(3)]
        by_mint = {t.mint: t.source for t in toks}
        assert by_mint[_MINT_A] == "geckoterminal-newpool"
        assert by_mint[_MINT_B] == "geckoterminal-newpool"
        assert by_mint[_MINT_C] == "geckoterminal-trending"

    async def test_queues_reserve_as_liquidity_hint(self, http) -> None:
        """The feed's reserve_in_usd rides along as a free T0-liquidity hint."""
        queue: asyncio.Queue = asyncio.Queue()
        dedup = Deduplicator(db_path=":memory:")
        fast = RateLimiter(rate=100_000, per_seconds=1.0)
        poller = GeckoDiscoveryPoller(queue, dedup, limiter=fast)

        with aioresponses() as m:
            m.get(f"{_NEW_POOLS_URL}?page=1", payload=_response(_MINT_A))
            m.get(f"{_TRENDING_URL}?page=1", payload=_response())
            await poller._poll_once()

        tok = queue.get_nowait()
        assert tok.mint == _MINT_A
        assert tok.liquidity_usd == 1500.0  # from _pool fixture's reserve_in_usd
        # full pool state rides along for the PoolQuoter (free from the payload)
        assert tok.pool_address == "pool0"
        assert tok.dex == "meteora"
        assert tok.base_price_usd == 0.0001

    async def test_dedup_across_feeds(self, http) -> None:
        """A mint trending AND in new_pools is queued once."""
        queue: asyncio.Queue = asyncio.Queue()
        dedup = Deduplicator(db_path=":memory:")
        fast = RateLimiter(rate=100_000, per_seconds=1.0)
        poller = GeckoDiscoveryPoller(queue, dedup, limiter=fast)

        with aioresponses() as m:
            m.get(f"{_NEW_POOLS_URL}?page=1", payload=_response(_MINT_A))
            m.get(f"{_TRENDING_URL}?page=1", payload=_response(_MINT_A, _MINT_B))
            await poller._poll_once()

        assert queue.qsize() == 2
        assert {queue.get_nowait().mint for _ in range(2)} == {_MINT_A, _MINT_B}

    async def test_already_seen_not_requeued(self, http) -> None:
        queue: asyncio.Queue = asyncio.Queue()
        dedup = Deduplicator(db_path=":memory:")
        dedup.mark_seen(_MINT_A)
        fast = RateLimiter(rate=100_000, per_seconds=1.0)
        poller = GeckoDiscoveryPoller(queue, dedup, limiter=fast)

        with aioresponses() as m:
            m.get(f"{_NEW_POOLS_URL}?page=1", payload=_response(_MINT_A, _MINT_B))
            m.get(f"{_TRENDING_URL}?page=1", payload=_response())
            await poller._poll_once()

        assert queue.qsize() == 1
        assert queue.get_nowait().mint == _MINT_B
