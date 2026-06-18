"""Tests for the multi-source market-data resolver.

Verifies the provider chain: DexScreener is tried first; GeckoTerminal is the
fallback only when DexScreener misses; None is returned only when every
provider lacks the token.
"""
from __future__ import annotations

from unittest.mock import patch

import pytest
import pytest_asyncio
from aioresponses import aioresponses

from core.http import HTTPClient
from core.ratelimit import RateLimiter
from ingest.marketdata import MarketUnavailable, pool_liquidity, resolve_market

_MINT = "ResolverMint11111111111111111111111111111111"
_PAIRS_URL = f"https://api.dexscreener.com/token-pairs/v1/solana/{_MINT}"
_GECKO_URL = f"https://api.geckoterminal.com/api/v2/networks/solana/tokens/{_MINT}"
_GECKO_POOLS_URL = f"https://api.geckoterminal.com/api/v2/networks/solana/tokens/{_MINT}/pools"


@pytest.fixture(autouse=True)
def _fast_limiters():
    fast = RateLimiter(rate=100_000, per_seconds=1.0)
    with patch("ingest.marketdata._DEFAULT_PAIRS_LIMITER", fast), \
         patch("ingest.marketdata._GECKO_LIMITER", fast):
        yield


@pytest_asyncio.fixture
async def http():
    client = HTTPClient()
    try:
        yield client
    finally:
        await client.close()


def _dex_payload(price="0.005", liq=40_000.0, mcap=160_000.0) -> list:
    return [{
        "chainId": "solana", "dexId": "raydium", "pairAddress": "Pair1",
        "baseToken": {"address": _MINT}, "priceUsd": price,
        "liquidity": {"usd": liq}, "marketCap": mcap, "fdv": mcap,
    }]


def _gecko_payload(price="0.009", mcap=500_000.0, reserve=80_000.0) -> dict:
    return {"data": {"attributes": {
        "address": _MINT, "price_usd": price,
        "market_cap_usd": mcap, "fdv_usd": mcap, "total_reserve_in_usd": reserve,
    }}}


class TestResolver:
    async def test_dexscreener_wins_when_present(self, http) -> None:
        with aioresponses() as m:
            m.get(_PAIRS_URL, payload=_dex_payload(price="0.005"))
            md = await resolve_market(http, _MINT)
        assert md is not None
        assert md.source == "dexscreener"
        assert md.price_usd == pytest.approx(0.005)
        assert md.liquidity_usd == pytest.approx(40_000.0)

    async def test_falls_back_to_geckoterminal(self, http) -> None:
        """DexScreener empty → GeckoTerminal supplies the data."""
        with aioresponses() as m:
            m.get(_PAIRS_URL, payload=[])                  # DexScreener miss
            m.get(_GECKO_URL, payload=_gecko_payload(price="0.009"))
            md = await resolve_market(http, _MINT)
        assert md is not None
        assert md.source == "geckoterminal"
        assert md.price_usd == pytest.approx(0.009)
        assert md.liquidity_usd == pytest.approx(80_000.0)  # total_reserve_in_usd

    async def test_dexscreener_error_falls_back(self, http) -> None:
        with aioresponses() as m:
            m.get(_PAIRS_URL, status=404)                  # non-retryable miss
            m.get(_GECKO_URL, payload=_gecko_payload())
            md = await resolve_market(http, _MINT)
        assert md is not None and md.source == "geckoterminal"

    async def test_none_when_all_sources_miss(self, http) -> None:
        """Token not tradeable anywhere → None (the real delisted signal)."""
        with aioresponses() as m:
            m.get(_PAIRS_URL, payload=[])
            m.get(_GECKO_URL, status=404)
            md = await resolve_market(http, _MINT)
        assert md is None

    async def test_geckoterminal_not_called_when_dexscreener_usable(self, http) -> None:
        """The fallback must not fire (waste its tight rate limit) on a hit."""
        with aioresponses() as m:
            m.get(_PAIRS_URL, payload=_dex_payload())
            # No GeckoTerminal mock registered: if it were called, aioresponses
            # would raise. The test passing proves it was never reached.
            md = await resolve_market(http, _MINT)
        assert md is not None and md.source == "dexscreener"


class TestCouldntJudge:
    """Transient provider failure (429/timeout) must NOT masquerade as 'absent'.

    backoff sleeps are zeroed so the 5-attempt retry loop runs instantly.
    """

    async def test_all_providers_transient_raises_unavailable(self, http) -> None:
        with patch("core.http._BASE_DELAY", 0.0), aioresponses() as m:
            m.get(_PAIRS_URL, status=429, repeat=True)
            m.get(_GECKO_URL, status=429, repeat=True)
            with pytest.raises(MarketUnavailable):
                await resolve_market(http, _MINT)

    async def test_dex_transient_but_gecko_usable_resolves(self, http) -> None:
        """A 429 on DexScreener doesn't block a real answer from GeckoTerminal."""
        with patch("core.http._BASE_DELAY", 0.0), aioresponses() as m:
            m.get(_PAIRS_URL, status=429, repeat=True)
            m.get(_GECKO_URL, payload=_gecko_payload())
            md = await resolve_market(http, _MINT)
        assert md is not None and md.source == "geckoterminal"

    async def test_both_authoritatively_absent_returns_none(self, http) -> None:
        """DexScreener empty + GeckoTerminal 404 = real 'absent' → None, not raise."""
        with aioresponses() as m:
            m.get(_PAIRS_URL, payload=[])
            m.get(_GECKO_URL, status=404)
            assert await resolve_market(http, _MINT) is None


def _pools_payload(*reserves) -> dict:
    """A GeckoTerminal /tokens/{mint}/pools response with the given reserves."""
    return {
        "data": [
            {"type": "pool", "attributes": {"reserve_in_usd": r}}
            for r in reserves
        ]
    }


class TestPoolLiquidity:
    """The pools-endpoint lookup — sole liquidity source for Meteora DBC pairs."""

    async def test_returns_max_reserve_across_pools(self, http) -> None:
        with aioresponses() as m:
            m.get(_GECKO_POOLS_URL, payload=_pools_payload("1726.5", "0.0", "8200.0"))
            liq = await pool_liquidity(http, _MINT)
        assert liq == pytest.approx(8200.0)

    async def test_none_when_no_positive_reserve(self, http) -> None:
        with aioresponses() as m:
            m.get(_GECKO_POOLS_URL, payload=_pools_payload(None, "0.0"))
            assert await pool_liquidity(http, _MINT) is None

    async def test_none_on_api_error(self, http) -> None:
        with aioresponses() as m:
            m.get(_GECKO_POOLS_URL, status=404)
            assert await pool_liquidity(http, _MINT) is None

    async def test_none_on_malformed_shape(self, http) -> None:
        with aioresponses() as m:
            m.get(_GECKO_POOLS_URL, payload={"data": "nope"})
            assert await pool_liquidity(http, _MINT) is None


# ---------------------------------------------------------------------------
# resolve_markets_batch — DexScreener multi-token resolve (forward-tracker fast path)
# ---------------------------------------------------------------------------
_MA = "BatchMintAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
_MB = "BatchMintBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"


def _batch_pair(mint: str, liq: str, price: str = "1.0") -> dict:
    return {
        "chainId": "solana", "pairAddress": f"pair_{mint[:6]}",
        "baseToken": {"address": mint},
        "priceUsd": price, "liquidity": {"usd": liq}, "marketCap": "5000",
    }


class TestResolveMarketsBatch:
    async def test_resolves_multiple_mints_one_call(self, http) -> None:
        from ingest.marketdata import resolve_markets_batch
        url = f"https://api.dexscreener.com/tokens/v1/solana/{_MA},{_MB}"
        with aioresponses() as m:
            m.get(url, payload=[_batch_pair(_MA, "1000"), _batch_pair(_MB, "2000")])
            out = await resolve_markets_batch(http, [_MA, _MB])
        assert set(out) == {_MA, _MB}
        assert out[_MA].liquidity_usd == pytest.approx(1000.0)
        assert out[_MB].source == "dexscreener"

    async def test_picks_deepest_pair_per_mint(self, http) -> None:
        from ingest.marketdata import resolve_markets_batch
        url = f"https://api.dexscreener.com/tokens/v1/solana/{_MA}"
        with aioresponses() as m:
            m.get(url, payload=[_batch_pair(_MA, "100"), _batch_pair(_MA, "9000")])
            out = await resolve_markets_batch(http, [_MA])
        assert out[_MA].liquidity_usd == pytest.approx(9000.0)

    async def test_miss_absent_from_result(self, http) -> None:
        """A mint with no pair is simply not in the dict (caller falls back)."""
        from ingest.marketdata import resolve_markets_batch
        url = f"https://api.dexscreener.com/tokens/v1/solana/{_MA},{_MB}"
        with aioresponses() as m:
            m.get(url, payload=[_batch_pair(_MA, "1000")])  # _MB missing
            out = await resolve_markets_batch(http, [_MA, _MB])
        assert _MA in out and _MB not in out

    async def test_failed_chunk_yields_no_raise(self, http) -> None:
        from ingest.marketdata import resolve_markets_batch
        url = f"https://api.dexscreener.com/tokens/v1/solana/{_MA}"
        with aioresponses() as m:
            m.get(url, status=429)
            out = await resolve_markets_batch(http, [_MA])  # must not raise
        assert out == {}
