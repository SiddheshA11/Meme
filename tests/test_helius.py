"""Tests for the on-chain signal source (Solscan + public Solana RPC)."""
from __future__ import annotations

from unittest.mock import AsyncMock, patch
from urllib.parse import urlencode

import pytest
import pytest_asyncio
from aioresponses import aioresponses

from core.http import HTTPClient
from ingest import helius
from ingest.helius import holder_count, onchain_signals

_MINT = "OnChainMint1111111111111111111111111111111"
_SOLSCAN_BASE = "https://public-api.solscan.io/token/holders"
# Full URL including the params that _holder_count() passes (must match exactly).
_SOLSCAN_URL = f"{_SOLSCAN_BASE}?{urlencode({'tokenAddress': _MINT, 'limit': 1})}"
_RPC_URL = "https://api.mainnet-beta.solana.com"


def _cfg():
    from types import SimpleNamespace
    return SimpleNamespace(helius_enabled=True, solana_rpc_url=_RPC_URL)


@pytest_asyncio.fixture
async def http():
    client = HTTPClient()
    try:
        yield client
    finally:
        await client.close()


@pytest.fixture(autouse=True)
def _fast_limiters(monkeypatch):
    from core.ratelimit import RateLimiter
    fast = RateLimiter(rate=100_000, per_seconds=1.0)
    monkeypatch.setattr(helius, "_SOLSCAN_LIMITER", fast)
    monkeypatch.setattr(helius, "_RPC_LIMITER", fast)


class TestSignals:
    async def test_holder_count_and_concentration(self, http) -> None:
        with aioresponses() as m:
            # Solscan GET → holder count (must include query params for URL matching)
            m.get(_SOLSCAN_URL, payload={"total": 213, "data": []})
            # getTokenSupply POST
            m.post(_RPC_URL, payload={"jsonrpc": "2.0", "id": 1,
                                      "result": {"value": {"uiAmount": 1_000_000_000.0}}})
            # getTokenLargestAccounts POST
            m.post(_RPC_URL, payload={"jsonrpc": "2.0", "id": 1, "result": {"value": [
                {"address": "Acc1", "uiAmount": 800_000_000.0},
                {"address": "Acc2", "uiAmount": 50_000_000.0},
                {"address": "Acc3", "uiAmount": 20_000_000.0},
            ]}})
            # corrected path (holders present): getMultipleAccounts parsed (authorities)
            m.post(_RPC_URL, payload={"jsonrpc": "2.0", "id": 1, "result": {"value": [
                {"data": {"parsed": {"info": {"owner": "PoolAuth"}}}},   # Acc1 = pool vault
                {"data": {"parsed": {"info": {"owner": "Wallet2"}}}},
                {"data": {"parsed": {"info": {"owner": "Wallet3"}}}},
            ]}})
            # getMultipleAccounts (authority program-ownership)
            m.post(_RPC_URL, payload={"jsonrpc": "2.0", "id": 1, "result": {"value": [
                {"owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"},  # PoolAuth → program-owned (vault)
                {"owner": "11111111111111111111111111111111"},            # Wallet2 → system (real)
                {"owner": "11111111111111111111111111111111"},            # Wallet3 → system (real)
            ]}})
            sig = await onchain_signals(http, _MINT, _cfg())

        assert sig["onchain_holder_count"] == 213
        # RAW (pool-inclusive) — the near-100% figure that carries no signal
        assert sig["onchain_top1_pct"] == pytest.approx(80.0)
        assert sig["onchain_top10_pct"] == pytest.approx(87.0)  # 80+5+2
        # CORRECTED — the 800M pool vault excluded; real holders are 50M+20M
        assert sig["onchain_pool_pct"] == pytest.approx(80.0)
        assert sig["onchain_real_top10_pct"] == pytest.approx(7.0)   # (50+20)/1000
        assert sig["onchain_real_top1_pct"] == pytest.approx(5.0)
        assert sig["onchain_real_holders_in_top"] == 2

    async def test_solscan_zero_total_treated_as_unindexed(self, http) -> None:
        """Solscan returning total=0 means not indexed yet — holder count omitted."""
        with aioresponses() as m:
            m.get(_SOLSCAN_URL, payload={"total": 0, "data": []})
            m.post(_RPC_URL, payload={"jsonrpc": "2.0", "id": 1,
                                      "result": {"value": {"uiAmount": 1_000_000.0}}})
            m.post(_RPC_URL, payload={"jsonrpc": "2.0", "id": 1, "result": {"value": []}})
            sig = await onchain_signals(http, _MINT, _cfg())
        assert "onchain_holder_count" not in sig

    async def test_rpc_error_yields_empty_concentration(self, http) -> None:
        """Failed getTokenSupply must not raise — concentration is just omitted."""
        with aioresponses() as m:
            m.get(_SOLSCAN_URL, payload={"total": 50, "data": []})
            for _ in range(5):   # exhaust retries
                m.post(_RPC_URL, status=500)
            with patch("asyncio.sleep", new_callable=AsyncMock):
                sig = await onchain_signals(http, _MINT, _cfg())
        assert sig.get("onchain_holder_count") == 50
        assert "onchain_top10_pct" not in sig

    async def test_solscan_error_omits_holder_count(self, http) -> None:
        """Solscan API failure → holder count is None, but no crash."""
        with aioresponses() as m:
            for _ in range(2):   # exhaust 429 retries
                m.get(_SOLSCAN_URL, status=429)
            m.post(_RPC_URL, payload={"jsonrpc": "2.0", "id": 1,
                                      "result": {"value": {"uiAmount": 1_000_000.0}}})
            m.post(_RPC_URL, payload={"jsonrpc": "2.0", "id": 1, "result": {"value": []}})
            with patch("asyncio.sleep", new_callable=AsyncMock):
                sig = await onchain_signals(http, _MINT, _cfg())
        assert "onchain_holder_count" not in sig


class TestHolderCountStandalone:
    async def test_returns_count(self, http) -> None:
        with aioresponses() as m:
            m.get(_SOLSCAN_URL, payload={"total": 77, "data": []})
            result = await holder_count(http, _MINT, _cfg())
        assert result == 77

    async def test_returns_none_on_error(self, http) -> None:
        with aioresponses() as m:
            for _ in range(2):
                m.get(_SOLSCAN_URL, status=503)
            with patch("asyncio.sleep", new_callable=AsyncMock):
                result = await holder_count(http, _MINT, _cfg())
        assert result is None
