"""Tests for ingest/poller.py and ingest/dedup.py.

Sample API responses are captured from real DexScreener calls (verified
2026-06-15). Field names match the live API exactly.

Endpoints confirmed:
  GET https://api.dexscreener.com/token-profiles/latest/v1
      → raw JSON array; each item has chainId, tokenAddress, url, ...
  GET https://api.dexscreener.com/token-pairs/v1/solana/{mint}
      → raw JSON array of pair objects; each has pairAddress,
        baseToken.address, liquidity.usd, marketCap, fdv, pairCreatedAt, ...
"""
from __future__ import annotations

import asyncio
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import pytest
from aioresponses import aioresponses

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from core.http import HTTPClient
from core.ratelimit import RateLimiter
from ingest.dedup import Deduplicator
from ingest.poller import (
    DexScreenerPoller,
    RawToken,
    _extract_solana_mints,
    _liq_usd,
    _safe_float,
    _safe_top_float,
)
from storage import db

# ---------------------------------------------------------------------------
# Captured sample data (real field names, simplified values)
# ---------------------------------------------------------------------------

_MINT_A = "TokenAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
_MINT_B = "TokenBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"
_PAIR_A = "PairAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
_PAIR_B1 = "PairBBBBlow11111111111111111111111111111111"
_PAIR_B2 = "PairBBBBhigh1111111111111111111111111111111"

# Profiles response: one Solana token, one non-Solana (should be ignored).
SAMPLE_PROFILES = [
    {
        "url": f"https://dexscreener.com/solana/{_MINT_A.lower()}",
        "chainId": "solana",
        "tokenAddress": _MINT_A,
        "icon": "https://cdn.dexscreener.com/cms/images/icon.png",
        "description": "A test token",
        "links": [{"type": "twitter", "url": "https://x.com/test"}],
        "cto": False,
        "updatedAt": "2026-06-15T12:00:00.000Z",
    },
    {
        "url": "https://dexscreener.com/base/0xabc",
        "chainId": "base",       # ← non-Solana, must be filtered out
        "tokenAddress": "0xabcdef",
        "description": "Base token",
        "links": [],
        "cto": False,
        "updatedAt": "2026-06-15T12:00:00.000Z",
    },
]

# Pairs response for MINT_A: single pair, all fields present.
SAMPLE_PAIRS_A = [
    {
        "chainId": "solana",
        "dexId": "raydium",
        "url": f"https://dexscreener.com/solana/{_PAIR_A.lower()}",
        "pairAddress": _PAIR_A,
        "baseToken": {
            "address": _MINT_A,
            "name": "Token A",
            "symbol": "TKNA",
        },
        "quoteToken": {
            "address": "So11111111111111111111111111111111111111112",
            "name": "Wrapped SOL",
            "symbol": "SOL",
        },
        "priceNative": "0.001",
        "priceUsd": "0.073",
        "txns": {
            "m5": {"buys": 10, "sells": 5},
            "h1": {"buys": 120, "sells": 80},
            "h6": {"buys": 500, "sells": 400},
            "h24": {"buys": 1200, "sells": 900},
        },
        "volume": {"h24": 15000.0, "h6": 4000.0, "h1": 800.0, "m5": 50.0},
        "priceChange": {"m5": 2.1, "h1": -0.5, "h6": 1.3, "h24": 5.0},
        "liquidity": {"usd": 45000.0, "base": 600000, "quote": 250.0},
        "marketCap": 180000.0,
        "fdv": 180000.0,
        "pairCreatedAt": 1749999000000,
    },
]

# Pairs response for MINT_B: two pairs — the second has higher liquidity.
SAMPLE_PAIRS_B = [
    {
        "chainId": "solana",
        "dexId": "orca",
        "url": f"https://dexscreener.com/solana/{_PAIR_B1.lower()}",
        "pairAddress": _PAIR_B1,
        "baseToken": {"address": _MINT_B, "name": "Token B", "symbol": "TKNB"},
        "quoteToken": {"address": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", "name": "USD Coin", "symbol": "USDC"},
        "priceNative": "0.00001",
        "priceUsd": "0.00001",
        "txns": {"m5": {"buys": 2, "sells": 1}, "h1": {"buys": 20, "sells": 10},
                 "h6": {"buys": 80, "sells": 40}, "h24": {"buys": 200, "sells": 100}},
        "volume": {"h24": 500.0, "h6": 200.0, "h1": 50.0, "m5": 5.0},
        "priceChange": {"m5": 0.0, "h1": 0.0, "h6": 0.0, "h24": 0.0},
        "liquidity": {"usd": 2000.0, "base": 100000000, "quote": 2000.0},
        "marketCap": 10000.0,
        "fdv": 10000.0,
        "pairCreatedAt": 1749999500000,
    },
    {
        "chainId": "solana",
        "dexId": "raydium",
        "url": f"https://dexscreener.com/solana/{_PAIR_B2.lower()}",
        "pairAddress": _PAIR_B2,
        "baseToken": {"address": _MINT_B, "name": "Token B", "symbol": "TKNB"},
        "quoteToken": {"address": "So11111111111111111111111111111111111111112", "name": "Wrapped SOL", "symbol": "SOL"},
        "priceNative": "0.000000137",
        "priceUsd": "0.00001",
        "txns": {"m5": {"buys": 8, "sells": 3}, "h1": {"buys": 90, "sells": 50},
                 "h6": {"buys": 300, "sells": 200}, "h24": {"buys": 900, "sells": 500}},
        "volume": {"h24": 8000.0, "h6": 3000.0, "h1": 600.0, "m5": 40.0},
        "priceChange": {"m5": 1.0, "h1": -0.3, "h6": 0.8, "h24": 2.5},
        "liquidity": {"usd": 18000.0, "base": 900000000, "quote": 100.0},  # higher liquidity
        "marketCap": 50000.0,
        "fdv": 50000.0,
        "pairCreatedAt": 1749999600000,
    },
]

_PAIRS_URL_A = f"https://api.dexscreener.com/token-pairs/v1/solana/{_MINT_A}"
_PAIRS_URL_B = f"https://api.dexscreener.com/token-pairs/v1/solana/{_MINT_B}"
_PROFILES_URL = "https://api.dexscreener.com/token-profiles/latest/v1"

# Unlimited rate limiter for tests so we don't sleep.
_FAST_LIMITER = RateLimiter(rate=10_000, per_seconds=1.0)


def _make_poller(queue: asyncio.Queue, dedup: Deduplicator) -> DexScreenerPoller:
    return DexScreenerPoller(
        queue=queue,
        dedup=dedup,
        poll_interval=999.0,           # never actually sleeps in tests
        profiles_limiter=_FAST_LIMITER,
        pairs_limiter=_FAST_LIMITER,
    )


# ---------------------------------------------------------------------------
# Pure-function unit tests (no HTTP mocking needed)
# ---------------------------------------------------------------------------

class TestHelpers:
    def test_extract_solana_mints_filters_chain(self) -> None:
        mints = _extract_solana_mints(SAMPLE_PROFILES)
        assert mints == [_MINT_A]           # base token excluded
        assert "0xabcdef" not in mints

    def test_extract_solana_mints_deduplicates(self) -> None:
        profiles = SAMPLE_PROFILES + [SAMPLE_PROFILES[0]]  # duplicate Solana entry
        mints = _extract_solana_mints(profiles)
        assert mints.count(_MINT_A) == 1

    def test_extract_solana_mints_empty_input(self) -> None:
        assert _extract_solana_mints([]) == []

    def test_extract_solana_mints_skips_non_dicts(self) -> None:
        assert _extract_solana_mints(["garbage", None, 42]) == []

    def test_liq_usd_normal(self) -> None:
        pair = {"liquidity": {"usd": 12345.67}}
        assert _liq_usd(pair) == pytest.approx(12345.67)

    def test_liq_usd_missing_returns_zero(self) -> None:
        assert _liq_usd({}) == 0.0
        assert _liq_usd({"liquidity": {}}) == 0.0
        assert _liq_usd({"liquidity": {"usd": None}}) == 0.0

    def test_safe_float_nested(self) -> None:
        obj = {"liquidity": {"usd": "99.5"}}
        assert _safe_float(obj, "liquidity", "usd") == pytest.approx(99.5)

    def test_safe_float_missing_key(self) -> None:
        assert _safe_float({}, "liquidity", "usd") is None

    def test_safe_top_float_present(self) -> None:
        assert _safe_top_float({"marketCap": "200000"}, "marketCap") == pytest.approx(200000)

    def test_safe_top_float_none(self) -> None:
        assert _safe_top_float({"marketCap": None}, "marketCap") is None
        assert _safe_top_float({}, "marketCap") is None


# ---------------------------------------------------------------------------
# Deduplicator tests
# ---------------------------------------------------------------------------

class TestDeduplicator:
    def test_new_mint_not_seen(self) -> None:
        d = Deduplicator()
        assert not d.is_seen("MINT1")

    def test_mark_and_check(self) -> None:
        d = Deduplicator()
        d.mark_seen("MINT1")
        assert d.is_seen("MINT1")
        assert not d.is_seen("MINT2")

    def test_seen_count(self) -> None:
        d = Deduplicator()
        assert d.seen_count == 0
        d.mark_seen("A")
        d.mark_seen("B")
        assert d.seen_count == 2

    async def test_load_from_db_populates_set(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "test.db")
            await db.init_db(db_path)
            await db.insert_token("MINT_EXISTING", db_path=db_path)

            d = Deduplicator(db_path=db_path)
            assert not d.is_seen("MINT_EXISTING")  # not loaded yet
            await d.load_from_db()
            assert d.is_seen("MINT_EXISTING")      # now loaded
            assert not d.is_seen("MINT_NEW")

    async def test_load_from_db_empty_table(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "test.db")
            await db.init_db(db_path)
            d = Deduplicator(db_path=db_path)
            await d.load_from_db()
            assert d.seen_count == 0


# ---------------------------------------------------------------------------
# Poller integration tests (HTTP mocked via aioresponses)
# ---------------------------------------------------------------------------

class TestDexScreenerPoller:
    async def test_correct_extraction_from_sample(self) -> None:
        """Poller extracts exact mint, pair_address, liquidity, mcap from captured data."""
        queue: asyncio.Queue = asyncio.Queue()
        dedup = Deduplicator()
        poller = _make_poller(queue, dedup)

        with aioresponses() as m:
            m.get(_PROFILES_URL, payload=SAMPLE_PROFILES)
            m.get(_PAIRS_URL_A, payload=SAMPLE_PAIRS_A)
            with patch("asyncio.sleep"):
                await poller._poll_once()

        assert queue.qsize() == 1
        token: RawToken = queue.get_nowait()
        assert token.mint == _MINT_A
        assert token.pair_address == _PAIR_A
        assert token.liquidity_usd == pytest.approx(45000.0)
        assert token.mcap_usd == pytest.approx(180000.0)
        assert token.source == "dexscreener"

    async def test_best_pair_selected_by_highest_liquidity(self) -> None:
        """When a mint has multiple pairs, the one with highest liquidity.usd wins."""
        queue: asyncio.Queue = asyncio.Queue()
        dedup = Deduplicator()

        profiles = [{"chainId": "solana", "tokenAddress": _MINT_B,
                     "url": "", "links": [], "cto": False, "updatedAt": ""}]
        poller = _make_poller(queue, dedup)

        with aioresponses() as m:
            m.get(_PROFILES_URL, payload=profiles)
            m.get(_PAIRS_URL_B, payload=SAMPLE_PAIRS_B)
            await poller._poll_once()

        assert queue.qsize() == 1
        token: RawToken = queue.get_nowait()
        # PAIR_B2 has liquidity 18 000 vs PAIR_B1's 2 000
        assert token.pair_address == _PAIR_B2
        assert token.liquidity_usd == pytest.approx(18000.0)

    async def test_duplicate_mint_not_re_queued(self) -> None:
        """Second poll with the same mint pushes nothing."""
        queue: asyncio.Queue = asyncio.Queue()
        dedup = Deduplicator()
        poller = _make_poller(queue, dedup)

        with aioresponses() as m:
            # First poll
            m.get(_PROFILES_URL, payload=SAMPLE_PROFILES)
            m.get(_PAIRS_URL_A, payload=SAMPLE_PAIRS_A)
            await poller._poll_once()

            # Second poll — profiles returns the same mint again
            m.get(_PROFILES_URL, payload=SAMPLE_PROFILES)
            # No pairs URL registered — would raise if called
            await poller._poll_once()

        assert queue.qsize() == 1      # still only one item

    async def test_non_solana_tokens_never_looked_up(self) -> None:
        """Base/Ethereum tokens in the profiles response are silently ignored."""
        queue: asyncio.Queue = asyncio.Queue()
        dedup = Deduplicator()
        poller = _make_poller(queue, dedup)

        non_solana_profiles = [SAMPLE_PROFILES[1]]   # only the Base token

        with aioresponses() as m:
            m.get(_PROFILES_URL, payload=non_solana_profiles)
            # No pairs URL registered — would raise if called
            await poller._poll_once()

        assert queue.qsize() == 0

    async def test_missing_pair_address_skips_token(self) -> None:
        """A pair object with no pairAddress is skipped; queue stays empty."""
        queue: asyncio.Queue = asyncio.Queue()
        dedup = Deduplicator()
        poller = _make_poller(queue, dedup)

        bad_pairs = [{
            "chainId": "solana",
            "pairAddress": "",           # empty → invalid
            "baseToken": {"address": _MINT_A, "name": "X", "symbol": "X"},
            "quoteToken": {"address": "SOL", "name": "SOL", "symbol": "SOL"},
            "liquidity": {"usd": 1000.0},
            "marketCap": 5000.0,
        }]
        profiles = [{"chainId": "solana", "tokenAddress": _MINT_A, "url": "", "links": [], "cto": False, "updatedAt": ""}]

        with aioresponses() as m:
            m.get(_PROFILES_URL, payload=profiles)
            m.get(_PAIRS_URL_A, payload=bad_pairs)
            await poller._poll_once()

        assert queue.qsize() == 0

    async def test_missing_market_cap_uses_fdv_fallback(self) -> None:
        """When marketCap is absent, fdv is used as the mcap_usd fallback."""
        queue: asyncio.Queue = asyncio.Queue()
        dedup = Deduplicator()
        poller = _make_poller(queue, dedup)

        pairs_no_mcap = [{
            **SAMPLE_PAIRS_A[0],
            "marketCap": None,   # absent on brand-new tokens
            "fdv": 95000.0,
        }]
        profiles = [{"chainId": "solana", "tokenAddress": _MINT_A, "url": "", "links": [], "cto": False, "updatedAt": ""}]

        with aioresponses() as m:
            m.get(_PROFILES_URL, payload=profiles)
            m.get(_PAIRS_URL_A, payload=pairs_no_mcap)
            await poller._poll_once()

        assert queue.qsize() == 1
        token = queue.get_nowait()
        assert token.mcap_usd == pytest.approx(95000.0)

    async def test_empty_pairs_array_skips_token(self) -> None:
        queue: asyncio.Queue = asyncio.Queue()
        dedup = Deduplicator()
        poller = _make_poller(queue, dedup)

        profiles = [{"chainId": "solana", "tokenAddress": _MINT_A, "url": "", "links": [], "cto": False, "updatedAt": ""}]

        with aioresponses() as m:
            m.get(_PROFILES_URL, payload=profiles)
            m.get(_PAIRS_URL_A, payload=[])
            await poller._poll_once()

        assert queue.qsize() == 0

    async def test_profiles_api_error_returns_empty(self) -> None:
        """A 5xx on the profiles endpoint logs a warning and processes nothing."""
        queue: asyncio.Queue = asyncio.Queue()
        dedup = Deduplicator()
        poller = _make_poller(queue, dedup)

        with aioresponses() as m:
            for _ in range(5):           # 1 attempt + 4 retries
                m.get(_PROFILES_URL, status=500)
            with patch("asyncio.sleep"):
                await poller._poll_once()

        assert queue.qsize() == 0

    async def test_dedup_prevents_pair_lookup_on_second_poll(self) -> None:
        """After a mint is seen, pair lookup is never called again (dedup short-circuits)."""
        queue: asyncio.Queue = asyncio.Queue()
        dedup = Deduplicator()
        dedup.mark_seen(_MINT_A)           # pre-mark as seen
        poller = _make_poller(queue, dedup)

        with aioresponses() as m:
            m.get(_PROFILES_URL, payload=SAMPLE_PROFILES)
            # pairs URL intentionally not registered — would throw ConnectionError
            await poller._poll_once()

        assert queue.qsize() == 0
