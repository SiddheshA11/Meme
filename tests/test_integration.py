"""End-to-end integration test: queue → waterfall workers → ForwardTracker.

Feeds 3 fake tokens into an asyncio.Queue, runs 2 waterfall workers against
mocked HTTP endpoints, and asserts every expected row lands in the
``tokens``, ``phase_results``, and ``price_snapshots`` tables.

HTTP calls per token:
  1. RugCheck  — phases 1 + 2 (shared cached report)
  2. DexScreener pairs — phase 4
  3. DexScreener pairs — ForwardTracker T+0 baseline snapshot

Total: 3 tokens × 3 calls = 9 mocked HTTP responses.
"""
from __future__ import annotations

import asyncio
import tempfile
from pathlib import Path
from unittest.mock import patch

import aiosqlite
import pytest
import pytest_asyncio
from aioresponses import aioresponses

from core.config import settings
from core.http import HTTPClient
from core.ratelimit import RateLimiter
from filters import phase1_security, phase4_liquidity
from ingest.poller import RawToken
from main import _worker
from storage import db
from tracking import forward
from tracking.forward import ForwardTracker

# ---------------------------------------------------------------------------
# Three distinct fake mints / pairs
# ---------------------------------------------------------------------------

_MINTS = [
    "MintAlpha1111111111111111111111111111111111",
    "MintBeta11111111111111111111111111111111111",
    "MintGamma1111111111111111111111111111111111",
]
_PAIRS = [
    "PairAlpha111111111111111111111111111111111",
    "PairBeta1111111111111111111111111111111111",
    "PairGamma111111111111111111111111111111111",
]


def _rugcheck_url(mint: str) -> str:
    return f"https://api.rugcheck.xyz/v1/tokens/{mint}/report"


def _pairs_url(mint: str) -> str:
    return f"https://api.dexscreener.com/token-pairs/v1/solana/{mint}"


def _gecko_url(mint: str) -> str:
    return f"https://api.geckoterminal.com/api/v2/networks/solana/tokens/{mint}"


def _clean_rugcheck(mint: str, pair: str) -> dict:
    return {
        "mint": mint,
        "token": {
            "mintAuthority": None, "freezeAuthority": None,
            "supply": 1_000_000_000, "decimals": 6, "isInitialized": True,
        },
        "mintAuthority": None,
        "freezeAuthority": None,
        "risks": [],
        "topHolders": [
            {"address": "H1", "owner": "O1", "pct": 5.0, "insider": False},
            {"address": "H2", "owner": "O2", "pct": 4.0, "insider": False},
        ],
        "markets": [{
            "pubkey": pair, "marketType": "raydium",
            "lp": {"lpLocked": 1000.0, "lpUnlocked": 0.0, "lpLockedPct": 100.0},
        }],
        "score": 80, "score_normalised": 3,
    }


def _dex_pairs_payload(mint: str, pair: str) -> list:
    return [{
        "chainId": "solana", "dexId": "raydium", "pairAddress": pair,
        "baseToken": {"address": mint, "name": "T", "symbol": "T"},
        "quoteToken": {
            "address": "So11111111111111111111111111111111111111112",
            "name": "Wrapped SOL", "symbol": "SOL",
        },
        "priceUsd": "0.001",
        "liquidity": {"usd": 50_000.0, "base": 1, "quote": 1},
        "marketCap": 200_000.0,
        "fdv": 200_000.0,
        "pairCreatedAt": 1_700_000_000_000,
    }]


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _fast_limiters():
    """Bypass all rate limiters so the test completes instantly."""
    fast = RateLimiter(rate=100_000, per_seconds=1.0)
    with (
        patch.object(phase1_security, "_RUGCHECK_LIMITER", fast),
        patch("ingest.marketdata._DEFAULT_PAIRS_LIMITER", fast),
        patch("ingest.marketdata._GECKO_LIMITER", fast),
        patch.object(settings, "helius_api_key", ""),  # phase 5 off → no real calls
    ):
        yield


@pytest_asyncio.fixture
async def http():
    client = HTTPClient()
    try:
        yield client
    finally:
        await client.close()


# ---------------------------------------------------------------------------
# Helper: read every row from a table for a set of mints
# ---------------------------------------------------------------------------

async def _count(conn: aiosqlite.Connection, table: str, *, where: str = "") -> int:
    sql = f"SELECT COUNT(*) FROM {table}"
    if where:
        sql += f" WHERE {where}"
    (n,) = await (await conn.execute(sql)).fetchone()
    return n


# ---------------------------------------------------------------------------
# End-to-end scenario
# ---------------------------------------------------------------------------

class TestEndToEndPipeline:
    async def test_three_tokens_land_in_all_tables(self, http) -> None:
        """Three tokens placed on the queue flow through waterfall + forward tracker.

        Assertions:
        - tokens: 3 rows (one per mint)
        - phase_results: 12 rows (4 phases × 3 tokens); all 4 phases present
          for every token
        - price_snapshots: 3 rows (T+0 baseline per token, all non-delisted)
        """
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "integration.db")
            await db.init_db(db_path)

            queue: asyncio.Queue = asyncio.Queue()
            stop = asyncio.Event()
            tracker = ForwardTracker(http, settings, db_path=db_path)

            for mint, pair in zip(_MINTS, _PAIRS):
                await queue.put(
                    RawToken(mint=mint, pair_address=pair,
                             liquidity_usd=50_000.0, mcap_usd=200_000.0)
                )

            with aioresponses() as m:
                # Register all 9 HTTP responses before workers start.
                for mint, pair in zip(_MINTS, _PAIRS):
                    m.get(_rugcheck_url(mint), payload=_clean_rugcheck(mint, pair))
                    m.get(_pairs_url(mint), payload=_dex_pairs_payload(mint, pair))  # phase 4
                    m.get(_pairs_url(mint), payload=_dex_pairs_payload(mint, pair))  # T+0

                workers = [
                    asyncio.create_task(
                        _worker(i, queue, http, tracker, stop, db_path=db_path)
                    )
                    for i in range(2)
                ]

                # Wait for every task_done(), then signal workers to exit.
                await queue.join()
                stop.set()
                await asyncio.gather(*workers)

            async with aiosqlite.connect(db_path) as conn:
                conn.row_factory = aiosqlite.Row

                # --- tokens --------------------------------------------------
                token_rows = await (
                    await conn.execute("SELECT mint FROM tokens ORDER BY mint")
                ).fetchall()
                assert {r["mint"] for r in token_rows} == set(_MINTS), (
                    "expected one tokens row per mint"
                )

                # --- phase_results -------------------------------------------
                assert await _count(conn, "phase_results") == 15, (
                    "expected 5 phase_results rows per token (15 total)"
                )
                phase_rows = await (
                    await conn.execute(
                        "SELECT token_mint, phase FROM phase_results ORDER BY token_mint, phase"
                    )
                ).fetchall()
                by_mint: dict[str, set[int]] = {}
                for r in phase_rows:
                    by_mint.setdefault(r["token_mint"], set()).add(r["phase"])
                assert all(phases == {1, 2, 3, 4, 5} for phases in by_mint.values()), (
                    "every token must have phase_results rows for phases 1-5"
                )

                # --- price_snapshots -----------------------------------------
                snap_rows = await (
                    await conn.execute(
                        "SELECT token_mint, interval_label, price_usd, delisted "
                        "FROM price_snapshots"
                    )
                ).fetchall()
                assert len(snap_rows) == 3, "expected one T+0 snapshot per token"
                assert all(r["interval_label"] == "T0" for r in snap_rows)
                assert all(r["delisted"] == 0 for r in snap_rows)
                assert all(r["price_usd"] == pytest.approx(0.001) for r in snap_rows)

    async def test_delisted_token_still_writes_phase_results_and_snapshot(
        self, http
    ) -> None:
        """A token whose pair is already gone when the T+0 check fires is still
        fully processed: 4 phase_results rows land and a delisted T+0 snapshot
        is written with price=0."""
        mint, pair = _MINTS[0], _PAIRS[0]

        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "delisted.db")
            await db.init_db(db_path)

            queue: asyncio.Queue = asyncio.Queue()
            stop = asyncio.Event()
            tracker = ForwardTracker(http, settings, db_path=db_path)

            await queue.put(RawToken(mint=mint, pair_address=pair,
                                     liquidity_usd=50_000.0, mcap_usd=200_000.0))

            with aioresponses() as m:
                m.get(_rugcheck_url(mint), payload=_clean_rugcheck(mint, pair))
                m.get(_pairs_url(mint), payload=_dex_pairs_payload(mint, pair))  # phase 4
                m.get(_pairs_url(mint), payload=[])                              # T+0: DexScreener empty
                m.get(_gecko_url(mint), status=404)                             # T+0: fallback absent → delisted

                workers = [asyncio.create_task(
                    _worker(0, queue, http, tracker, stop, db_path=db_path)
                )]
                await queue.join()
                stop.set()
                await asyncio.gather(*workers)

            async with aiosqlite.connect(db_path) as conn:
                conn.row_factory = aiosqlite.Row

                assert await _count(conn, "phase_results") == 5
                snap = (await (
                    await conn.execute("SELECT * FROM price_snapshots")
                ).fetchall())[0]
                assert dict(snap)["delisted"] == 1
                assert dict(snap)["price_usd"] == 0.0
                assert dict(snap)["interval_label"] == "T0"
