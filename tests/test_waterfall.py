"""Tests for the four-phase filtration waterfall (paper mode).

Every API response is mocked via aioresponses. The central invariant under
test: ALL four phase_results rows are persisted in EVERY scenario, including
when an early phase rejects — that rejected set is the control group.

RugCheck schema used in fixtures verified against a live report (2026-06-15):
  GET https://api.rugcheck.xyz/v1/tokens/{mint}/report
DexScreener pair schema reused from the ingest poller:
  GET https://api.dexscreener.com/token-pairs/v1/solana/{mint}
"""
from __future__ import annotations

import asyncio
import sys
import tempfile
from pathlib import Path
from unittest.mock import AsyncMock, patch

import aiosqlite
import pytest
import pytest_asyncio
from aioresponses import aioresponses

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from core.config import settings
from core.http import HTTPClient
from core.ratelimit import RateLimiter
from filters import waterfall
from filters.types import PhaseResult
from ingest.poller import RawToken
from storage import db

# ---------------------------------------------------------------------------
# Constants / sample data
# ---------------------------------------------------------------------------

_MINT = "TokenWaterfall11111111111111111111111111111"
_PAIR = "PairWaterfall111111111111111111111111111111"

_RUGCHECK_URL = f"https://api.rugcheck.xyz/v1/tokens/{_MINT}/report"
_PAIRS_URL = f"https://api.dexscreener.com/token-pairs/v1/solana/{_MINT}"
_GECKO_URL = f"https://api.geckoterminal.com/api/v2/networks/solana/tokens/{_MINT}"


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _fast_limiters():
    """Replace the module-level rate limiters with unthrottled ones.

    The production limiters are process-wide singletons; without this their
    token-bucket state would leak across tests and cause spurious blocking.
    """
    fast = RateLimiter(rate=100_000, per_seconds=1.0)
    # Disable on-chain phase 5 so tests never make real Helius calls,
    # regardless of whether HELIUS_API_KEY is set in the environment.
    with patch.object(waterfall.phase1_security, "_RUGCHECK_LIMITER", fast), \
         patch("ingest.marketdata._DEFAULT_PAIRS_LIMITER", fast), \
         patch("ingest.marketdata._GECKO_LIMITER", fast), \
         patch.object(settings, "helius_api_key", ""):
        yield


@pytest_asyncio.fixture
async def http():
    """A fresh HTTPClient, closed cleanly after the test."""
    client = HTTPClient()
    try:
        yield client
    finally:
        await client.close()


def _make_token() -> RawToken:
    return RawToken(
        mint=_MINT, pair_address=_PAIR,
        liquidity_usd=None, mcap_usd=None, source="dexscreener",
    )


def _rugcheck_report(
    *, mint_authority=None, freeze_authority=None,
    lp_locked_pct: float = 100.0, risks=None, holders=None,
) -> dict:
    """Build a RugCheck report with real field names. Defaults = clean token."""
    return {
        "mint": _MINT,
        "token": {
            "mintAuthority": mint_authority, "freezeAuthority": freeze_authority,
            "supply": 1_000_000_000, "decimals": 6, "isInitialized": True,
        },
        "mintAuthority": mint_authority,
        "freezeAuthority": freeze_authority,
        "risks": risks if risks is not None else [],
        "topHolders": holders if holders is not None else [
            {"address": "H1", "owner": "O1", "pct": 5.0, "insider": False},
            {"address": "H2", "owner": "O2", "pct": 4.0, "insider": False},
            {"address": "H3", "owner": "O3", "pct": 3.0, "insider": True},
        ],
        "markets": [{
            "pubkey": _PAIR, "marketType": "raydium",
            "lp": {"lpLocked": 1000.0, "lpUnlocked": 0.0, "lpLockedPct": lp_locked_pct},
        }],
        "score": 50, "score_normalised": 1,
    }


def _dex_pairs(*, liquidity: float = 50_000.0, marketcap=200_000.0, fdv=None,
               price="0.001") -> list:
    return [{
        "chainId": "solana", "dexId": "raydium", "pairAddress": _PAIR,
        "baseToken": {"address": _MINT, "name": "T", "symbol": "T"},
        "quoteToken": {
            "address": "So11111111111111111111111111111111111111112",
            "name": "Wrapped SOL", "symbol": "SOL",
        },
        "priceUsd": price,
        "liquidity": {"usd": liquidity, "base": 1, "quote": 1},
        "marketCap": marketcap,
        "fdv": fdv if fdv is not None else marketcap,
        "pairCreatedAt": 1_700_000_000_000,
    }]


async def _phase_rows(db_path: str, mint: str) -> list[dict]:
    """Return persisted phase_results rows (phase, passed, reason) for a mint."""
    async with aiosqlite.connect(db_path) as conn:
        conn.row_factory = aiosqlite.Row
        cur = await conn.execute(
            "SELECT phase, passed, reason FROM phase_results "
            "WHERE token_mint = ? ORDER BY phase",
            (mint,),
        )
        return [dict(r) for r in await cur.fetchall()]


def _by_phase(results: list[PhaseResult]) -> dict[int, PhaseResult]:
    return {r.phase: r for r in results}


# ---------------------------------------------------------------------------
# Scenario 1 — all-pass token
# ---------------------------------------------------------------------------

class TestAllPass:
    async def test_all_pass(self, http) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            token = _make_token()

            with aioresponses() as m:
                m.get(_RUGCHECK_URL, payload=_rugcheck_report())
                m.get(_PAIRS_URL, payload=_dex_pairs())
                results = await waterfall.run_waterfall(token, http, settings, db_path=db_path)

            by = _by_phase(results)
            assert len(results) == 5
            assert by[1].passed is True
            assert by[2].passed is True
            assert by[3].passed is None              # phase 3 is the v1 stub
            assert by[3].reason == "no smart money list yet"
            assert by[4].passed is True
            assert by[1].data["exit_phase"] is None  # no affirmative rejection
            assert by[1].data["survived_with_unknowns"] is True  # phase-3 unknown

            rows = await _phase_rows(db_path, _MINT)
            assert [r["phase"] for r in rows] == [1, 2, 3, 4, 5]
            assert rows[2]["passed"] is None         # stored as SQL NULL, not 0/1


# ---------------------------------------------------------------------------
# Scenario 2 — phase-1 fail still evaluates & persists 2/3/4
# ---------------------------------------------------------------------------

class TestPhase1Fail:
    async def test_mint_authority_not_revoked(self, http) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            token = _make_token()
            report = _rugcheck_report(mint_authority="AttackerMintAuth1111111111111111111111111")

            with aioresponses() as m:
                m.get(_RUGCHECK_URL, payload=report)
                m.get(_PAIRS_URL, payload=_dex_pairs())
                results = await waterfall.run_waterfall(token, http, settings, db_path=db_path)

            by = _by_phase(results)
            assert by[1].passed is False
            assert "mint authority not revoked" in by[1].reason
            assert by[1].data["exit_phase"] == 1

            # CRITICAL paper-mode invariant: 2/3/4 still ran and were evaluated.
            assert by[2].passed is True
            assert by[3].passed is None
            assert by[4].passed is True

            rows = await _phase_rows(db_path, _MINT)
            assert len(rows) == 5
            assert {r["phase"] for r in rows} == {1, 2, 3, 4, 5}
            assert rows[0]["passed"] == 0            # phase-1 reject persisted as 0


# ---------------------------------------------------------------------------
# Scenario 3 — phase-1 unindexed (T+0)
# ---------------------------------------------------------------------------

class TestPhase1Unindexed:
    async def test_unindexed_returns_none_with_retry(self, http) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            token = _make_token()

            with aioresponses() as m:
                m.get(_RUGCHECK_URL, status=404)  # not indexed (non-retryable)
                m.get(_PAIRS_URL, payload=_dex_pairs())
                results = await waterfall.run_waterfall(token, http, settings, db_path=db_path)

            by = _by_phase(results)
            assert by[1].passed is None
            assert by[1].reason == "unindexed/incomplete - retry pending"
            assert by[1].data["needs_retry"] is True
            # Phase 2 reuses the cached miss → also unknown, no second HTTP call.
            assert by[2].passed is None
            assert by[1].data["exit_phase"] is None
            assert by[1].data["survived_with_unknowns"] is True

            rows = await _phase_rows(db_path, _MINT)
            assert len(rows) == 5


# ---------------------------------------------------------------------------
# Scenario 4 — timeout on phase 4
# ---------------------------------------------------------------------------

class TestPhase4Timeout:
    async def test_phase4_timeout_does_not_stall_pipeline(self, http) -> None:
        async def _slow_check(token, http_, cfg):
            await asyncio.sleep(5)  # longer than the (patched) phase timeout
            return PhaseResult(4, True, "should never return", {})

        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            token = _make_token()

            with aioresponses() as m:
                m.get(_RUGCHECK_URL, payload=_rugcheck_report())
                with patch.object(waterfall, "_PHASE_TIMEOUT", 0.1), \
                     patch("filters.phase4_liquidity.check", _slow_check):
                    results = await waterfall.run_waterfall(token, http, settings, db_path=db_path)

            by = _by_phase(results)
            assert by[4].passed is None
            assert by[4].reason == "timeout"
            assert by[1].passed is True  # pipeline completed despite phase-4 stall
            assert by[2].passed is True

            rows = await _phase_rows(db_path, _MINT)
            assert len(rows) == 5


# ---------------------------------------------------------------------------
# Scenario 5 — phase 4 zero market cap (no divide-by-zero)
# ---------------------------------------------------------------------------

class TestPhase4ZeroMcap:
    async def test_zero_mcap_returns_none_no_crash(self, http) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            token = _make_token()

            with aioresponses() as m:
                m.get(_RUGCHECK_URL, payload=_rugcheck_report())
                m.get(_PAIRS_URL, payload=_dex_pairs(marketcap=0.0, fdv=0.0))
                results = await waterfall.run_waterfall(token, http, settings, db_path=db_path)

            by = _by_phase(results)
            assert by[4].passed is None
            assert by[4].reason == "missing/zero liquidity or mcap"
            assert by[4].data["mcap_usd"] == 0.0
            assert by[4].data["ratio"] is None   # never computed → no ZeroDivisionError

            rows = await _phase_rows(db_path, _MINT)
            assert len(rows) == 5


# ---------------------------------------------------------------------------
# Scenario 6 — all four rows persisted in EVERY scenario (incl. failures)
# ---------------------------------------------------------------------------

class TestAlwaysPersistsFourRows:
    async def test_every_scenario_writes_four_rows(self, http) -> None:
        scenarios = {
            "all_pass": lambda m: (
                m.get(_RUGCHECK_URL, payload=_rugcheck_report()),
                m.get(_PAIRS_URL, payload=_dex_pairs()),
            ),
            "phase1_reject": lambda m: (
                m.get(_RUGCHECK_URL, payload=_rugcheck_report(freeze_authority="X")),
                m.get(_PAIRS_URL, payload=_dex_pairs()),
            ),
            "phase2_reject": lambda m: (
                m.get(_RUGCHECK_URL, payload=_rugcheck_report(
                    holders=[{"address": "Whale", "owner": "W", "pct": 95.0, "insider": False}],
                )),
                m.get(_PAIRS_URL, payload=_dex_pairs()),
            ),
            "phase4_reject": lambda m: (
                m.get(_RUGCHECK_URL, payload=_rugcheck_report()),
                m.get(_PAIRS_URL, payload=_dex_pairs(liquidity=100.0, marketcap=1_000_000.0)),
            ),
            "rugcheck_500": lambda m: (
                [m.get(_RUGCHECK_URL, status=500) for _ in range(5)],
                m.get(_PAIRS_URL, payload=_dex_pairs()),
            ),
            "dex_down": lambda m: (
                m.get(_RUGCHECK_URL, payload=_rugcheck_report()),
                [m.get(_PAIRS_URL, status=500) for _ in range(5)],
                m.get(_GECKO_URL, status=404),  # fallback also down → phase4 unknown
            ),
        }
        # Patch retry backoff sleeps to no-ops so the 500-retry scenarios are fast.
        with patch("asyncio.sleep", new_callable=AsyncMock):
            for name, configure in scenarios.items():
                with tempfile.TemporaryDirectory() as tmp:
                    db_path = str(Path(tmp) / f"{name}.db")
                    await db.init_db(db_path)
                    token = _make_token()
                    with aioresponses() as m:
                        configure(m)
                        await waterfall.run_waterfall(token, http, settings, db_path=db_path)
                    rows = await _phase_rows(db_path, _MINT)
                    assert len(rows) == 5, f"scenario {name}: expected 5 rows, got {len(rows)}"
                    assert {r["phase"] for r in rows} == {1, 2, 3, 4, 5}, f"scenario {name}"

    async def test_phase2_reject_sets_exit_phase_2(self, http) -> None:
        """Clean phase 1 but concentrated holders → exit_phase=2, all rows kept."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            token = _make_token()
            with aioresponses() as m:
                m.get(_RUGCHECK_URL, payload=_rugcheck_report(
                    holders=[{"address": "Whale", "owner": "W", "pct": 95.0, "insider": True}],
                ))
                m.get(_PAIRS_URL, payload=_dex_pairs())
                results = await waterfall.run_waterfall(token, http, settings, db_path=db_path)

            by = _by_phase(results)
            assert by[1].passed is True
            assert by[2].passed is False
            assert by[2].data["exit_phase"] == 2
            # cluster_score recorded (insider proxy) but never gates.
            assert "cluster_score" in by[2].data
            assert by[2].data["cluster_method"] == "insider_ratio_v1"

            rows = await _phase_rows(db_path, _MINT)
            assert len(rows) == 5
