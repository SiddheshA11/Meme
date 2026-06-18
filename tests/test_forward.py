"""Tests for tracking/forward.py — the forward price tracker / backtester core.

Covers the three required areas: scheduling, restart-recovery, and delisted
handling. All DexScreener responses are mocked via aioresponses.
"""
from __future__ import annotations

import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import aiosqlite
import pytest
import pytest_asyncio
from aioresponses import aioresponses

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from core.config import settings
from core.http import HTTPClient
from core.ratelimit import RateLimiter
from storage import db
from tracking import forward
from tracking.forward import ForwardTracker

_MINT = "TokenForward111111111111111111111111111111"
_PAIR = "PairForward1111111111111111111111111111111"
_PAIRS_URL = f"https://api.dexscreener.com/token-pairs/v1/solana/{_MINT}"
_GECKO_URL = f"https://api.geckoterminal.com/api/v2/networks/solana/tokens/{_MINT}"
_GECKO_POOLS_URL = f"https://api.geckoterminal.com/api/v2/networks/solana/tokens/{_MINT}/pools"


@pytest.fixture(autouse=True)
def _fast_limiter():
    """Unthrottle the shared market-data limiters so tests don't block.

    Also disables Helius so snapshots never make real on-chain calls,
    regardless of whether HELIUS_API_KEY is set in the environment.
    """
    fast = RateLimiter(rate=100_000, per_seconds=1.0)
    with patch("ingest.marketdata._DEFAULT_PAIRS_LIMITER", fast), \
         patch("ingest.marketdata._GECKO_LIMITER", fast), \
         patch.object(settings, "helius_api_key", ""):
        yield


@pytest_asyncio.fixture
async def http():
    client = HTTPClient()
    try:
        yield client
    finally:
        await client.close()


def _dex_pairs(*, price="0.0025", liquidity=40_000.0, marketcap=160_000.0) -> list:
    return [{
        "chainId": "solana", "dexId": "raydium", "pairAddress": _PAIR,
        "baseToken": {"address": _MINT, "name": "T", "symbol": "T"},
        "quoteToken": {"address": "So11111111111111111111111111111111111111112",
                       "name": "Wrapped SOL", "symbol": "SOL"},
        "priceUsd": price,
        "liquidity": {"usd": liquidity, "base": 1, "quote": 1},
        "marketCap": marketcap, "fdv": marketcap,
        "pairCreatedAt": 1_700_000_000_000,
    }]


async def _rows(db_path, table, mint):
    async with aiosqlite.connect(db_path) as conn:
        conn.row_factory = aiosqlite.Row
        col = "token_mint"
        cur = await conn.execute(f"SELECT * FROM {table} WHERE {col} = ? ORDER BY id", (mint,))
        return [dict(r) for r in await cur.fetchall()]


# ---------------------------------------------------------------------------
# Scheduling
# ---------------------------------------------------------------------------

class TestHolderFetchGating:
    """should_fetch_holders caps Helius calls to the early checkpoints."""

    def _cfg(self, enabled: bool, max_secs: int = 3600):
        return SimpleNamespace(
            helius_enabled=enabled,
            helius_holder_max_secs=max_secs,
            interval_labels={60: "1m", 300: "5m", 3600: "1h", 7200: "2h", 86400: "24h"},
        )

    def test_disabled_never_fetches(self) -> None:
        assert forward.should_fetch_holders("T0", self._cfg(False)) is False
        assert forward.should_fetch_holders("1m", self._cfg(False)) is False

    def test_t0_and_early_checkpoints_fetch(self) -> None:
        cfg = self._cfg(True, max_secs=3600)
        assert forward.should_fetch_holders("T0", cfg) is True   # 0s
        assert forward.should_fetch_holders("1m", cfg) is True   # 60s
        assert forward.should_fetch_holders("1h", cfg) is True   # 3600s (inclusive)

    def test_late_checkpoints_skipped(self) -> None:
        cfg = self._cfg(True, max_secs=3600)
        assert forward.should_fetch_holders("2h", cfg) is False   # 7200s
        assert forward.should_fetch_holders("24h", cfg) is False  # 86400s

    def test_unknown_label_skipped(self) -> None:
        assert forward.should_fetch_holders("bogus", self._cfg(True)) is False


class TestScheduling:
    async def test_schedule_token_creates_checks_and_t0_snapshot(self, http) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, source="dexscreener", db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)
            first_seen = 1_000_000

            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=_dex_pairs())   # T+0 baseline fetch
                await tracker.schedule_token(_MINT, first_seen_ts=first_seen)

            # One scheduled_checks row per configured interval, with correct due_ts.
            checks = await _rows(db_path, "scheduled_checks", _MINT)
            assert len(checks) == len(settings.forward_check_intervals)
            by_label = {c["interval_label"]: c for c in checks}
            for secs in settings.forward_check_intervals:
                label = settings.interval_labels[secs]
                assert by_label[label]["due_ts"] == first_seen + secs
                assert by_label[label]["interval_secs"] == secs
                assert by_label[label]["status"] == "pending"

            # T+0 baseline snapshot captured at ingestion.
            snaps = await _rows(db_path, "price_snapshots", _MINT)
            assert len(snaps) == 1
            assert snaps[0]["interval_label"] == "T0"
            assert snaps[0]["price_usd"] == pytest.approx(0.0025)
            assert snaps[0]["delisted"] == 0

    async def test_schedule_token_is_idempotent(self, http) -> None:
        """Re-scheduling the same token does not duplicate checks."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)

            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=_dex_pairs())
                m.get(_PAIRS_URL, payload=_dex_pairs())
                await tracker.schedule_token(_MINT, first_seen_ts=1_000_000)
                await tracker.schedule_token(_MINT, first_seen_ts=1_000_000)

            checks = await _rows(db_path, "scheduled_checks", _MINT)
            assert len(checks) == len(settings.forward_check_intervals)

    async def test_t0_uses_discovery_hint_without_pools_call(self, http) -> None:
        """Price-but-no-liquidity at T0 + a hint → hint fills liquidity, no API call.

        No _GECKO_POOLS_URL mock is registered: if the pools endpoint were hit,
        aioresponses would raise. Passing proves the free hint short-circuits it.
        """
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)

            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=_dex_pairs(liquidity=None))
                await tracker.schedule_token(
                    _MINT, first_seen_ts=1_000_000, hint_liquidity=4321.0
                )

            snaps = await _rows(db_path, "price_snapshots", _MINT)
            assert snaps[0]["interval_label"] == "T0"
            assert snaps[0]["liquidity_usd"] == pytest.approx(4321.0)

    async def test_t0_backfills_from_pools_when_no_hint(self, http) -> None:
        """Price-but-no-liquidity at T0 with no hint → one pools lookup fills it."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)

            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=_dex_pairs(liquidity=None))
                m.get(_GECKO_POOLS_URL, payload={
                    "data": [{"attributes": {"reserve_in_usd": "7777.0"}}]
                })
                await tracker.schedule_token(_MINT, first_seen_ts=1_000_000)

            snaps = await _rows(db_path, "price_snapshots", _MINT)
            assert snaps[0]["liquidity_usd"] == pytest.approx(7777.0)

    async def test_t0_skips_backfill_when_liquidity_present(self, http) -> None:
        """Live liquidity present → no backfill; the hint is ignored.

        No pools mock registered, so any pools call would raise.
        """
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)

            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=_dex_pairs(liquidity=40_000.0))
                await tracker.schedule_token(
                    _MINT, first_seen_ts=1_000_000, hint_liquidity=4321.0
                )

            snaps = await _rows(db_path, "price_snapshots", _MINT)
            assert snaps[0]["liquidity_usd"] == pytest.approx(40_000.0)

    async def test_1m_backfills_and_writes_back_to_t0(self, http) -> None:
        """T0 captured null → the 1m check spends a pools call (reserve has now
        indexed), records it on the 1m row, and writes it back onto the T0 row."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            # A prior T0 snapshot that captured no liquidity (the common case).
            await db.insert_snapshot(_MINT, "T0", price_usd=0.0025,
                                     liquidity_usd=None, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)
            await db.schedule_check(_MINT, "1m", 60, due_ts=_now_minus(10), created_ts=_now_minus(10)-60, db_path=db_path)

            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=_dex_pairs(liquidity=None))
                m.get(_GECKO_POOLS_URL, payload={
                    "data": [{"attributes": {"reserve_in_usd": "5150.0"}}]
                })
                handled = await tracker._tick()

            assert handled == 1
            snaps = await _rows(db_path, "price_snapshots", _MINT)
            by_label = {s["interval_label"]: s for s in snaps}
            assert by_label["1m"]["liquidity_usd"] == pytest.approx(5150.0)
            assert by_label["T0"]["liquidity_usd"] == pytest.approx(5150.0)  # written back

    async def test_1m_skips_pools_when_t0_already_has_liquidity(self, http) -> None:
        """When the free hint already filled T0, the 1m check makes no pools call.

        No pools mock is registered, so any pools call would raise.
        """
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            await db.insert_snapshot(_MINT, "T0", price_usd=0.0025,
                                     liquidity_usd=5000.0, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)
            await db.schedule_check(_MINT, "1m", 60, due_ts=_now_minus(10), created_ts=_now_minus(10)-60, db_path=db_path)

            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=_dex_pairs(liquidity=None))
                handled = await tracker._tick()

            assert handled == 1
            snaps = await _rows(db_path, "price_snapshots", _MINT)
            by_label = {s["interval_label"]: s for s in snaps}
            assert by_label["T0"]["liquidity_usd"] == pytest.approx(5000.0)  # untouched

    async def test_late_interval_never_backfills_liquidity(self, http) -> None:
        """Backfill is confined to T0 and the 1m follow-up — a 5m check makes no
        pools call. No pools mock registered; a call would raise."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            await db.insert_snapshot(_MINT, "T0", price_usd=0.0025,
                                     liquidity_usd=None, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)
            await db.schedule_check(_MINT, "5m", 300, due_ts=_now_minus(10), created_ts=_now_minus(10)-300, db_path=db_path)

            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=_dex_pairs(liquidity=None))
                handled = await tracker._tick()

            assert handled == 1
            snaps = await _rows(db_path, "price_snapshots", _MINT)
            by_label = {s["interval_label"]: s for s in snaps}
            assert not by_label["5m"]["liquidity_usd"]  # no backfill off T0/1m

    async def test_snapshot_skips_when_providers_unreachable(self, http) -> None:
        """Transient API failure (429) must NOT write a delisted row — the
        false-delist bug. The snapshot is skipped entirely (honest gap)."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)

            with patch("core.http._BASE_DELAY", 0.0), aioresponses() as m:
                m.get(_PAIRS_URL, status=429, repeat=True)
                m.get(_GECKO_URL, status=429, repeat=True)
                await tracker.schedule_token(_MINT, first_seen_ts=1_000_000)

            snaps = await _rows(db_path, "price_snapshots", _MINT)
            assert snaps == []  # no row at all — NOT a delisted=1 price=0 row
            # forward checks are still scheduled despite the skipped T0 baseline.
            checks = await _rows(db_path, "scheduled_checks", _MINT)
            assert len(checks) == len(settings.forward_check_intervals)

    async def test_genuine_absence_still_records_delisted(self, http) -> None:
        """Provider REACHED and token absent (empty + 404) → still a real
        delisted snapshot. We only suppress transient-failure delistings."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)

            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=[])     # reached, empty = absent
                m.get(_GECKO_URL, status=404)     # reached, not found = absent
                await tracker.schedule_token(_MINT, first_seen_ts=1_000_000)

            snaps = await _rows(db_path, "price_snapshots", _MINT)
            assert len(snaps) == 1
            assert snaps[0]["interval_label"] == "T0"
            assert snaps[0]["delisted"] == 1

    async def test_single_delist_keeps_remaining_checks_pending(self, http) -> None:
        """ONE confirmed delist must NOT cancel remaining checks — it can be a
        transient indexing blip. Cancellation needs a second consecutive delist."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            # one due check (will run + delist) and one future check (must survive)
            await db.schedule_check(_MINT, "5m", 300, due_ts=_now_minus(10),
                                    created_ts=_now_minus(10) - 300, db_path=db_path)
            await db.schedule_check(_MINT, "15m", 900, due_ts=_now_plus(3600),
                                    created_ts=_now_minus(10) - 900, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)
            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=[], repeat=True)     # reached, absent
                m.get(_GECKO_URL, status=404, repeat=True)
                await tracker._tick()
            checks = {c["interval_label"]: c["status"]
                      for c in await _rows(db_path, "scheduled_checks", _MINT)}
            assert checks["5m"] == "done"        # ran (first delist)
            assert checks["15m"] == "pending"    # NOT cancelled — only one delist

    async def test_two_consecutive_delists_cancel_remaining_checks(self, http) -> None:
        """A token confirmed delisted TWICE in a row is dead → cancel its remaining
        checks so we stop spending API calls re-confirming price=0."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            # prior confirmed delist already on record (e.g. the T0 reading)
            await db.insert_snapshot(_MINT, "T0", price_usd=0.0, liquidity_usd=0.0,
                                     mcap_usd=0.0, delisted=True, db_path=db_path)
            await db.schedule_check(_MINT, "5m", 300, due_ts=_now_minus(10),
                                    created_ts=_now_minus(10) - 300, db_path=db_path)
            await db.schedule_check(_MINT, "15m", 900, due_ts=_now_plus(3600),
                                    created_ts=_now_minus(10) - 900, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)
            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=[], repeat=True)
                m.get(_GECKO_URL, status=404, repeat=True)
                await tracker._tick()
            checks = {c["interval_label"]: c["status"]
                      for c in await _rows(db_path, "scheduled_checks", _MINT)}
            assert checks["5m"] == "done"         # ran (second consecutive delist)
            assert checks["15m"] == "cancelled"   # remaining checks cancelled

    async def test_due_check_executes_and_writes_snapshot(self, http) -> None:
        """A check whose due_ts has arrived is run by a tick and marked done."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            # A check that came due 10s ago (within default grace).
            await db.schedule_check(_MINT, "1m", 60, due_ts=_now_minus(10), created_ts=_now_minus(10)-60, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)

            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=_dex_pairs(price="0.0099"))
                handled = await tracker._tick()

            assert handled == 1
            checks = await _rows(db_path, "scheduled_checks", _MINT)
            assert checks[0]["status"] == "done"
            snaps = await _rows(db_path, "price_snapshots", _MINT)
            assert len(snaps) == 1
            assert snaps[0]["interval_label"] == "1m"
            assert snaps[0]["price_usd"] == pytest.approx(0.0099)
            assert snaps[0]["delisted"] == 0

    async def test_not_yet_due_check_is_not_run(self, http) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            await db.schedule_check(_MINT, "24h", 86400, due_ts=_now_plus(3600), created_ts=_now_plus(3600)-86400, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)

            handled = await tracker._tick()   # nothing due → no HTTP call needed
            assert handled == 0
            checks = await _rows(db_path, "scheduled_checks", _MINT)
            assert checks[0]["status"] == "pending"
            assert await _rows(db_path, "price_snapshots", _MINT) == []


# ---------------------------------------------------------------------------
# Restart recovery
# ---------------------------------------------------------------------------

class TestRestartRecovery:
    async def test_recover_keeps_future_and_within_grace_marks_pastgrace_missed(self, http) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)

            # Three checks simulating state before a crash:
            await db.schedule_check(_MINT, "future", 86400, due_ts=_now_plus(1000), created_ts=_now_plus(1000)-86400, db_path=db_path)
            await db.schedule_check(_MINT, "within_grace", 60, due_ts=_now_minus(30), created_ts=_now_minus(30)-60, db_path=db_path)
            await db.schedule_check(_MINT, "past_grace", 300, due_ts=_now_minus(10_000), created_ts=_now_minus(10_000)-300, db_path=db_path)

            tracker = ForwardTracker(http, settings, db_path=db_path, grace_secs=300)
            stats = await tracker.recover()

            assert stats == {"reloaded": 3, "kept": 2, "missed": 1}
            checks = {c["interval_label"]: c["status"] for c in await _rows(db_path, "scheduled_checks", _MINT)}
            assert checks["future"] == "pending"          # not yet due → re-schedulable
            assert checks["within_grace"] == "pending"    # overdue but recoverable
            assert checks["past_grace"] == "missed"       # too late to fabricate

    async def test_recovered_within_grace_check_then_runs(self, http) -> None:
        """After recovery, a still-pending overdue-within-grace check is executed."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            await db.schedule_check(_MINT, "1m", 60, due_ts=_now_minus(30), created_ts=_now_minus(30)-60, db_path=db_path)

            tracker = ForwardTracker(http, settings, db_path=db_path, grace_secs=300)
            await tracker.recover()       # leaves it pending
            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=_dex_pairs())
                await tracker._tick()     # now the loop runs it

            checks = await _rows(db_path, "scheduled_checks", _MINT)
            assert checks[0]["status"] == "done"
            assert len(await _rows(db_path, "price_snapshots", _MINT)) == 1

    async def test_past_grace_due_check_is_marked_missed_not_run(self, http) -> None:
        """The tick path also abandons past-grace checks rather than snapshotting."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            await db.schedule_check(_MINT, "5m", 300, due_ts=_now_minus(10_000), created_ts=_now_minus(10_000)-300, db_path=db_path)

            tracker = ForwardTracker(http, settings, db_path=db_path, grace_secs=300)
            # No aioresponses mock: if it tried to fetch, the test would error.
            handled = await tracker._tick()

            assert handled == 1
            checks = await _rows(db_path, "scheduled_checks", _MINT)
            assert checks[0]["status"] == "missed"
            assert await _rows(db_path, "price_snapshots", _MINT) == []  # no snapshot written


# ---------------------------------------------------------------------------
# Delisted handling
# ---------------------------------------------------------------------------

class TestDelistedHandling:
    async def test_empty_pairs_response_records_delisted_snapshot(self, http) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            await db.schedule_check(_MINT, "1h", 3600, due_ts=_now_minus(5), created_ts=_now_minus(5)-3600, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)

            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=[])      # DexScreener: no data
                m.get(_GECKO_URL, status=404)      # GeckoTerminal fallback: also absent
                await tracker._tick()

            snaps = await _rows(db_path, "price_snapshots", _MINT)
            assert len(snaps) == 1
            assert snaps[0]["delisted"] == 1
            assert snaps[0]["price_usd"] == 0.0
            assert snaps[0]["liquidity_usd"] == 0.0
            assert snaps[0]["mcap_usd"] == 0.0
            # The check is still considered handled (done), not failed.
            checks = await _rows(db_path, "scheduled_checks", _MINT)
            assert checks[0]["status"] == "done"

    async def test_persistent_5xx_does_not_delist_and_check_stays_pending(self, http) -> None:
        """Persistent 5xx (transient, after retries) must NOT be recorded as a
        delisting — it's 'couldn't judge'. No row is written and the check is
        left pending so a later tick can retry it within grace."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            await db.schedule_check(_MINT, "1h", 3600, due_ts=_now_minus(5), created_ts=_now_minus(5)-3600, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)

            with patch("core.http._BASE_DELAY", 0.0), aioresponses() as m:
                m.get(_PAIRS_URL, status=500, repeat=True)
                m.get(_GECKO_URL, status=500, repeat=True)  # fallback also unreachable
                await tracker._tick()

            snaps = await _rows(db_path, "price_snapshots", _MINT)
            assert snaps == []                       # no fabricated delisting
            checks = await _rows(db_path, "scheduled_checks", _MINT)
            assert checks[0]["status"] == "pending"  # left for retry, not done

    async def test_t0_snapshot_delisted_if_already_gone(self, http) -> None:
        """Even the T+0 baseline degrades gracefully to a delisted row."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)

            with aioresponses() as m:
                m.get(_PAIRS_URL, payload=[])
                m.get(_GECKO_URL, status=404)      # fallback also absent → genuinely delisted
                await tracker.schedule_token(_MINT, first_seen_ts=1_000_000)

            snaps = await _rows(db_path, "price_snapshots", _MINT)
            assert len(snaps) == 1
            assert snaps[0]["interval_label"] == "T0"
            assert snaps[0]["delisted"] == 1


# ---------------------------------------------------------------------------
# Small time helpers (kept at module end for readability)
# ---------------------------------------------------------------------------

def _now_minus(secs: int) -> int:
    return int(time.time()) - secs


def _now_plus(secs: int) -> int:
    return int(time.time()) + secs


# ---------------------------------------------------------------------------
# Prefetched (batch) snapshot fast-path — no per-mint HTTP call
# ---------------------------------------------------------------------------
class TestPrefetchedSnapshot:
    async def test_prefetched_writes_row_without_http(self, http) -> None:
        """A batch-resolved hit is written WITHOUT a single-mint resolve.

        aioresponses with no registered mocks raises on any HTTP call, so this
        passing proves the prefetch short-circuits the network path.
        """
        from ingest.marketdata import MarketData
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)
            md = MarketData(price_usd=0.005, liquidity_usd=12_000.0,
                            mcap_usd=50_000.0, source="dexscreener")
            with aioresponses():  # no mocks → any HTTP call would raise
                wrote = await tracker._snapshot(_MINT, "5m", prefetched=md)
            assert wrote is True
            snaps = await _rows(db_path, "price_snapshots", _MINT)
            assert len(snaps) == 1
            assert snaps[0]["price_usd"] == pytest.approx(0.005)
            assert snaps[0]["liquidity_usd"] == pytest.approx(12_000.0)
            assert snaps[0]["delisted"] == 0
            await db.close_db(db_path)


class TestTradingFlowCapture:
    async def test_snapshot_persists_buy_sell_flow(self, http) -> None:
        """The 5min buy/sell/volume flow rides along into the snapshot row."""
        from ingest.marketdata import MarketData
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, _PAIR, db_path=db_path)
            tracker = ForwardTracker(http, settings, db_path=db_path)
            md = MarketData(price_usd=0.01, liquidity_usd=9_000.0, mcap_usd=40_000.0,
                            source="dexscreener",
                            extra={"buys_m5": 3, "sells_m5": 27, "volume_m5": 1234.5})
            with aioresponses():  # no HTTP — prefetched fast path
                wrote = await tracker._snapshot(_MINT, "5m", prefetched=md)
            assert wrote is True
            snap = (await _rows(db_path, "price_snapshots", _MINT))[0]
            assert snap["buys"] == 3
            assert snap["sells"] == 27           # sells >> buys = a dump signature
            assert snap["volume_usd"] == pytest.approx(1234.5)
            await db.close_db(db_path)
