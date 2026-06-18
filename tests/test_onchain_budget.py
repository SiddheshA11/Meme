"""Tests for budgeted, candidate-gated on-chain enrichment (HANDOFF §6).

Covers the new DB helpers (upsert/get/already-enriched/daily-count) and the
main._onchain_enrich worker step: dormant without a private RPC, candidate-only,
once-per-mint, and capped to a daily budget so a free RPC tier lasts the month.
"""
from __future__ import annotations

import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import main
from storage import db

_MINT = "OnchainMint1111111111111111111111111111111"
_SIGNALS = {
    "onchain_holder_count": 54,
    "onchain_top1_pct": 99.0,
    "onchain_top10_pct": 99.5,
    "onchain_real_top1_pct": 12.0,
    "onchain_real_top10_pct": 41.0,
    "onchain_pool_pct": 58.0,
    "onchain_real_holders_in_top": 9,
}


def _cands(passed: bool = True):
    return [SimpleNamespace(phase=4, passed=passed)]


def _settings(**over):
    base = dict(
        helius_enabled=True,
        candidate_gates=[4],
        onchain_daily_budget=300,
        solana_rpc_url="https://private.rpc",
    )
    base.update(over)
    return SimpleNamespace(**base)


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------
class TestOnchainDb:
    async def test_upsert_get_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            assert await db.onchain_already_enriched(_MINT, db_path=db_path) is False

            await db.upsert_onchain_signals(_MINT, _SIGNALS, db_path=db_path)
            row = await db.get_onchain_signals(_MINT, db_path=db_path)
            assert row["holder_count"] == 54
            assert row["raw_top10_pct"] == 99.5
            assert row["real_top10_pct"] == 41.0
            assert row["pool_pct"] == 58.0
            assert row["real_holders_in_top"] == 9
            assert row["enriched_ts"] > 0
            assert await db.onchain_already_enriched(_MINT, db_path=db_path) is True

    async def test_upsert_coalesces_partial(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            await db.upsert_onchain_signals(_MINT, _SIGNALS, db_path=db_path)
            # A later partial re-enrich must not wipe fields it omits.
            await db.upsert_onchain_signals(
                _MINT, {"onchain_holder_count": 80}, db_path=db_path
            )
            row = await db.get_onchain_signals(_MINT, db_path=db_path)
            assert row["holder_count"] == 80          # updated
            assert row["real_top10_pct"] == 41.0      # preserved

    async def test_count_since(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            for i in range(3):
                m = f"{_MINT[:-1]}{i}"
                await db.insert_token(m, db_path=db_path)
                await db.upsert_onchain_signals(m, _SIGNALS, db_path=db_path)
            assert await db.count_onchain_enriched_since(0, db_path=db_path) == 3
            # Far-future cutoff → nothing counted.
            assert await db.count_onchain_enriched_since(9_999_999_999, db_path=db_path) == 0


# ---------------------------------------------------------------------------
# Worker enrichment step
# ---------------------------------------------------------------------------
class TestOnchainEnrich:
    async def _enrich(self, db_path, results, settings, signals=_SIGNALS, mint=_MINT):
        async def _fake(*_a, **_k):
            return signals
        with patch.object(main, "settings", settings), \
             patch.object(main, "onchain_signals", _fake):
            await main._onchain_enrich(http=None, mint=mint, results=results, db_path=db_path)

    async def test_enriches_a_candidate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            await self._enrich(db_path, _cands(True), _settings())
            assert await db.onchain_already_enriched(_MINT, db_path=db_path) is True

    async def test_dormant_without_private_rpc(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            await self._enrich(db_path, _cands(True), _settings(helius_enabled=False))
            assert await db.onchain_already_enriched(_MINT, db_path=db_path) is False

    async def test_skips_non_candidate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            await self._enrich(db_path, _cands(False), _settings())  # P4 failed
            assert await db.onchain_already_enriched(_MINT, db_path=db_path) is False

    async def test_does_not_double_spend(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            calls = {"n": 0}

            async def _counting(*_a, **_k):
                calls["n"] += 1
                return _SIGNALS

            with patch.object(main, "settings", _settings()), \
                 patch.object(main, "onchain_signals", _counting):
                await main._onchain_enrich(None, _MINT, _cands(True), db_path)
                await main._onchain_enrich(None, _MINT, _cands(True), db_path)
            assert calls["n"] == 1   # second call short-circuits on already-enriched

    async def test_respects_daily_budget(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            # Pre-fill the budget (1) with an existing enrichment today.
            await db.insert_token("OTHER", db_path=db_path)
            await db.upsert_onchain_signals("OTHER", _SIGNALS, db_path=db_path)
            await db.insert_token(_MINT, db_path=db_path)
            await self._enrich(db_path, _cands(True), _settings(onchain_daily_budget=1))
            assert await db.onchain_already_enriched(_MINT, db_path=db_path) is False

    async def test_empty_signals_not_stored(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            await self._enrich(db_path, _cands(True), _settings(), signals={})
            assert await db.onchain_already_enriched(_MINT, db_path=db_path) is False
