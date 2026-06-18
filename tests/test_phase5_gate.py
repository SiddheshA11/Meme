"""Tests for phase 5 as a gate (on-chain holder-count floor)."""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from filters import phase5_onchain

_MINT = "Phase5Mint11111111111111111111111111111111"


def _cfg(enabled: bool, floor: int = 10, enrich_in_waterfall: bool = True) -> SimpleNamespace:
    # Gate-logic tests run with enrich_in_waterfall=True so P5 actually calls the
    # RPC and applies the holder floor. In production the flag is False (the
    # budgeted worker step enriches instead) — covered by test_deferred_*.
    return SimpleNamespace(
        helius_enabled=enabled,
        min_onchain_holders=floor,
        onchain_enrich_in_waterfall=enrich_in_waterfall,
        helius_rpc_url="https://x",
        helius_api_key="k" if enabled else "",
    )


async def _run(signals, cfg):
    token = SimpleNamespace(mint=_MINT)

    async def _fake(*_a, **_k):
        return signals

    with patch.object(phase5_onchain, "onchain_signals", _fake):
        return await phase5_onchain.check(token, None, cfg)


class TestPhase5Gate:
    async def test_disabled_is_none(self) -> None:
        r = await _run({}, _cfg(False))
        assert r.passed is None and "disabled" in r.reason

    async def test_no_holder_data_is_none_but_records(self) -> None:
        r = await _run({"onchain_top1_pct": 80.0}, _cfg(True))
        assert r.passed is None
        assert r.data == {"onchain_top1_pct": 80.0}   # still recorded

    async def test_above_floor_passes(self) -> None:
        r = await _run({"onchain_holder_count": 54, "onchain_top10_pct": 90.0}, _cfg(True, 10))
        assert r.passed is True
        assert r.data["onchain_holder_count"] == 54     # signals still recorded

    async def test_below_floor_fails(self) -> None:
        r = await _run({"onchain_holder_count": 7}, _cfg(True, 10))
        assert r.passed is False
        assert "7 holders < 10" in r.reason

    async def test_floor_zero_disables_gate(self) -> None:
        """min_onchain_holders=0 → any token with data passes (recalibration off-switch)."""
        r = await _run({"onchain_holder_count": 0}, _cfg(True, 0))
        assert r.passed is True

    async def test_deferred_when_not_enrich_in_waterfall(self) -> None:
        """Default mode: P5 does NOT call the RPC — returns passed=None 'deferred'.
        Even with rich signals available, the gate must not spend a per-token call;
        the budgeted worker step owns enrichment."""
        called = False

        async def _fake(*_a, **_k):
            nonlocal called
            called = True
            return {"onchain_holder_count": 54}

        token = SimpleNamespace(mint=_MINT)
        cfg = _cfg(True, 10, enrich_in_waterfall=False)
        with patch.object(phase5_onchain, "onchain_signals", _fake):
            r = await phase5_onchain.check(token, None, cfg)
        assert r.passed is None
        assert "deferred" in r.reason
        assert called is False        # RPC never invoked
