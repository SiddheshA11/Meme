"""Tests for the pure multi-leg simulation core of tradesim.py."""
from __future__ import annotations

import pytest

from tradesim import ScaleOutPlan, simulate_baseline, simulate_scaleout

# Deep pool everywhere so slippage is negligible and we test the EXIT LOGIC,
# not the (separately-tested) slippage maths. A few tests use thin pools on
# purpose to assert slippage actually bites.
_DEEP = 10_000_000.0


def _liqs(secs, liq=_DEEP):
    return {s: liq for s in secs}


class TestStopLoss:
    def test_stop_fires_and_cuts_loss(self) -> None:
        # Price halves by 5m → -50% move trips the -30% stop at the first
        # checkpoint that crosses it.
        prices = {0: 1.0, 60: 0.9, 300: 0.5, 1800: 0.1}
        out = simulate_scaleout(prices, _liqs(prices), 10.0,
                                ScaleOutPlan(stop_loss_pct=30.0, ladder=[]))
        assert out is not None
        # Stopped at the 5m price (-50%), not allowed to bleed to -90% at 30m.
        assert out["ret"] == pytest.approx(-50.0, abs=1.0)

    def test_no_stop_when_price_holds(self) -> None:
        prices = {0: 1.0, 60: 1.05, 1800: 1.10}
        out = simulate_scaleout(prices, _liqs(prices), 10.0,
                                ScaleOutPlan(stop_loss_pct=30.0, ladder=[], moonbag=False))
        assert out is not None and out["ret"] > 0


class TestLadder:
    def test_scales_out_at_rungs(self) -> None:
        # +60% by 5m sells half; +120% by 30m sells the next quarter; the last
        # quarter (no moonbag) is sold at the final checkpoint, also +120%.
        prices = {0: 1.0, 300: 1.6, 1800: 2.2}
        plan = ScaleOutPlan(stop_loss_pct=90.0, ladder=[(50, 0.5), (100, 0.25)],
                            moonbag=False)
        out = simulate_scaleout(prices, _liqs(prices), 10.0, plan)
        assert out is not None
        # 0.5*60% + 0.25*120% + 0.25*120% = 30 + 30 + 30 = 90%.
        assert out["ret"] == pytest.approx(90.0, abs=1.0)
        assert out["reached_2x"] is True

    def test_partial_ladder_when_only_first_rung_hit(self) -> None:
        # Only +60% reached — first rung sells half; the rest sells at the end.
        prices = {0: 1.0, 300: 1.6, 1800: 1.6}
        plan = ScaleOutPlan(stop_loss_pct=90.0, ladder=[(50, 0.5), (100, 0.25)],
                            moonbag=False)
        out = simulate_scaleout(prices, _liqs(prices), 10.0, plan)
        assert out is not None and out["ret"] == pytest.approx(60.0, abs=1.0)
        assert out["reached_2x"] is False


class TestMoonbag:
    def test_trailing_stop_exits_after_peak(self) -> None:
        # Both ladder rungs clear at the FIRST checkpoint (5m, already +150%),
        # realizing that actual price — not the +50/+100 thresholds. The moonbag
        # rides to +300% at 15m, then a -40% trail exits at 30m (+200%).
        prices = {0: 1.0, 300: 2.5, 900: 4.0, 1800: 3.0}
        plan = ScaleOutPlan(stop_loss_pct=90.0, ladder=[(50, 0.5), (100, 0.25)],
                            moonbag=True, moonbag_trail_pct=40.0, moonbag_max_secs=99999)
        out = simulate_scaleout(prices, _liqs(prices), 10.0, plan)
        assert out is not None
        # 0.5*150% + 0.25*150% + 0.25*200% = 75 + 37.5 + 50 = 162.5%.
        assert out["ret"] == pytest.approx(162.5, abs=2.0)

    def test_time_cap_forces_exit(self) -> None:
        prices = {0: 1.0, 300: 2.5, 1800: 5.0, 3600: 9.0}
        plan = ScaleOutPlan(stop_loss_pct=90.0, ladder=[(50, 0.5), (100, 0.25)],
                            moonbag=True, moonbag_trail_pct=99.0, moonbag_max_secs=1800)
        out = simulate_scaleout(prices, _liqs(prices), 10.0, plan)
        assert out is not None
        # Both rungs clear at 5m (+150%); moonbag timer starts at 5m.
        # Cap is 1800s from ladder completion → fires at secs=300+1800=2100.
        # No checkpoint at 2100, so the cap fires at the next one: 1h (+800%).
        # 0.5*150 + 0.25*150 + 0.25*800 = 312.5%.
        assert out["ret"] == pytest.approx(312.5, abs=3.0)


class TestDelisting:
    def test_delist_loses_remaining_only(self) -> None:
        # Half sold at +60%, then the token dies → the held half is a -100%.
        prices = {0: 1.0, 300: 1.6, 1800: None}
        plan = ScaleOutPlan(stop_loss_pct=90.0, ladder=[(50, 0.5)], moonbag=True)
        out = simulate_scaleout(prices, _liqs([0, 300, 1800]), 10.0, plan)
        assert out is not None and out["delisted"] is True
        # 0.5*60% + 0.5*(-100%) = 30 - 50 = -20%.
        assert out["ret"] == pytest.approx(-20.0, abs=1.0)


class TestSlippage:
    def test_thin_pool_charges_each_leg(self) -> None:
        # Flat price but a thin pool → round-trip slippage makes it a real loss.
        prices = {0: 1.0, 1800: 1.0}
        thin = {0: 2000.0, 1800: 2000.0}
        out = simulate_scaleout(prices, thin, 100.0,
                                ScaleOutPlan(stop_loss_pct=90.0, ladder=[], moonbag=False))
        assert out is not None and out["ret"] < 0


class TestGuards:
    def test_no_entry_price_returns_none(self) -> None:
        assert simulate_scaleout({0: 0.0, 300: 1.0}, _liqs([0, 300]), 10.0,
                                 ScaleOutPlan()) is None

    def test_no_later_checkpoint_returns_none(self) -> None:
        assert simulate_scaleout({0: 1.0}, _liqs([0]), 10.0, ScaleOutPlan()) is None


class TestBaseline:
    def test_fixed_horizon_exit(self) -> None:
        prices = {0: 1.0, 1800: 1.5}
        out = simulate_baseline(prices, _liqs([0, 1800]), 10.0, 1800)
        assert out is not None and out["ret"] == pytest.approx(50.0, abs=1.0)

    def test_delisted_at_exit_is_total_loss(self) -> None:
        out = simulate_baseline({0: 1.0, 1800: None}, _liqs([0, 1800]), 10.0, 1800)
        assert out is not None and out["ret"] == -100.0
