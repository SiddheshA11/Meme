"""Tests for the entry/exit simulation core (strategy.py).

Only the pure simulation functions are tested — they hold the logic that
matters; the DB loading and reporting are thin glue.
"""
from __future__ import annotations

import pytest

from strategy import simulate_hold, simulate_holder_stall, simulate_tpsl

# A price path: horizon-seconds → price (None = delisted at that checkpoint).
# T0=1.0, rises to 2.0 @1m, 1.5 @5m, 0.5 @1h.
_PATH = {0: 1.0, 60: 2.0, 300: 1.5, 3600: 0.5}


class TestHold:
    def test_entry_t0_exit_gain(self) -> None:
        assert simulate_hold(_PATH, 0, 60) == pytest.approx(100.0)   # 1.0→2.0

    def test_entry_t0_exit_loss(self) -> None:
        assert simulate_hold(_PATH, 0, 3600) == pytest.approx(-50.0)  # 1.0→0.5

    def test_later_entry(self) -> None:
        # Enter at 1m (2.0), exit at 5m (1.5) → -25%
        assert simulate_hold(_PATH, 60, 300) == pytest.approx(-25.0)

    def test_delisted_exit_is_total_loss(self) -> None:
        path = {0: 1.0, 60: None}
        assert simulate_hold(path, 0, 60) == -100.0

    def test_no_entry_price_returns_none(self) -> None:
        assert simulate_hold({0: 0.0, 60: 2.0}, 0, 60) is None
        assert simulate_hold({60: 2.0}, 0, 60) is None

    def test_missing_exit_returns_none(self) -> None:
        assert simulate_hold(_PATH, 0, 999) is None


class TestTpSl:
    def test_take_profit_fires_at_first_crossing(self) -> None:
        # +50% TP: first checkpoint >= +50% is 1m (+100%) → realizes actual +100%.
        assert simulate_tpsl(_PATH, 0, tp=50.0, sl=90.0) == pytest.approx(100.0)

    def test_stop_loss_fires(self) -> None:
        # Path dips: 1.0 → 0.8 (-20%) → 0.4 (-60%). SL 30% triggers at -60% checkpoint.
        path = {0: 1.0, 60: 0.8, 300: 0.4}
        assert simulate_tpsl(path, 0, tp=200.0, sl=30.0) == pytest.approx(-60.0)

    def test_no_trigger_sells_at_last(self) -> None:
        # Never hits +200% or -30%: 1.0→1.1→1.2 → sells at last (+20%).
        path = {0: 1.0, 60: 1.1, 300: 1.2}
        assert simulate_tpsl(path, 0, tp=200.0, sl=30.0) == pytest.approx(20.0)

    def test_delisted_is_total_loss(self) -> None:
        path = {0: 1.0, 60: 1.1, 300: None}
        assert simulate_tpsl(path, 0, tp=200.0, sl=90.0) == -100.0

    def test_no_later_points_returns_none(self) -> None:
        assert simulate_tpsl({0: 1.0}, 0, tp=50.0, sl=50.0) is None

    def test_tp_before_sl_when_both_would_cross_later(self) -> None:
        # +100% at 1m should fire TP before any later stop-loss.
        assert simulate_tpsl(_PATH, 0, tp=50.0, sl=30.0) == pytest.approx(100.0)


class TestHolderStall:
    # prices rise then fall; holder trajectory drives the exit.
    _PRICES = {0: 1.0, 60: 1.5, 300: 2.0, 900: 1.0}

    def test_exits_when_holders_stall(self) -> None:
        # holders 10→20→20 (flat at 300s) → exit at 300s price (2.0) = +100%
        holders = {0: 10, 60: 20, 300: 20, 900: 25}
        assert simulate_holder_stall(self._PRICES, holders, 0) == pytest.approx(100.0)

    def test_exits_on_holder_decline(self) -> None:
        # holders drop at 60s → exit at 60s (+50%)
        holders = {0: 10, 60: 8, 300: 5}
        assert simulate_holder_stall(self._PRICES, holders, 0) == pytest.approx(50.0)

    def test_holds_to_last_if_never_stalls(self) -> None:
        # holders keep growing → no stall → exit at last checkpoint (900s → +0%)
        holders = {0: 10, 60: 20, 300: 30, 900: 40}
        assert simulate_holder_stall(self._PRICES, holders, 0) == pytest.approx(0.0)

    def test_delisted_is_total_loss(self) -> None:
        prices = {0: 1.0, 60: None}
        assert simulate_holder_stall(prices, {0: 10, 60: 5}, 0) == -100.0

    def test_no_holder_data_falls_back_to_last(self) -> None:
        # no holder readings after entry → can't judge stall → last checkpoint
        assert simulate_holder_stall(self._PRICES, {0: 10}, 0) == pytest.approx(0.0)
