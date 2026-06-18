"""Tests for the slippage / realized-return core of validate.py."""
from __future__ import annotations

import pytest

from validate import realized_return, slippage_fill, split_index


class TestSlippage:
    def test_buy_pays_more_sell_gets_less(self) -> None:
        # $100 into a $900 pool → impact = 100/1000 = 10%.
        buy = slippage_fill(1.0, 900.0, 100.0, "buy")
        sell = slippage_fill(1.0, 900.0, 100.0, "sell")
        assert buy == pytest.approx(1.10)
        assert sell == pytest.approx(0.90)

    def test_deeper_liquidity_less_impact(self) -> None:
        thin = slippage_fill(1.0, 900.0, 100.0, "buy")
        deep = slippage_fill(1.0, 1_000_000.0, 100.0, "buy")
        assert deep < thin                      # deeper pool → smaller markup
        assert deep == pytest.approx(1.0, abs=0.001)

    def test_no_liquidity_returns_none(self) -> None:
        assert slippage_fill(1.0, 0.0, 100.0, "buy") is None
        assert slippage_fill(1.0, None, 100.0, "buy") is None
        assert slippage_fill(0.0, 1000.0, 100.0, "buy") is None


class TestRealizedReturn:
    def test_flat_price_loses_to_slippage(self) -> None:
        # Same price in and out, but slippage on both legs → a real loss.
        r = realized_return(1.0, 50_000.0, 1.0, 50_000.0, 100.0, exit_delisted=False)
        assert r is not None and r < 0          # round-trip slippage cost

    def test_gain_survives_slippage(self) -> None:
        # 3x price move dwarfs slippage on a deep pool → strongly positive.
        r = realized_return(1.0, 50_000.0, 3.0, 50_000.0, 100.0, exit_delisted=False)
        assert r is not None and r > 150

    def test_delisted_is_total_loss(self) -> None:
        r = realized_return(1.0, 50_000.0, None, None, 100.0, exit_delisted=True)
        assert r == -100.0

    def test_unfillable_entry_returns_none(self) -> None:
        assert realized_return(1.0, 0.0, 2.0, 50_000.0, 100.0, exit_delisted=False) is None


class TestSplit:
    def test_median_split(self) -> None:
        assert split_index([1, 2, 3, 4]) == 2
        assert split_index([1, 2, 3, 4, 5]) == 2
