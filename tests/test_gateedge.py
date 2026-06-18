"""Tests for the gate-edge cohort math (gateedge.py)."""
from __future__ import annotations

import pytest

from gateedge import cohort_stats, lift


class TestCohortStats:
    def test_empty(self) -> None:
        s = cohort_stats([], 50.0)
        assert s == {"n": 0, "win_rate": None, "median": None, "mean": None}

    def test_win_rate_and_central(self) -> None:
        # peaks: 100, 60, 10, -50 → 2 of 4 >= +50% → 50% win rate
        s = cohort_stats([100.0, 60.0, 10.0, -50.0], 50.0)
        assert s["n"] == 4
        assert s["win_rate"] == pytest.approx(50.0)
        assert s["median"] == pytest.approx(35.0)   # (60+10)/2
        assert s["mean"] == pytest.approx(30.0)

    def test_threshold_is_inclusive(self) -> None:
        assert cohort_stats([50.0], 50.0)["win_rate"] == pytest.approx(100.0)


class TestLift:
    def test_positive_lift(self) -> None:
        passed = cohort_stats([100.0, 100.0, -10.0], 50.0)   # 67% win
        rejected = cohort_stats([-50.0, -50.0, 100.0], 50.0)  # 33% win
        assert lift(passed, rejected) == pytest.approx(33.33, abs=0.1)

    def test_negative_lift_means_harmful(self) -> None:
        passed = cohort_stats([-50.0, -50.0], 50.0)   # 0% win
        rejected = cohort_stats([100.0, 100.0], 50.0)  # 100% win
        assert lift(passed, rejected) == pytest.approx(-100.0)

    def test_none_when_cohort_empty(self) -> None:
        passed = cohort_stats([100.0], 50.0)
        assert lift(passed, cohort_stats([], 50.0)) is None
