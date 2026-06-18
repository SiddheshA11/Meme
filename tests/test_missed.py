"""Tests for the missed-winner classifier (missed.py)."""
from __future__ import annotations

from unittest.mock import patch

from core.config import settings
from missed import classify


class TestClassify:
    """classify(verdicts) follows settings.candidate_gates (default: P4 only)."""

    def test_p4_pass_is_caught(self) -> None:
        # Only the candidate gate (P4) matters; P2/P5 are ignored here.
        assert classify({2: 0, 4: 1, 5: 0}) == "caught"

    def test_p4_reject_is_rejected(self) -> None:
        assert classify({2: 1, 4: 0, 5: 1}) == "rejected"

    def test_p4_unknown_is_missed(self) -> None:
        assert classify({2: 1, 4: None, 5: 1}) == "missed"

    def test_non_candidate_gate_verdicts_are_irrelevant(self) -> None:
        # P2 reject + P5 unknown don't change a P4-pass → still caught.
        assert classify({2: 0, 4: 1, 5: None}) == "caught"

    def test_follows_candidate_gates_config(self) -> None:
        # Revisitability: re-adding P2/P5 as gates changes the classification,
        # with no code change — the whole point of the single source of truth.
        with patch.object(settings, "candidate_gates", [2, 4, 5]):
            assert classify({2: 1, 4: 1, 5: 1}) == "caught"
            assert classify({2: 0, 4: 1, 5: 1}) == "rejected"   # hard reject wins
            assert classify({2: 1, 4: 1, 5: None}) == "missed"  # unknown, no reject
