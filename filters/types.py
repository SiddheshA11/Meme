"""Shared types for the filtration waterfall.

The defining design decision of this scanner is that ``passed`` is
*tri-state*. See ``PhaseResult`` below.
"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class PhaseResult:
    """Outcome of a single filter phase for a single token.

    ``passed`` is tri-state and this is load-bearing:

      * ``True``  — the phase affirmatively PASSED (condition met).
      * ``False`` — the phase affirmatively REJECTED (condition violated).
      * ``None``  — UNKNOWN: we could not determine the answer (missing data,
        API failure, timeout, or a not-yet-built phase).

    ``None`` is a first-class state, NOT an error and NOT a synonym for
    failure. It must never be coerced to True or False. A token with a
    ``None`` result "survives" that gate by not being affirmatively rejected,
    but the unknown is recorded so analysis can treat it separately.
    """

    phase: int                 # 1-4
    passed: bool | None        # True=pass, False=reject, None=unknown
    reason: str                # human-readable explanation
    data: dict = field(default_factory=dict)  # raw extracted values for analysis
