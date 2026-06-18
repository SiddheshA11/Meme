"""The entry/exit plan and its pure exit-decision core.

One definition of the scale-out plan, shared by both the offline simulator
(``tradesim.py``) and the live shadow trader (``trading/shadow.py``) so they can
never drift apart — what we validate is exactly what we trade.

``evaluate_exit`` is the heart of the exit logic and is deliberately PURE: given
the current return, the high-water mark, how long we've held, and which ladder
rungs are already taken, it decides what to sell *now*. No I/O, no clock, no
quotes — so it is exhaustively unit-testable, and the live loop and the backtest
share the same decisions.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class ScaleOutPlan:
    """A full entry/exit plan, expressed as fractions of the ORIGINAL position.

    ladder: ascending (gain_pct, fraction) rungs — e.g. (50, 0.5) sells half
            once price is +50%. Fractions need not sum to 1; whatever is left
            after the last rung is the moonbag.
    stop_loss_pct: dump the entire remaining position if price falls this far.
    moonbag: if True the leftover rides with a trailing stop + time cap;
             if False the leftover is sold as soon as the ladder is complete.
    """

    stop_loss_pct: float = 30.0
    ladder: list[tuple[float, float]] = field(
        default_factory=lambda: [(50.0, 0.5), (100.0, 0.25)]
    )
    break_even_after_rung: Optional[int] = None
    moonbag: bool = True
    moonbag_trail_pct: float = 40.0
    moonbag_max_secs: int = 3600  # beyond this the median return goes deeply negative
    stagnation_max_secs: int = 1800  # if no rungs hit by this time, dump the position


def evaluate_exit(
    plan: ScaleOutPlan,
    ret_pct: float,
    peak_pct: float,
    held_secs: float,
    moonbag_secs: float,
    rungs_done: set[int],
) -> tuple[list[int], Optional[str]]:
    """Decide what to sell right now for a position at ``ret_pct``.

    Returns ``(newly_triggered_rung_indices, terminal_reason)``:
      * newly_triggered_rung_indices — ladder rungs (indices into the ascending
        ladder) that cross their threshold this evaluation and are not already
        taken; the caller sells each rung's fraction of the ORIGINAL position.
      * terminal_reason — when set, the caller sells ALL remaining tokens and
        closes the position. One of: ``"stop"`` (hard stop hit), ``"trail"``
        (moonbag trailing stop), ``"timecap"`` (moonbag held too long), or
        ``"exit_remainder"`` (ladder complete and moonbag disabled).

    ``held_secs`` — seconds elapsed since the position was OPENED. Used to
    enforce the stagnation timeout.

    ``moonbag_secs`` — seconds elapsed since the LADDER COMPLETED (i.e. since
    the last rung was triggered). Pass 0 while the ladder is still in progress;
    the timecap only fires once all rungs are taken.

    Priority: a hard stop overrides everything (losers cut fast). Otherwise the
    ladder is evaluated, and the moonbag rules apply only once every rung is
    taken (the leftover IS the moonbag).
    """
    # 1) Hard stop — sell everything, ignore the ladder.
    active_stop_pct = plan.stop_loss_pct
    if plan.break_even_after_rung is not None and plan.break_even_after_rung in rungs_done:
        active_stop_pct = 0.0

    if ret_pct <= -active_stop_pct:
        return [], "stop"

    # 1.5) Stagnation timeout — if we've held too long without hitting ANY profit rung, dump.
    if not rungs_done and held_secs >= plan.stagnation_max_secs:
        return [], "stagnation"

    ladder = sorted(plan.ladder)
    new_rungs = [
        i for i, (gain, _frac) in enumerate(ladder)
        if i not in rungs_done and ret_pct >= gain
    ]

    taken = rungs_done | set(new_rungs)
    ladder_complete = len(taken) >= len(ladder)
    if not ladder_complete:
        return new_rungs, None

    # 2) Ladder complete — manage the leftover (the moonbag).
    if not plan.moonbag:
        return new_rungs, "exit_remainder"
    if plan.moonbag_trail_pct and ret_pct <= peak_pct - plan.moonbag_trail_pct:
        return new_rungs, "trail"
    if moonbag_secs >= plan.moonbag_max_secs:
        return new_rungs, "timecap"
    return new_rungs, None


def ladder_fraction(plan: ScaleOutPlan, rung_index: int) -> float:
    """Fraction of the original position sold at ladder rung ``rung_index``."""
    return sorted(plan.ladder)[rung_index][1]
