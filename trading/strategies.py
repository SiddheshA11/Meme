"""Parallel trading strategies — competing entry hypotheses, one shared engine.

Each ``Strategy`` is an entry HYPOTHESIS run against the same live feed. They
share the exit machinery (the runner ``ScaleOutPlan``) and the management loop;
they differ only in WHICH tokens they enter and WHEN. Every shadow position is
tagged with the strategy that opened it, so their P&L / win / rug / 2x rates are
directly comparable — the data picks the winner (or a combination).

``kind``:
  ``"discovery"``  — evaluated at T0 when a token finishes the waterfall (worker).
                     Context: {results, source, gates}.
  ``"checkpoint"`` — evaluated at a forward checkpoint once the token has had time
                     to prove (or disprove) itself. Context: a rich snapshot dict
                     (see ShadowTrader.evaluate_checkpoint). ``intervals`` lists the
                     checkpoint labels a strategy fires on (gates the DB work).

Slot budget is split EVENLY across the enabled strategies so every hypothesis
gets a fair, equal sample.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from trading.plan import ScaleOutPlan

MIGRATION_SOURCE = "pumpfun-migration"
TRENDING_SOURCE = "geckoterminal-trending"

# ---------------------------------------------------------------------------
# Per-strategy exit plans
#
# Discovery strategies enter at T0 (token is ~1-2 min old, move hasn't started).
# Give them the full 30-min stagnation window and a break-even stop after the
# first rung so we can't give back principal once we've banked 50%.
#
# Checkpoint strategies enter 5-60 min after discovery — the token has ALREADY
# proven or disproven itself. If it's not moving by 15 min after we enter,
# it's not going to move. Short stagnation cuts losses faster.
# ---------------------------------------------------------------------------
_PLAN_DISCOVERY = ScaleOutPlan(
    stop_loss_pct=30.0,
    ladder=[(50.0, 0.5), (100.0, 0.25)],
    break_even_after_rung=0,   # after first rung fires, stop moves to 0%
    moonbag=True,
    moonbag_trail_pct=40.0,
    moonbag_max_secs=3600,
    stagnation_max_secs=1800,
)

_PLAN_CHECKPOINT_EARLY = ScaleOutPlan(
    stop_loss_pct=40.0,        # wider than discovery: checkpoint tokens already pumped+dipped,
    ladder=[(50.0, 0.5), (100.0, 0.25)],  # normal volatility looks like a stop on a T0 entry
    break_even_after_rung=0,
    moonbag=True,
    moonbag_trail_pct=40.0,
    moonbag_max_secs=3600,
    stagnation_max_secs=900,   # 15 min — entered at 5-15m checkpoint
)

_PLAN_CHECKPOINT_MID = ScaleOutPlan(
    stop_loss_pct=45.0,        # even wider — entering 30-60m in, high mean-reversion noise
    ladder=[(50.0, 0.5), (100.0, 0.25)],
    break_even_after_rung=0,
    moonbag=True,
    moonbag_trail_pct=40.0,
    moonbag_max_secs=3600,
    stagnation_max_secs=600,   # 10 min — entered at 15-60m, very late
)


@dataclass
class Strategy:
    """One entry hypothesis: when to look, what to require, how to exit, how many slots."""
    name: str
    kind: str                              # "discovery" | "checkpoint"
    eligible: Callable[[dict[str, Any]], bool]
    plan: ScaleOutPlan
    max_positions: int
    intervals: frozenset[str] = field(default_factory=frozenset)  # checkpoint labels it fires on
    default_plan: ScaleOutPlan = field(default_factory=ScaleOutPlan)  # plan before any override


def _passed(results: list[Any], phase: int) -> Any:
    for r in results:
        if getattr(r, "phase", None) == phase:
            return getattr(r, "passed", None)
    return None


def _is_candidate(ctx: dict[str, Any]) -> bool:
    """Affirmatively passed every configured candidate gate (the validated P4 edge)."""
    return all(_passed(ctx.get("results", []), g) is True for g in ctx.get("gates", [4]))


def _f(ctx: dict[str, Any], key: str) -> Optional[float]:
    v = ctx.get(key)
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None


# ============================ DISCOVERY predicates ==========================
def _fresh_snipe(ctx):
    """Control: every candidate, regardless of source — the baseline to beat."""
    return _is_candidate(ctx)


def _migration_survivor(ctx):
    """Survival: only tokens that GRADUATED the bonding curve (proven survival).
    Evidence: migrated 2x ~27% vs ~3.4% raw new pools."""
    return _is_candidate(ctx) and ctx.get("source") == MIGRATION_SOURCE


def _established_mover(ctx):
    """Established: already-trending tokens (older, higher-mcap, proven traction)."""
    return _is_candidate(ctx) and ctx.get("source") == TRENDING_SOURCE


# ============================ CHECKPOINT predicates =========================
# Context keys: interval, source, price, liquidity, mcap, holders, prev_holders,
#   buys, sells, volume_usd, t0_price, peak_price, age_secs, ret_pct, from_peak_pct.
def _deep_liquidity(ctx):
    """Quality: only deep pools (>=$30k) — hard to rug, low slippage."""
    liq = _f(ctx, "liquidity")
    return liq is not None and liq >= 30_000


def _liq_mcap_sweet(ctx):
    """Quality: liq/mcap in the 90-150% band (data: 58% win vs 43% below 90%)."""
    liq, mc = _f(ctx, "liquidity"), _f(ctx, "mcap")
    if not liq or not mc or mc <= 0:
        return False
    ratio = liq / mc * 100.0
    return 90.0 <= ratio <= 150.0


def _age_liquidity_survivor(ctx):
    """Survival: survived to 30-60m, still liquid, not collapsed."""
    liq = _f(ctx, "liquidity"); ret = _f(ctx, "ret_pct")
    return liq is not None and liq >= 5_000 and ret is not None and ret > -50.0


def _dip_buy_survivor(ctx):
    """Survival: a proven mover (peaked >=+30%) now 20-40% off its peak — buy the dip."""
    p0, pk, liq = _f(ctx, "t0_price"), _f(ctx, "peak_price"), _f(ctx, "liquidity")
    fp = _f(ctx, "from_peak_pct")
    if not p0 or not pk or not liq or liq < 5_000 or fp is None:
        return False
    peak_ret = (pk / p0 - 1) * 100.0
    return peak_ret >= 30.0 and -40.0 <= fp <= -20.0


def _momentum_strength(ctx):
    """Momentum: up >=50% WITH rising holders AND buys>sells (real demand)."""
    ret = _f(ctx, "ret_pct"); h = _f(ctx, "holders"); ph = _f(ctx, "prev_holders")
    b, s = _f(ctx, "buys"), _f(ctx, "sells")
    return (ret is not None and ret >= 50.0 and h is not None and ph is not None
            and h > ph and b is not None and s is not None and b > s)


def _volume_surge(ctx):
    """Momentum: real volume with buy-pressure (buys >= 2x sells, vol >=$5k)."""
    vol = _f(ctx, "volume_usd"); b, s = _f(ctx, "buys"), _f(ctx, "sells")
    return (vol is not None and vol >= 5_000 and b is not None and s is not None
            and s >= 0 and b >= 2 * max(s, 1))


def _holder_growth(ctx):
    """Demand: on-chain holders growing >=50% vs the prior checkpoint."""
    h, ph = _f(ctx, "holders"), _f(ctx, "prev_holders")
    return h is not None and ph is not None and ph > 0 and h >= ph * 1.5


# name -> (kind, predicate, intervals, plan)
_EARLY = frozenset({"5m", "15m"})
_MID = frozenset({"15m", "30m", "1h"})
_REGISTRY: dict[str, tuple[str, Callable[[dict], bool], frozenset[str], ScaleOutPlan]] = {
    # discovery — long stagnation window, break-even stop after first rung
    "fresh_snipe":            ("discovery",   _fresh_snipe,            frozenset(),             _PLAN_DISCOVERY),
    "migration_survivor":     ("discovery",   _migration_survivor,     frozenset(),             _PLAN_DISCOVERY),
    "established_mover":      ("discovery",   _established_mover,      frozenset(),             _PLAN_DISCOVERY),
    # checkpoint — quality (fires at 5m/15m → shorter stagnation)
    "deep_liquidity":         ("checkpoint",  _deep_liquidity,         _EARLY,                  _PLAN_CHECKPOINT_EARLY),
    "liq_mcap_sweet":         ("checkpoint",  _liq_mcap_sweet,         _EARLY,                  _PLAN_CHECKPOINT_EARLY),
    # checkpoint — survival (fires at 30m/1h → very short stagnation)
    "age_liquidity_survivor": ("checkpoint",  _age_liquidity_survivor, frozenset({"30m", "1h"}), _PLAN_CHECKPOINT_MID),
    "dip_buy_survivor":       ("checkpoint",  _dip_buy_survivor,       _MID,                    _PLAN_CHECKPOINT_MID),
    # checkpoint — momentum (fires at 15m-1h → mid stagnation)
    "momentum_strength":      ("checkpoint",  _momentum_strength,      _MID,                    _PLAN_CHECKPOINT_MID),
    "volume_surge":           ("checkpoint",  _volume_surge,           _EARLY | _MID,           _PLAN_CHECKPOINT_EARLY),
    "holder_growth":          ("checkpoint",  _holder_growth,          _MID,                    _PLAN_CHECKPOINT_MID),
}

ALL_STRATEGIES = list(_REGISTRY.keys())


def build_strategies(cfg: Any) -> list[Strategy]:
    """Construct the enabled strategies with an even slot split.

    Each strategy gets its own tuned ScaleOutPlan (stagnation timeout, break-even
    stop, etc.) unless an explicit override plan is passed via cfg.shadow_plan —
    that keeps tests working with a single controlled plan.
    """
    cfg_plan = getattr(cfg, "shadow_plan", None)   # None = use per-strategy defaults
    gates = list(getattr(cfg, "candidate_gates", [4]))
    total = int(getattr(cfg, "shadow_max_positions", 30))
    enabled = [n for n in getattr(cfg, "shadow_strategies", ["fresh_snipe"]) if n in _REGISTRY]
    if not enabled:
        enabled = ["fresh_snipe"]
    budget = max(1, total // len(enabled))

    out: list[Strategy] = []
    for name in enabled:
        kind, pred, intervals, default_plan = _REGISTRY[name]
        plan = cfg_plan if cfg_plan is not None else default_plan
        out.append(Strategy(
            name=name, kind=kind, plan=plan, max_positions=budget, intervals=intervals,
            default_plan=default_plan,
            eligible=(lambda p: lambda ctx: p({**ctx, "gates": gates}))(pred),
        ))
    return out
