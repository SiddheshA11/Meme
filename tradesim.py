"""Phase-0 gate for live trading: does the *actual* exit plan earn its keep?

`validate.py` proves WHICH gate has edge using a single fixed-horizon exit and
the MEDIAN (deliberately robust to fat tails). But the live plan is richer than
"buy, hold to 30m, sell":

  cut losers fast → scale out to recover principal → let a small moonbag run.

The "let it run" leg is a bet on the UPPER TAIL — the rare token that 5-10x's
and pays for all the bags that bleed out. The median literally cannot see that
payout, so validate.py can't tell us whether the moonbag is +EV. This tool can:
it replays each token's real price+liquidity path through the multi-leg exit,
charges constant-product slippage on EVERY leg (entry once, each scale-out, the
moonbag exit), splits walk-forward (train=older / test=newer), and reports the
TAIL metrics that decide the question — mean, p90, P(reach +100%), P(delist).

The decision rule (why three strategies are compared side by side):
  * baseline  = single fixed-horizon exit (what validate.py trades).
  * scaleout  = stop-loss + take-profit ladder, NO moonbag.
  * +moonbag  = same, but the leftover rides with a trailing stop + time cap.

The moonbag leg only earns a place if `+moonbag` beats `scaleout` on MEAN and
p90 in BOTH train AND test. If it doesn't, the data says scale out fast and
skip the moonbag — exactly the tension we flagged before building.

Honesty about granularity (same caveat as strategy.py): we only see price at
the scheduled checkpoints (1m/5m/15m/…). A stop/TP "fires" at the first
checkpoint that crosses the threshold and realizes the ACTUAL price there, not
the threshold — conservative for take-profit, OPTIMISTIC for stops (a real
intra-minute dump fills worse). Treat live downside as worse than shown here.

Usage:
    python tradesim.py                      # P4 cohort, $10 trade
    python tradesim.py --size 10 --gate all
    python tradesim.py --stop 30 --ladder 50:0.5,100:0.25 --trail 40 --cap 1h
"""
from __future__ import annotations

import argparse
import asyncio
import statistics
from typing import Optional

import aiosqlite

from core.config import settings
from storage import db as storage_db
from trading.plan import ScaleOutPlan  # re-exported: one plan definition, shared with live
from validate import slippage_fill

# Conservative liquidity floor (USD) when a checkpoint has no captured
# liquidity — pessimistic slippage = safe. Mirrors validate.py.
_LIQ_FALLBACK = 3000.0


# ---------------------------------------------------------------------------
# Pure simulation core (unit-tested). ``ScaleOutPlan`` is imported from
# trading.plan so the simulator and the live shadow trader share one definition.
# ---------------------------------------------------------------------------

def simulate_scaleout(
    prices: dict[int, Optional[float]],
    liqs: dict[int, Optional[float]],
    size_usd: float,
    plan: ScaleOutPlan,
    *,
    liq_fallback: float = _LIQ_FALLBACK,
) -> Optional[dict]:
    """Replay one token's path through ``plan`` and return realized outcome.

    Triggers (stop / take-profit / trailing) are evaluated on the observable
    MID price move vs entry (what a chart shows); each fill is then REALIZED
    with constant-product slippage sized to that leg's notional — so selling a
    small slice costs less impact than dumping the whole bag at once.

    ``prices``/``liqs`` map horizon-seconds → value (price None == delisted at
    that horizon ⇒ that slice is worthless). Returns None if there is no usable
    entry (no T0 price / liquidity) so it can't be filled. Otherwise returns
    ``{"ret": pct, "reached_2x": bool, "delisted": bool, "legs": int}``.
    """
    entry_price = prices.get(0)
    if not entry_price or entry_price <= 0:
        return None
    entry_liq = liqs.get(0) or liq_fallback
    buy_fill = slippage_fill(entry_price, entry_liq, size_usd, "buy")
    if buy_fill is None:
        return None

    later = sorted(s for s in prices if s > 0)
    if not later:
        return None

    remaining = 1.0            # fraction of position still held
    proceeds = 0.0             # Σ fraction·(sell_fill-buy)/buy  (return contribution)
    rungs = sorted(plan.ladder)  # ascending by gain
    hit = [False] * len(rungs)
    peak_ret = 0.0             # high-water mark for the moonbag trailing stop
    reached_2x = False
    delisted = False
    legs = 0
    ladder_completed_secs: Optional[int] = None  # secs-from-entry when last rung fired

    def _sell(fraction: float, price: float, liq: Optional[float]) -> None:
        nonlocal proceeds, remaining, legs
        notional = fraction * size_usd
        sell_fill = slippage_fill(price, liq or liq_fallback, notional, "sell")
        if sell_fill is None:          # can't fill into a dry pool → treat as dead
            proceeds += fraction * -1.0
        else:
            proceeds += fraction * (sell_fill - buy_fill) / buy_fill
        remaining -= fraction
        legs += 1

    for secs in later:
        if remaining <= 1e-9:
            break
        p = prices[secs]
        if p is None:                  # delisted → remaining slice is worthless
            proceeds += remaining * -1.0
            remaining = 0.0
            delisted = True
            legs += 1
            break
        liq = liqs.get(secs)
        ret = (p - entry_price) / entry_price * 100.0
        if ret >= 100.0:
            reached_2x = True

        # 1) Hard stop on the whole remaining position — losers cut fast.
        if ret <= -plan.stop_loss_pct:
            _sell(remaining, p, liq)
            break

        # 1.5) Stagnation timeout
        if not any(hit) and secs >= plan.stagnation_max_secs:
            _sell(remaining, p, liq)
            break

        # 2) Take-profit ladder — scale out to lock realized gains / principal.
        for i, (gain, frac) in enumerate(rungs):
            if not hit[i] and ret >= gain and remaining > 1e-9:
                _sell(min(frac, remaining), p, liq)
                hit[i] = True
        ladder_done = all(hit)

        # Record when the ladder completed so the moonbag timer runs from here,
        # not from entry. Consistent with the live shadow trader.
        if ladder_done and ladder_completed_secs is None:
            ladder_completed_secs = secs

        # 3) Moonbag management — only the leftover, only once the ladder is done.
        if ladder_done and remaining > 1e-9:
            if not plan.moonbag:
                continue               # leftover rides to the final checkpoint
            peak_ret = max(peak_ret, ret)
            if plan.moonbag_trail_pct and ret <= peak_ret - plan.moonbag_trail_pct:
                _sell(remaining, p, liq)   # trailing stop hit
                break
            moonbag_elapsed = secs - (ladder_completed_secs or secs)
            if moonbag_elapsed >= plan.moonbag_max_secs:
                _sell(remaining, p, liq)   # time cap hit
                break

    # Anything still held is sold at the last observed checkpoint.
    if remaining > 1e-9:
        last = later[-1]
        p = prices[last]
        if p is None:
            proceeds += remaining * -1.0
            delisted = True
        else:
            _sell(remaining, p, liqs.get(last))

    return {"ret": proceeds * 100.0, "reached_2x": reached_2x,
            "delisted": delisted, "legs": legs}


def simulate_baseline(
    prices: dict[int, Optional[float]], liqs: dict[int, Optional[float]],
    size_usd: float, exit_secs: int, *, liq_fallback: float = _LIQ_FALLBACK,
) -> Optional[dict]:
    """Single fixed-horizon exit — what validate.py trades — for comparison."""
    entry_price = prices.get(0)
    if not entry_price or entry_price <= 0:
        return None
    buy = slippage_fill(entry_price, liqs.get(0) or liq_fallback, size_usd, "buy")
    if buy is None:
        return None
    p = prices.get(exit_secs, "missing")
    if p == "missing":
        return None
    if p is None:
        return {"ret": -100.0, "reached_2x": False, "delisted": True, "legs": 1}
    sell = slippage_fill(p, liqs.get(exit_secs) or liq_fallback, size_usd, "sell")
    if sell is None:
        return None
    ret = (sell - buy) / buy * 100.0
    reached = any((prices[s] or 0) >= entry_price * 2 for s in prices if s > 0)
    return {"ret": ret, "reached_2x": reached, "delisted": False, "legs": 2}


# ---------------------------------------------------------------------------
# Data loading
# ---------------------------------------------------------------------------

async def _load_paths(db_path: str, gate: str) -> list[dict]:
    """One record per token: ts + price/liq/holder paths keyed by horizon secs."""
    secs_of = {lbl: s for s, lbl in settings.interval_labels.items()}
    secs_of["T0"] = 0

    # "candidate" = settings.candidate_gates (single source of truth in
    # core.config — currently P4-only). Filtered in Python against a
    # flat-scanned mint set, NOT a per-token correlated subquery — that
    # pattern is pathologically slow at this table's volume (proven: 5+ min
    # for a single such subquery in a COUNT against ~20k tokens).
    candidate_mints: Optional[set[str]] = None
    gate_filter = ""
    if gate == "p4":
        gate_filter = ("AND token_mint IN (SELECT token_mint FROM phase_results "
                       "WHERE phase=4 AND passed=1)")
    elif gate == "candidate":
        candidate_mints = set(await storage_db.candidate_mints(db_path=db_path))

    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        first_seen = {r["mint"]: r["first_seen_ts"]
                      for r in await (await db.execute(
                          "SELECT mint, first_seen_ts FROM tokens")).fetchall()}
        rows = await (await db.execute(
            f"SELECT token_mint, interval_label, price_usd, liquidity_usd, "
            f"delisted, holder_count FROM price_snapshots WHERE 1=1 {gate_filter}"
        )).fetchall()
    if candidate_mints is not None:
        rows = [r for r in rows if r["token_mint"] in candidate_mints]

    paths: dict[str, dict] = {}
    for r in rows:
        secs = secs_of.get(r["interval_label"])
        if secs is None:
            continue
        rec = paths.setdefault(r["token_mint"],
                               {"prices": {}, "liqs": {}, "holders": {}})
        rec["prices"][secs] = None if r["delisted"] else r["price_usd"]
        rec["liqs"][secs] = r["liquidity_usd"]
        if r["holder_count"] is not None:
            rec["holders"][secs] = r["holder_count"]

    out = []
    for mint, rec in paths.items():
        if rec["prices"].get(0) and rec["prices"][0] > 0 and any(s > 0 for s in rec["prices"]):
            rec["ts"] = first_seen.get(mint, 0)
            out.append(rec)
    out.sort(key=lambda r: r["ts"])
    return out


# ---------------------------------------------------------------------------
# Aggregation + report
# ---------------------------------------------------------------------------

def _stats(outcomes: list[dict]) -> dict:
    if not outcomes:
        return {"n": 0}
    rets = [o["ret"] for o in outcomes]
    rets_sorted = sorted(rets)
    n = len(rets)
    pct = lambda q: rets_sorted[min(n - 1, int(q * n))]
    return {
        "n": n,
        "median": statistics.median(rets),
        "mean": statistics.mean(rets),
        "win": sum(1 for r in rets if r > 0) / n * 100.0,
        "p10": pct(0.10),
        "p90": pct(0.90),
        "reach2x": sum(1 for o in outcomes if o["reached_2x"]) / n * 100.0,
        "delist": sum(1 for o in outcomes if o["delisted"]) / n * 100.0,
    }


def _c(v: Optional[float], width: int = 8) -> str:
    if v is None:
        return f"{'—':>{width}}"
    col = "\033[92m" if v >= 0 else "\033[91m"
    return f"{col}{v:>+{width}.0f}%\033[0m"


def _row(label: str, st: dict) -> None:
    if st.get("n", 0) < 5:
        print(f"  {label:<14}{'insufficient (n=' + str(st.get('n', 0)) + ')':>40}")
        return
    print(f"  {label:<14}{_c(st['median'])}{_c(st['mean'])}{st['win']:>7.0f}%"
          f"{_c(st['p10'])}{_c(st['p90'])}{st['reach2x']:>8.0f}%{st['delist']:>8.0f}%")


async def report(gate: str, size_usd: float, exit_label: str, plan: ScaleOutPlan) -> None:
    paths = await _load_paths(settings.database_path, gate)
    exit_secs = {lbl: s for s, lbl in settings.interval_labels.items()}.get(exit_label, 1800)

    print("\033[1m=== TRADE SIMULATOR — multi-leg exit, slippage on every leg ===\033[0m")
    print(f"Cohort: {gate}   trade ${size_usd:.0f}   "
          f"stop -{plan.stop_loss_pct:.0f}%   "
          f"ladder {', '.join(f'+{g:.0f}%×{f:.0%}' for g, f in plan.ladder)}   "
          f"moonbag {'trail -' + format(plan.moonbag_trail_pct, '.0f') + '%/cap ' + exit_label if plan.moonbag else 'OFF'}")
    print(f"Paths: {len(paths)} tokens")
    if len(paths) < 20:
        print(f"\033[93mOnly {len(paths)} usable paths — too few to decide. "
              f"Let data mature, then re-run.\033[0m")
        if not paths:
            return

    cut = len(paths) // 2
    windows = [("TRAIN (older)", paths[:cut]), ("TEST (newer)", paths[cut:])]
    moon_cap = exit_secs if plan.moonbag else 0
    plan_capped = ScaleOutPlan(
        stop_loss_pct=plan.stop_loss_pct, ladder=plan.ladder, moonbag=plan.moonbag,
        moonbag_trail_pct=plan.moonbag_trail_pct, moonbag_max_secs=moon_cap or plan.moonbag_max_secs,
    )
    no_moon = ScaleOutPlan(stop_loss_pct=plan.stop_loss_pct, ladder=plan.ladder, moonbag=False)

    summary: dict[str, dict] = {}
    for wname, w in windows:
        print(f"\n\033[1m{wname}  (n={len(w)})\033[0m")
        print(f"  {'strategy':<14}{'median':>8}{'mean':>9}{'win':>8}"
              f"{'p10':>9}{'p90':>9}{'P(2x)':>9}{'P(dead)':>8}")
        print("  " + "─" * 72)
        base = [o for p in w if (o := simulate_baseline(p["prices"], p["liqs"], size_usd, exit_secs))]
        scal = [o for p in w if (o := simulate_scaleout(p["prices"], p["liqs"], size_usd, no_moon))]
        moon = [o for p in w if (o := simulate_scaleout(p["prices"], p["liqs"], size_usd, plan_capped))]
        _row(f"baseline {exit_label}", _stats(base))
        _row("scaleout", _stats(scal))
        _row("+moonbag", _stats(moon))
        summary[wname] = {"scaleout": _stats(scal), "+moonbag": _stats(moon)}

    # ---- Verdict: does the moonbag leg earn its place? ----
    print("\n\033[1mMOONBAG VERDICT\033[0m  (does 'let it run' beat pure scale-out?)")

    def _delta(metric: str, w: str) -> Optional[float]:
        s = summary[w]
        if s["scaleout"].get("n", 0) < 5 or s["+moonbag"].get("n", 0) < 5:
            return None
        return s["+moonbag"][metric] - s["scaleout"][metric]

    tr_mean, te_mean = _delta("mean", "TRAIN (older)"), _delta("mean", "TEST (newer)")
    tr_p90, te_p90 = _delta("p90", "TRAIN (older)"), _delta("p90", "TEST (newer)")
    if None in (tr_mean, te_mean, tr_p90, te_p90):
        verdict = "\033[90m· insufficient data — let it mature\033[0m"
    elif tr_mean > 0 and te_mean > 0 and tr_p90 >= 0 and te_p90 >= 0:
        verdict = "\033[92m✓ KEEP moonbag — adds tail value out-of-sample\033[0m"
    else:
        verdict = "\033[91m✗ DROP moonbag — pure fast scale-out wins; the tail doesn't pay\033[0m"
    print(f"  Δmean  train {_c(tr_mean)}  test {_c(te_mean)}")
    print(f"  Δp90   train {_c(tr_p90)}  test {_c(te_p90)}")
    print(f"  → {verdict}")
    print()
    print("\033[90mTriggers fire at checkpoints only (stops optimistic vs a real "
          "intra-minute dump). Slippage charged per leg via constant-product on "
          "captured liquidity ($%.0f floor when missing). Decide on matured data.\033[0m"
          % _LIQ_FALLBACK)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _parse_ladder(text: str) -> list[tuple[float, float]]:
    """`50:0.5,100:0.25` → [(50.0, 0.5), (100.0, 0.25)]."""
    out = []
    for part in text.split(","):
        gain, frac = part.split(":")
        out.append((float(gain), float(frac)))
    return sorted(out)


def main() -> None:
    ap = argparse.ArgumentParser(description="Multi-leg scale-out / moonbag trade simulator")
    ap.add_argument("--gate", choices=["all", "p4", "candidate"], default="p4",
                    help="cohort to simulate (default p4 — the validated edge)")
    ap.add_argument("--size", type=float, default=10.0, help="trade size USD")
    ap.add_argument("--exit", default="30m", help="baseline exit + moonbag time cap")
    ap.add_argument("--stop", type=float, default=30.0, help="stop-loss %%")
    ap.add_argument("--ladder", default="50:0.5,100:0.25",
                    help="take-profit ladder gain:fraction,…")
    ap.add_argument("--trail", type=float, default=40.0, help="moonbag trailing-stop %%")
    ap.add_argument("--no-moonbag", action="store_true", help="disable the moonbag leg")
    args = ap.parse_args()

    plan = ScaleOutPlan(
        stop_loss_pct=args.stop, ladder=_parse_ladder(args.ladder),
        moonbag=not args.no_moonbag, moonbag_trail_pct=args.trail,
    )
    asyncio.run(report(args.gate, args.size, args.exit, plan))


if __name__ == "__main__":
    main()
