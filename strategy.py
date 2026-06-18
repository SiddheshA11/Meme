"""Entry / exit optimizer — learn HOW to trade, not just WHAT to pick.

backtest.py answers "which tokens are winners?". This answers the next
question: given a token we'd buy, WHEN should we enter and WHEN should we
exit to maximize realized return?

It replays every token's recorded price path (T0 + the forward-check
snapshots) through candidate trading rules and reports the realized-return
distribution of each, so the best entry timing and exit rule fall out of the
real data rather than a guess.

Two rule families are simulated:

  HOLD      enter at horizon E, sell at a fixed later horizon X.
  TP / SL   enter at E, then at each later checkpoint exit if the return has
            crossed a take-profit (+TP%) or stop-loss (-SL%); else sell at the
            last checkpoint.

IMPORTANT honesty about granularity: we only observe price at the scheduled
checkpoints (1m, 5m, 15m, …). A TP/SL "fires" at the first CHECKPOINT where
the threshold is crossed and realizes the ACTUAL price there — not the exact
threshold. Real intra-interval highs/lows are invisible, so treat these as
checkpoint-based approximations (conservative for TP, optimistic for SL).

Usage:
    python strategy.py                 # all tokens with a valid entry price
    python strategy.py --candidates-only   # only tokens that passed the gates
    python strategy.py --min-samples 10
"""
from __future__ import annotations

import argparse
import asyncio
import statistics
from typing import Optional

import aiosqlite

from core.config import settings
from storage import db as storage_db

# Candidate entry horizons (seconds). 0 == T0 (buy at detection).
_ENTRIES = [0, 60, 300, 900, 1800, 3600]
# Take-profit / stop-loss grids (percent).
_TP_GRID = [25.0, 50.0, 100.0, 200.0]
_SL_GRID = [30.0, 50.0]


# ---------------------------------------------------------------------------
# Pure simulation core (unit-tested)
# ---------------------------------------------------------------------------

def simulate_hold(prices: dict[int, Optional[float]], entry: int, exit_secs: int) -> Optional[float]:
    """Return % for entering at ``entry`` and selling at ``exit_secs``.

    ``prices`` maps horizon-seconds → price (None means delisted at that
    horizon ⇒ total loss). Returns None if there is no usable entry price.
    """
    base = prices.get(entry)
    if not base or base <= 0:
        return None
    p = prices.get(exit_secs, "missing")
    if p == "missing":
        return None
    if p is None:           # delisted by the exit horizon
        return -100.0
    return (p - base) / base * 100.0


def simulate_tpsl(
    prices: dict[int, Optional[float]], entry: int, tp: float, sl: float
) -> Optional[float]:
    """Return % for entering at ``entry`` then exiting on the first checkpoint
    whose return crosses +tp or -sl; otherwise selling at the last checkpoint.

    Realizes the ACTUAL return at the crossing checkpoint (we can only act at
    checkpoints). Delisting realizes -100%.
    """
    base = prices.get(entry)
    if not base or base <= 0:
        return None
    later = sorted(s for s in prices if s > entry)
    if not later:
        return None
    last_ret: Optional[float] = None
    for secs in later:
        p = prices[secs]
        if p is None:
            return -100.0
        ret = (p - base) / base * 100.0
        last_ret = ret
        if ret >= tp or ret <= -sl:
            return ret
    return last_ret


def simulate_holder_stall(
    prices: dict[int, Optional[float]], holders: dict[int, int], entry: int,
) -> Optional[float]:
    """Dynamic exit: sell at the first checkpoint where holders STOP growing.

    The thesis from the data review — tokens pump while holders pile in, then
    bleed once growth stalls — so we hold while the holder count keeps rising
    and exit the moment it flattens or drops (vs the previous reading with
    holder data). Realizes the actual price return at the exit checkpoint;
    delisting realizes -100%. Falls back to the last checkpoint if holders
    never stall within the data we have (capped at 1h).
    """
    base = prices.get(entry)
    if not base or base <= 0:
        return None
    later = sorted(s for s in prices if s > entry)
    if not later:
        return None
    prev_h = holders.get(entry)
    last_ret: Optional[float] = None
    for secs in later:
        p = prices[secs]
        if p is None:
            return -100.0
        ret = (p - base) / base * 100.0
        last_ret = ret
        h = holders.get(secs)
        if h is not None and prev_h is not None:
            if h <= prev_h:            # holders flat or shrinking → exit now
                return ret
            prev_h = h
        elif h is not None:
            prev_h = h
    return last_ret


# ---------------------------------------------------------------------------
# Data loading
# ---------------------------------------------------------------------------

async def _load_paths(db_path: str, candidates_only: bool) -> list[dict[int, Optional[float]]]:
    """Return a price path per token: {horizon_secs: price | None(delisted)}."""
    secs_of = {lbl: s for s, lbl in settings.interval_labels.items()}
    secs_of["T0"] = 0

    # Candidate = passed candidate_gates (single source of truth in core.config
    # — currently P4 liquidity only). Filtered in Python against a flat-scanned
    # mint set, NOT a per-token correlated subquery in SQL — that pattern is
    # pathologically slow at this table's volume (proven: 5+ min for a single
    # COUNT against ~20k tokens).
    candidate_mints = (
        set(await storage_db.candidate_mints(db_path=db_path))
        if candidates_only else None
    )

    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        rows = await (await db.execute(
            "SELECT token_mint, interval_label, price_usd, delisted, holder_count "
            "FROM price_snapshots"
        )).fetchall()

    paths: dict[str, dict] = {}
    for r in rows:
        if candidate_mints is not None and r["token_mint"] not in candidate_mints:
            continue
        secs = secs_of.get(r["interval_label"])
        if secs is None:
            continue
        rec = paths.setdefault(r["token_mint"], {"prices": {}, "holders": {}})
        rec["prices"][secs] = None if r["delisted"] else r["price_usd"]
        if r["holder_count"] is not None:
            rec["holders"][secs] = r["holder_count"]

    # Keep only tokens with a positive T0 entry and at least one later point.
    return [
        rec for rec in paths.values()
        if rec["prices"].get(0) and rec["prices"][0] > 0 and any(s > 0 for s in rec["prices"])
    ]


# ---------------------------------------------------------------------------
# Aggregation + report
# ---------------------------------------------------------------------------

def _stats(returns: list[float]) -> dict:
    if not returns:
        return {"n": 0}
    wins = [r for r in returns if r > 0]
    return {
        "n": len(returns),
        "mean": statistics.mean(returns),
        "median": statistics.median(returns),
        "win_rate": len(wins) / len(returns) * 100.0,
        "best": max(returns),
        "worst": min(returns),
    }


def _c(v: float) -> str:
    col = "\033[92m" if v >= 0 else "\033[91m"
    return f"{col}{v:+7.1f}%\033[0m"


async def report(candidates_only: bool, min_samples: int) -> None:
    paths = await _load_paths(settings.database_path, candidates_only)
    label_of = dict(settings.interval_labels)
    label_of[0] = "T0"

    scope = "candidates only" if candidates_only else "all tracked tokens"
    print(f"\033[1m=== ENTRY / EXIT OPTIMIZER ({scope}) ===\033[0m")
    print(f"Price paths: {len(paths)} tokens")
    if len(paths) < min_samples:
        print(f"\033[93mOnly {len(paths)} paths — need >= {min_samples} for a "
              f"stable signal. Let the scanner accumulate more forward data.\033[0m")
        if not paths:
            return
    print()

    horizons = sorted(settings.interval_labels)  # all configured exit horizons

    # ---- HOLD strategies: entry × fixed exit ----
    print("\033[1mFIXED-HOLD — median return by entry → exit\033[0m")
    header = "  entry\\exit " + "".join(f"{label_of[h]:>8}" for h in horizons)
    print(header)
    best_hold = None
    for e in _ENTRIES:
        cells = ""
        for h in horizons:
            if h <= e:
                cells += f"{'·':>8}"
                continue
            rets = [r for p in paths if (r := simulate_hold(p["prices"], e, h)) is not None]
            st = _stats(rets)
            if st["n"] < max(3, min_samples // 3):
                cells += f"{'—':>8}"
                continue
            cells += f"{st['median']:>+7.0f}%"
            if best_hold is None or st["median"] > best_hold["median"]:
                best_hold = {"entry": e, "exit": h, **st}
        print(f"  {label_of[e]:>9}  {cells}")
    print()

    # ---- TP/SL strategies (entry at T0) ----
    print("\033[1mTAKE-PROFIT / STOP-LOSS — entry at T0\033[0m")
    tpsl_hdr = "TP \\ SL"
    print(f"  {tpsl_hdr:>10}" + "".join(f"  -{sl:.0f}% SL" for sl in _SL_GRID))
    best_tpsl = None
    for tp in _TP_GRID:
        cells = ""
        for sl in _SL_GRID:
            rets = [r for p in paths if (r := simulate_tpsl(p["prices"], 0, tp, sl)) is not None]
            st = _stats(rets)
            if st["n"] < max(3, min_samples // 3):
                cells += f"{'—':>9}"
                continue
            cells += f"  {st['median']:>+6.0f}%"
            if best_tpsl is None or st["mean"] > best_tpsl["mean"]:
                best_tpsl = {"tp": tp, "sl": sl, **st}
        print(f"  +{tp:>6.0f}% TP{cells}")
    print()

    # ---- Dynamic exit: holder-growth stall (entry at T0) ----
    print("\033[1mDYNAMIC EXIT — sell when holder growth stalls (entry T0)\033[0m")
    stall_rets = [r for p in paths
                  if (r := simulate_holder_stall(p["prices"], p["holders"], 0)) is not None]
    have_holders = sum(1 for p in paths if len(p["holders"]) >= 2)
    stall = _stats(stall_rets)
    if stall["n"] >= max(3, min_samples // 3):
        print(f"  median {_c(stall['median'])}  mean {_c(stall['mean'])}  "
              f"win {stall['win_rate']:.0f}%  (n={stall['n']}, "
              f"{have_holders} with ≥2 holder readings)")
    else:
        print(f"  insufficient holder-trajectory data ({have_holders} tokens with ≥2 readings)")
    print()

    # ---- Verdict ----
    print("\033[1mBEST STRATEGIES (by this sample)\033[0m")
    if best_hold:
        print(f"  Hold      : enter {label_of[best_hold['entry']]} → exit "
              f"{label_of[best_hold['exit']]}  "
              f"median {_c(best_hold['median'])}  win {best_hold['win_rate']:.0f}%  (n={best_hold['n']})")
    if best_tpsl:
        print(f"  TP/SL     : +{best_tpsl['tp']:.0f}% / -{best_tpsl['sl']:.0f}%  "
              f"median {_c(best_tpsl['median'])}  win {best_tpsl['win_rate']:.0f}%  (n={best_tpsl['n']})")
    if stall["n"] >= max(3, min_samples // 3):
        print(f"  HolderStall: dynamic                "
              f"median {_c(stall['median'])}  win {stall['win_rate']:.0f}%  (n={stall['n']})")
    print()
    print("\033[90mCheckpoint-based simulation — exits fire at snapshot times only "
          "(holder data capped at 1h). Signal sharpens as forward data accumulates.\033[0m")


def main() -> None:
    ap = argparse.ArgumentParser(description="Entry/exit strategy optimizer")
    ap.add_argument("--candidates-only", action="store_true",
                    help="restrict to tokens that passed all gates")
    ap.add_argument("--min-samples", type=int, default=15)
    args = ap.parse_args()
    asyncio.run(report(args.candidates_only, args.min_samples))


if __name__ == "__main__":
    main()
