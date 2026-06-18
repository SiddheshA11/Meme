"""Walk-forward validation with realized, slippage-adjusted returns.

This is the rigor layer — it exists to stop us fooling ourselves. backtest.py
and gateedge.py measure edge on the SAME data we'd trade on, using PEAK return
(which you can't actually sell at). Both flatter the strategy. This tool fixes
all three problems at once:

  1. WALK-FORWARD SPLIT — tune/observe on older tokens (train), then check the
     edge on newer, untouched tokens (test). If an edge only shows in train, it
     was overfitting. Real edge survives out-of-sample.

  2. REALIZED RETURN — buy at entry, sell at a fixed exit horizon (not the
     unknowable peak). This is money you could actually have made.

  3. SLIPPAGE — fills are modelled against pool liquidity (constant-product
     price impact) on BOTH sides. A thin-liquidity "+50%" that can't be filled
     stops counting as a win.

A gate is only trustworthy if its realized, slippage-adjusted edge is positive
in BOTH train and test.

Usage:
    python validate.py                       # $100 trade, enter T0, exit 30m
    python validate.py --size 500 --exit 1h
"""
from __future__ import annotations

import argparse
import asyncio
import statistics
from typing import Optional

import aiosqlite

from core.config import settings

# Conservative liquidity floor (USD) used for slippage when a token has no
# captured liquidity — only ~15% do. Low = pessimistic slippage = safe.
_LIQ_FALLBACK = 3000.0
_coverage: dict[str, int] = {"real_liq": 0, "total": 0}

# ---------------------------------------------------------------------------
# Pure helpers (unit-tested)
# ---------------------------------------------------------------------------

def slippage_fill(price: float, liquidity: Optional[float], size_usd: float, side: str) -> Optional[float]:
    """Effective fill price for a ``size_usd`` trade against ``liquidity``.

    Constant-product price impact: buying pushes price up, selling pushes it
    down, by a fraction size/(liquidity+size). Returns None if liquidity is
    unknown/zero (we can't model a fill into a dry pool).
    """
    if not liquidity or liquidity <= 0 or not price or price <= 0:
        return None
    impact = size_usd / (liquidity + size_usd)
    return price * (1 + impact) if side == "buy" else price * (1 - impact)


def realized_return(
    entry_price: Optional[float], entry_liq: Optional[float],
    exit_price: Optional[float], exit_liq: Optional[float],
    size_usd: float, exit_delisted: bool,
) -> Optional[float]:
    """Slippage-adjusted realized % return for a round trip.

    Delisted at exit ⇒ -100% (position is worthless). Returns None if either
    leg can't be filled (unknown price/liquidity).
    """
    buy = slippage_fill(entry_price, entry_liq, size_usd, "buy")
    if buy is None:
        return None
    if exit_delisted:
        return -100.0
    sell = slippage_fill(exit_price, exit_liq, size_usd, "sell")
    if sell is None:
        return None
    return (sell - buy) / buy * 100.0


def split_index(sorted_ts: list[int]) -> int:
    """Median split point for a walk-forward train/test boundary."""
    return len(sorted_ts) // 2


def _stats(returns: list[float]) -> dict:
    if not returns:
        return {"n": 0, "mean": None, "win": None}
    return {
        "n": len(returns),
        "mean": statistics.mean(returns),
        "median": statistics.median(returns),
        "win": sum(1 for r in returns if r > 0) / len(returns) * 100.0,
    }


# ---------------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------------

async def _load(db_path: str, exit_label: str, size_usd: float) -> list[dict]:
    # Flat scans joined in Python — O(rows), not O(tokens × correlated subqueries),
    # which was minutes-slow on the full table. Three reads, hash-join in memory.
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        first_seen = {r["mint"]: r["first_seen_ts"]
                      for r in await (await db.execute(
                          "SELECT mint, first_seen_ts FROM tokens")).fetchall()}
        # Entry (T0) and exit-horizon snapshots only.
        snaps = await (await db.execute(
            "SELECT token_mint, interval_label, price_usd, liquidity_usd, delisted "
            "FROM price_snapshots WHERE interval_label IN ('T0', ?)", (exit_label,)
        )).fetchall()
        gates = await (await db.execute(
            "SELECT token_mint, phase, passed FROM phase_results WHERE phase IN (2,4,5)"
        )).fetchall()

    entry: dict[str, dict] = {}
    exitx: dict[str, dict] = {}
    for s in snaps:
        bucket = entry if s["interval_label"] == "T0" else exitx
        bucket[s["token_mint"]] = s
    verdict: dict[str, dict[int, Optional[int]]] = {}
    for g in gates:
        verdict.setdefault(g["token_mint"], {})[g["phase"]] = g["passed"]

    out = []
    real_liq = 0
    for mint, e in entry.items():
        if e["delisted"] or not e["price_usd"] or e["price_usd"] <= 0:
            continue
        x = exitx.get(mint)
        if x is None:
            continue  # exit horizon not reached yet
        # Only ~15% of tokens have liquidity data. Rather than silently DROP
        # the other 85% (the selection bias that tainted earlier runs), assume
        # a conservative liquidity floor when it's missing — this OVER-states
        # slippage (pessimistic = safe), keeping the full, representative sample.
        e_liq = e["liquidity_usd"] if e["liquidity_usd"] else _LIQ_FALLBACK
        x_liq = x["liquidity_usd"] if x["liquidity_usd"] else _LIQ_FALLBACK
        if e["liquidity_usd"] and x["liquidity_usd"]:
            real_liq += 1
        ret = realized_return(
            e["price_usd"], e_liq, x["price_usd"], x_liq, size_usd, bool(x["delisted"]),
        )
        if ret is None:
            continue
        v = verdict.get(mint, {})
        out.append({"ts": first_seen.get(mint, 0), "ret": ret,
                    "p2": v.get(2), "p4": v.get(4), "p5": v.get(5)})
    out.sort(key=lambda x: x["ts"])
    _coverage["real_liq"] = real_liq
    _coverage["total"] = len(out)
    return out


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

def _is_candidate(r: dict) -> bool:
    return r["p2"] == 1 and r["p4"] == 1 and r["p5"] == 1


def _ret(v: Optional[float]) -> str:
    if v is None:
        return "    —  "
    col = "\033[92m" if v >= 0 else "\033[91m"
    return f"{col}{v:+7.1f}%\033[0m"


async def report(exit_label: str, size_usd: float) -> None:
    recs = await _load(settings.database_path, exit_label, size_usd)
    print("\033[1m=== WALK-FORWARD VALIDATION (realized, slippage-adjusted) ===\033[0m")
    print(f"Trade size ${size_usd:.0f}   entry T0 → exit {exit_label}   "
          f"slippage: constant-product")
    if len(recs) < 20:
        print(f"\033[93mOnly {len(recs)} tokens reached the {exit_label} exit — "
              f"too few to validate. Let more data mature.\033[0m")
        return

    cut = split_index([r["ts"] for r in recs])
    train, test = recs[:cut], recs[cut:]
    real = _coverage["real_liq"]
    tot = _coverage["total"] or 1
    print(f"Split: train={len(train)} (older) | test={len(test)} (newer)")
    print(f"Liquidity coverage: {real}/{tot} ({real/tot*100:.0f}%) had real liquidity; "
          f"rest used ${_LIQ_FALLBACK:.0f} floor for slippage\n")

    base_tr = _stats([r["ret"] for r in train])
    base_te = _stats([r["ret"] for r in test])
    # MEDIAN is the headline (robust to memecoin fat tails / data glitches);
    # mean is shown too but a single moonshot/outlier dominates it.
    print(f"  Baseline median (all):   train {_ret(base_tr['median'])}  test {_ret(base_te['median'])}"
          f"   \033[90m[mean {_ret(base_tr['mean'])}/{_ret(base_te['mean'])}]\033[0m")
    print()
    print(f"  {'gate / cohort':<22}{'tr med':>9}{'te med':>9}{'tr win':>8}{'te win':>8}  verdict")
    print("  " + "─" * 66)

    gates = [
        ("P2 holders", lambda r: r["p2"] == 1),
        ("P4 liquidity", lambda r: r["p4"] == 1),
        ("P5 on-chain", lambda r: r["p5"] == 1),
        ("CANDIDATE (2&4&5)", _is_candidate),
    ]
    for label, pred in gates:
        tr = _stats([r["ret"] for r in train if pred(r)])
        te = _stats([r["ret"] for r in test if pred(r)])
        if tr["n"] < 5 or te["n"] < 5:
            print(f"  {label:<22}{'—':>9}{'—':>9}{'':>8}{'':>8}  "
                  f"\033[90minsufficient (tr={tr['n']} te={te['n']})\033[0m")
            continue
        # Real, out-of-sample edge = median beats baseline median in BOTH windows.
        tr_edge = tr["median"] - base_tr["median"]
        te_edge = te["median"] - base_te["median"]
        if tr_edge > 0 and te_edge > 0:
            verdict = "\033[92m✓ HOLDS out-of-sample\033[0m"
        elif tr_edge > 0 >= te_edge:
            verdict = "\033[91m✗ overfit (train-only)\033[0m"
        else:
            verdict = "\033[90m· no edge\033[0m"
        print(f"  {label:<22}{_ret(tr['median'])}{_ret(te['median'])}"
              f"{tr['win']:>7.0f}%{te['win']:>7.0f}%  {verdict}")

    print()
    print("\033[90mHeadline = MEDIAN realized return (robust to fat-tail outliers); "
          "win% = share profitable. Edge = cohort median minus baseline median, "
          "per window. HOLDS = positive in train AND test. Net of slippage on both legs.\033[0m")


def main() -> None:
    ap = argparse.ArgumentParser(description="Walk-forward realized-return validation")
    ap.add_argument("--size", type=float, default=100.0, help="trade size USD (slippage)")
    ap.add_argument("--exit", default="30m", help="exit horizon label (e.g. 5m, 30m, 1h)")
    args = ap.parse_args()
    asyncio.run(report(args.exit, args.size))


if __name__ == "__main__":
    main()
