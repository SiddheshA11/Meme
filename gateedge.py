"""Gate-edge analysis — does each filter actually have predictive edge?

The missed-winner analysis showed our gates rejected ~100 tokens that later
pumped while catching almost none. But rejection is only bad if the rejected
pool was actually FULL of winners — a gate that rejects 100 pumpers but 5000
dumpers may still be doing its job. This module settles it per gate.

For each implemented gate (P1 security, P2 holders, P4 liquidity) we split the
forward-tracked universe into the cohort the gate PASSED vs the cohort it
REJECTED, and compare their realized outcomes:

    win rate  = % of cohort that peaked >= +WINNER_PCT
    median / mean peak return

The "lift" is (passed win rate − rejected win rate). A gate with positive lift
is doing real work — tokens it passes win more often than tokens it rejects.
A gate with ~zero or negative lift is not selecting for upside and should be
loosened, re-designed, or dropped.

Usage:
    python gateedge.py                # uses peak >= +50% as "winner"
    python gateedge.py --winner 100
"""
from __future__ import annotations

import argparse
import asyncio
import statistics
from typing import Optional

import aiosqlite

from core.config import settings
from storage import db as storage_db

WINNER_PCT = 50.0

_GATES = [(1, "P1 security (RugCheck)"), (2, "P2 holders"), (4, "P4 liquidity"),
          (5, "P5 on-chain holders")]


def cohort_stats(peaks: list[float], winner_pct: float) -> dict:
    """Win rate / median / mean over a cohort's peak returns."""
    if not peaks:
        return {"n": 0, "win_rate": None, "median": None, "mean": None}
    wins = sum(1 for p in peaks if p >= winner_pct)
    return {
        "n": len(peaks),
        "win_rate": wins / len(peaks) * 100.0,
        "median": statistics.median(peaks),
        "mean": statistics.mean(peaks),
    }


def lift(passed: dict, rejected: dict) -> Optional[float]:
    """Win-rate lift from passing the gate; None if either cohort is empty."""
    if passed["win_rate"] is None or rejected["win_rate"] is None:
        return None
    return passed["win_rate"] - rejected["win_rate"]


async def _load(db_path: str) -> list[dict]:
    """Per token: peak forward return + each gate verdict (1/0/None).

    Flat scans + an in-memory join, NOT per-token correlated subqueries (this
    query had eight) — that pattern is pathologically slow at this table's
    volume (proven: 5+ min for a single such subquery in a COUNT against ~20k
    tokens). One GROUP BY pass over price_snapshots covers peak/count/delisted
    together; t0 price is a second flat scan; gate verdicts use the shared
    storage.db.phase_verdicts helper.
    """
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        t0_rows = await (await db.execute(
            "SELECT token_mint, price_usd FROM price_snapshots "
            "WHERE interval_label='T0' AND delisted=0 AND price_usd>0"
        )).fetchall()
        fwd_rows = await (await db.execute("""
            SELECT token_mint,
                   MAX(CASE WHEN delisted=0 THEN price_usd END) peakp,
                   COUNT(*) nfwd,
                   MAX(delisted) anydelisted
            FROM price_snapshots
            WHERE interval_label != 'T0'
            GROUP BY token_mint
        """)).fetchall()
    t0p_of = {r["token_mint"]: r["price_usd"] for r in t0_rows}
    fwd_of = {r["token_mint"]: r for r in fwd_rows}
    verdicts_of = await storage_db.phase_verdicts([1, 2, 4, 5], db_path=db_path)

    out = []
    for mint, t0p in t0p_of.items():
        fwd = fwd_of.get(mint)
        if not t0p or not fwd or not fwd["nfwd"]:
            continue
        # Peak return; if it only ever went delisted, treat peak as -100.
        if fwd["peakp"]:
            peak = (fwd["peakp"] - t0p) / t0p * 100.0
        elif fwd["anydelisted"]:
            peak = -100.0
        else:
            continue
        v = verdicts_of.get(mint, {})
        # NOTE: p5 was missing here pre-existing this fix — _GATES includes
        # P5 but _load never returned it, so `make gateedge` crashed with a
        # KeyError the first time anyone ran it after P5 was added. Track it.
        out.append({"peak": peak, "p1": v.get(1), "p2": v.get(2),
                    "p4": v.get(4), "p5": v.get(5)})
    return out


async def report(winner_pct: float) -> None:
    records = await _load(settings.database_path)
    print("\033[1m=== GATE-EDGE ANALYSIS ===\033[0m")
    print(f"Universe: {len(records)} forward-tracked tokens   "
          f"(winner = peak >= +{winner_pct:.0f}%)\n")
    if not records:
        print("No forward data yet."); return

    base_wr = cohort_stats([r["peak"] for r in records], winner_pct)["win_rate"]
    print(f"Baseline win rate (all tokens): {base_wr:.1f}%\n")

    print(f"  {'gate':<24}{'cohort':>9}{'n':>6}{'win%':>8}{'medianΔ':>10}{'lift':>9}")
    print("  " + "─" * 66)
    for phase, label in _GATES:
        key = {1: "p1", 2: "p2", 4: "p4", 5: "p5"}[phase]
        passed = cohort_stats([r["peak"] for r in records if r[key] == 1], winner_pct)
        rejected = cohort_stats([r["peak"] for r in records if r[key] == 0], winner_pct)
        lf = lift(passed, rejected)
        _row(label, "passed", passed)
        _row("", "rejected", rejected)
        if lf is None:
            verdict = "\033[90minsufficient data\033[0m"
        elif lf > 5:
            verdict = f"\033[92m+{lf:.0f}pts → KEEP\033[0m"
        elif lf < -5:
            verdict = f"\033[91m{lf:.0f}pts → HARMFUL\033[0m"
        else:
            verdict = f"\033[93m{lf:+.0f}pts → NO EDGE\033[0m"
        print(f"  {'→ '+label:<24}{'':9}{'':6}{'':8}{'':10}  {verdict}")
        print()

    print("\033[90mPositive lift = gate passes winners more often than it rejects them. "
          "Zero/negative lift = the gate isn't selecting for upside.\033[0m")


def _row(label: str, cohort: str, st: dict) -> None:
    if st["n"] == 0:
        print(f"  {label:<24}{cohort:>9}{0:>6}{'—':>8}{'—':>10}")
        return
    print(f"  {label:<24}{cohort:>9}{st['n']:>6}{st['win_rate']:>7.0f}%"
          f"{st['median']:>+9.0f}%")


def main() -> None:
    ap = argparse.ArgumentParser(description="Per-gate predictive-edge analysis")
    ap.add_argument("--winner", type=float, default=WINNER_PCT,
                    help="peak %% gain that defines a winner")
    args = ap.parse_args()
    asyncio.run(report(args.winner))


if __name__ == "__main__":
    main()
