"""Missed-winner analysis — why are we NOT catching tokens that pumped?

There are two distinct ways a winner slips past us, and they call for
different fixes:

  ANALYSIS GAP   — a token we DID ingest and forward-track pumped, but never
                   became a candidate. Either a gate rejected it (the filter
                   working) or a gate stayed UNKNOWN because we lacked data
                   (RugCheck not indexed, no DEX pair yet). The unknown bucket
                   is the real miss: we couldn't judge it, so we excluded it.

  DISCOVERY GAP  — a winner that NEVER entered our DB at all. We compare
                   GeckoTerminal's trending top performers against everything
                   we've ingested; anything trending hard that we never saw is
                   a hole in our discovery sources.

Usage:
    python missed.py                  # both analyses
    python missed.py --pump 100       # "winner" = peaked >= +100%
"""
from __future__ import annotations

import argparse
import asyncio
from typing import Optional

import aiosqlite

from core.config import settings
from core.http import HTTPClient
from storage import db as storage_db

_TRENDING_URL = "https://api.geckoterminal.com/api/v2/networks/solana/trending_pools"


def classify(verdicts: dict[int, Optional[int]]) -> str:
    """Classify a pumped token by its CANDIDATE-gate verdicts.

    ``settings.candidate_gates`` (core.config) is the single source of truth for
    which phases gate a candidate — currently P4 only. The other gates (P2/P5)
    are still recorded and reported in the blocked-by breakdown (track
    everything), but they don't decide caught/rejected/missed here.

    ``verdicts`` maps phase number → tri-state verdict (1 / 0 / None).
    'rejected' — a candidate gate said no (0): the filter intentionally cut it.
    'caught'   — all candidate gates said yes (1): we'd have flagged it.
    'missed'   — none said no, but ≥1 was UNKNOWN (None): couldn't judge it.
    """
    relevant = [verdicts.get(g) for g in settings.candidate_gates]
    if any(v == 0 for v in relevant):
        return "rejected"
    if all(v == 1 for v in relevant):
        return "caught"
    return "missed"


# ---------------------------------------------------------------------------
# Analysis gap (DB only)
# ---------------------------------------------------------------------------

async def _analysis_gap(db_path: str, pump_pct: float) -> dict:
    """Per token: peak forward return + each implemented gate's verdict.

    Three flat scans + an in-memory join, NOT per-token correlated subqueries
    (6 of them, one per column) — that pattern is pathologically slow at this
    table's volume (proven: 5+ min for a single such subquery in a COUNT
    against ~20k tokens; this query had six).
    """
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        t0_rows = await (await db.execute(
            "SELECT token_mint, price_usd FROM price_snapshots "
            "WHERE interval_label='T0' AND delisted=0 AND price_usd>0"
        )).fetchall()
        peak_rows = await (await db.execute(
            "SELECT token_mint, MAX(price_usd) peakp FROM price_snapshots "
            "WHERE interval_label!='T0' AND delisted=0 GROUP BY token_mint"
        )).fetchall()
    t0p_of = {r["token_mint"]: r["price_usd"] for r in t0_rows}
    peakp_of = {r["token_mint"]: r["peakp"] for r in peak_rows}
    verdicts_of = await storage_db.phase_verdicts([1, 2, 4, 5], db_path=db_path)

    caught = rejected = missed = 0
    blocked = {"P2 (holders)": 0, "P4 (liquidity)": 0, "P5 (on-chain holders)": 0}
    examples: list[tuple[str, float, str]] = []
    for mint, t0p in t0p_of.items():
        peakp = peakp_of.get(mint)
        if not t0p or not peakp:
            continue
        peak = (peakp - t0p) / t0p * 100.0
        if peak < pump_pct:
            continue  # not a winner
        v = verdicts_of.get(mint, {})
        # Only the required gates (P2/P4/P5) determine caught/rejected/missed.
        verdicts = {"P2 (holders)": v.get(2), "P4 (liquidity)": v.get(4),
                    "P5 (on-chain holders)": v.get(5)}
        kind = classify({2: v.get(2), 4: v.get(4), 5: v.get(5)})
        if kind == "rejected":
            rejected += 1
        elif kind == "caught":
            caught += 1
        else:
            missed += 1
            # Which gate(s) were unknown (None) — the reason we couldn't judge.
            unknown = [g for g, val in verdicts.items() if val is None]
            for g in unknown:
                blocked[g] += 1
            if len(examples) < 10:
                examples.append((mint, peak, ", ".join(unknown)))
    return {"caught": caught, "rejected": rejected, "missed": missed,
            "blocked": blocked, "examples": examples}


# ---------------------------------------------------------------------------
# Discovery gap (external feed vs our DB)
# ---------------------------------------------------------------------------

async def _discovery_gap(db_path: str, http: HTTPClient, min_h24: float) -> dict:
    try:
        data = await http.get_json(f"{_TRENDING_URL}?page=1")
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}
    pools = data.get("data", []) if isinstance(data, dict) else []

    trending: list[tuple[str, float, str]] = []
    for p in pools:
        try:
            mint = p["relationships"]["base_token"]["data"]["id"].replace("solana_", "")
            attr = p["attributes"]
            h24 = attr.get("price_change_percentage", {}).get("h24")
            name = attr.get("name", "?")
            trending.append((mint, float(h24) if h24 is not None else 0.0, name))
        except (KeyError, TypeError, ValueError):
            continue

    async with aiosqlite.connect(db_path) as db:
        known = {r[0] for r in await (await db.execute("SELECT mint FROM tokens")).fetchall()}

    in_db = [t for t in trending if t[0] in known]
    missed = [t for t in trending if t[0] not in known and t[1] >= min_h24]
    return {"checked": len(trending), "in_db": len(in_db),
            "missed": sorted(missed, key=lambda x: x[1], reverse=True)}


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

async def report(pump_pct: float, min_h24: float) -> None:
    db_path = settings.database_path
    ag = await _analysis_gap(db_path, pump_pct)

    print("\033[1m=== MISSED-WINNER ANALYSIS ===\033[0m\n")
    print(f"\033[1mANALYSIS GAP\033[0m — tokens we tracked that pumped >= +{pump_pct:.0f}%:")
    total = ag["caught"] + ag["rejected"] + ag["missed"]
    if total == 0:
        print("  (no tokens have pumped that hard in the sample yet)\n")
    else:
        print(f"  \033[92mcaught\033[0m (passed all gates):      {ag['caught']}")
        print(f"  rejected by a gate (filtered):    {ag['rejected']}")
        print(f"  \033[91mMISSED\033[0m (a gate was UNKNOWN):     {ag['missed']}   ← coverage gap")
        if ag["missed"]:
            print("    blocked by an unknown verdict on:")
            for gate, n in sorted(ag["blocked"].items(), key=lambda x: -x[1]):
                if n:
                    print(f"      {gate:<26} {n}")
            print("    examples (pumped but un-judgeable):")
            for mint, peak, why in ag["examples"][:6]:
                print(f"      {mint[:16]}…  +{peak:.0f}%   unknown: {why}")
        print()

    print(f"\033[1mDISCOVERY GAP\033[0m — GeckoTerminal trending vs our DB:")
    http = HTTPClient()
    try:
        dg = await _discovery_gap(db_path, http, min_h24)
    finally:
        await http.close()
    if "error" in dg:
        print(f"  (trending feed unavailable: {dg['error']})")
        return
    print(f"  trending tokens checked:   {dg['checked']}")
    print(f"  already in our DB:         {dg['in_db']}")
    print(f"  \033[91mNEVER ingested\033[0m (h24 >= +{min_h24:.0f}%): {len(dg['missed'])}   ← discovery holes")
    for mint, h24, name in dg["missed"][:10]:
        print(f"      {mint[:16]}…  h24 +{h24:.0f}%   {name}")
    if not dg["missed"]:
        print("      (every hard-trending token was in our DB — good coverage)")


def main() -> None:
    ap = argparse.ArgumentParser(description="Why are we missing winners?")
    ap.add_argument("--pump", type=float, default=50.0,
                    help="peak %% gain that defines a 'winner' for the analysis gap")
    ap.add_argument("--min-h24", type=float, default=50.0,
                    help="min 24h %% gain for a trending token to count as a missed winner")
    args = ap.parse_args()
    asyncio.run(report(args.pump, args.min_h24))


if __name__ == "__main__":
    main()
