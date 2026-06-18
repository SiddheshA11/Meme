"""Reverse-engineering / edge analysis — learn from winners AND dumpers.

In paper mode EVERY token is forward-tracked, including those the filters
rejected. That rejected set is the control group: by comparing the stored
filter metrics of tokens that PUMPED against those that DUMPED, we can see
which gates actually have predictive edge — and where the thresholds should
really sit.

For each token with mature forward data we compute:
  peak_return  — best (price-T0)/T0 across all interval snapshots
  last_return  — return at the latest snapshot (delisted ⇒ -100%)

and bucket it:
  WINNER  peak_return >= +WINNER_PEAK_PCT
  DUMPER  last_return <= DUMPER_LAST_PCT  (or delisted)
  (a token can be both: pumped then dumped — counted as WINNER for "could we
   have caught the pump", and separately flagged 'pump_then_dump')

Then for each filter metric we report the winner-vs-dumper split and whether
the metric separates them — i.e. whether the gate earns its place.

Usage:
    python backtest.py                 # full report
    python backtest.py --min-horizon 3600   # only tokens with >=1h of data
"""
from __future__ import annotations

import argparse
import asyncio
import statistics
from typing import Optional

import aiosqlite

from core.config import settings

# Classification thresholds (tune to taste).
WINNER_PEAK_PCT = 50.0    # ever rose >= +50% from entry
DUMPER_LAST_PCT = -50.0   # ended <= -50% (or delisted)

# Metrics to mine: (json phase, json key, label, direction)
# direction "low" = winners expected LOWER; "high" = winners expected HIGHER.
# Every entry is a CANDIDATE gate — recorded-only until the data shows edge.
_METRICS = [
    # --- holders / distribution (P2) ---
    (2, "top10_pct",          "top-10 holders %",    "low"),
    (2, "top5_pct",           "top-5 holders %",     "low"),
    (2, "top1_pct",           "largest holder %",    "low"),
    (2, "holder_count",       "holder count",        "high"),
    (2, "insider_pct",        "insider %",           "low"),
    # --- liquidity / market (P4) ---
    (4, "ratio",              "liq/mcap ratio",      "high"),
    (4, "liquidity_usd",      "liquidity $",         "high"),
    (4, "mcap_usd",           "market cap $",        "high"),
    (4, "turnover_h24",       "turnover (vol/liq)",  "high"),
    (4, "vol_mcap_h24",       "vol/mcap 24h",        "high"),
    # --- activity / momentum (P4) ---
    (4, "volume_h24",         "volume 24h $",        "high"),
    (4, "volume_h1",          "volume 1h $",         "high"),
    (4, "txns_h1",            "txns 1h",             "high"),
    (4, "buy_sell_ratio_h1",  "buy/sell ratio 1h",   "high"),
    (4, "price_change_h1",    "price chg 1h %",      "high"),
    (4, "price_change_m5",    "price chg 5m %",      "high"),
    (4, "pair_age_min",       "pair age (min)",      "high"),
    # --- security / provenance (P1) ---
    (1, "lp_locked_pct",      "LP locked %",         "high"),
    (1, "score_normalised",   "rugcheck risk score", "low"),
    (1, "risk_count",         "risk flag count",     "low"),
    (1, "rugged_flag",        "rugged flag",         "low"),
    (1, "graph_insiders",     "insider graph",       "low"),
    (1, "creator_tokens_count", "creator #tokens",   "low"),
    (1, "creator_balance",    "creator balance",     "low"),
    # --- on-chain (P5, Helius) ---
    (5, "onchain_holder_count", "on-chain holders",  "high"),
    (5, "onchain_top10_pct",    "on-chain top-10 %", "low"),
    (5, "onchain_top1_pct",     "on-chain top-1 %",  "low"),
    # --- derived from forward snapshots (synthetic phase 0) ---
    (0, "holder_growth_pct",    "holder growth %",   "high"),
]


async def _load(db_path: str, min_horizon: int) -> list[dict]:
    """Return per-token records: forward returns + all stored filter metrics."""
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row

        # T0 baseline price per token (non-delisted, positive).
        t0 = {r["token_mint"]: r["price_usd"] for r in await (await db.execute(
            "SELECT token_mint, price_usd FROM price_snapshots "
            "WHERE interval_label='T0' AND delisted=0 AND price_usd>0"
        )).fetchall()}

        # Forward snapshots (exclude T0).
        snaps = await (await db.execute(
            "SELECT token_mint, interval_label, price_usd, delisted "
            "FROM price_snapshots WHERE interval_label != 'T0'"
        )).fetchall()

        # All stored phase metrics, keyed by (mint, phase).
        metric_rows = await (await db.execute(
            "SELECT token_mint, phase, raw_json FROM phase_results WHERE raw_json IS NOT NULL"
        )).fetchall()

        # Holder counts across checkpoints → holder-growth velocity (T0 → peak).
        hc_rows = await (await db.execute(
            "SELECT token_mint, interval_label, holder_count FROM price_snapshots "
            "WHERE holder_count IS NOT NULL"
        )).fetchall()

    holder_growth: dict[str, float] = {}
    _hc: dict[str, dict[str, int]] = {}
    for r in hc_rows:
        _hc.setdefault(r["token_mint"], {})[r["interval_label"]] = r["holder_count"]
    for mint, by_label in _hc.items():
        base = by_label.get("T0")
        later = [v for lbl, v in by_label.items() if lbl != "T0"]
        if base and base > 0 and later:
            holder_growth[mint] = (max(later) - base) / base * 100.0

    # interval label → seconds, for horizon filtering
    secs_of = {lbl: s for s, lbl in settings.interval_labels.items()}

    by_token: dict[str, dict] = {}
    for r in snaps:
        mint = r["token_mint"]
        if mint not in t0:
            continue
        rec = by_token.setdefault(mint, {"returns": {}, "delisted": False, "max_secs": 0})
        secs = secs_of.get(r["interval_label"], 0)
        if r["delisted"]:
            ret = -100.0
            rec["delisted"] = True
        elif r["price_usd"]:
            ret = (r["price_usd"] - t0[mint]) / t0[mint] * 100.0
        else:
            continue
        rec["returns"][secs] = ret
        rec["max_secs"] = max(rec["max_secs"], secs)

    # Attach metrics (parse json).
    import json
    metrics_by_token: dict[str, dict] = {}
    for r in metric_rows:
        try:
            d = json.loads(r["raw_json"])
        except (ValueError, TypeError):
            continue
        m = metrics_by_token.setdefault(r["token_mint"], {})
        for k, v in d.items():
            m[(r["phase"], k)] = v

    out = []
    for mint, rec in by_token.items():
        if rec["max_secs"] < min_horizon or not rec["returns"]:
            continue
        peak = max(rec["returns"].values())
        last = rec["returns"][max(rec["returns"])]  # at the longest horizon seen
        metrics = dict(metrics_by_token.get(mint, {}))
        if mint in holder_growth:
            metrics[(0, "holder_growth_pct")] = holder_growth[mint]
        out.append({
            "mint": mint,
            "peak": peak,
            "last": last,
            "delisted": rec["delisted"],
            "metrics": metrics,
        })
    return out


def _bucket(records: list[dict]) -> tuple[list, list, list]:
    winners, dumpers, neutral = [], [], []
    for r in records:
        is_w = r["peak"] >= WINNER_PEAK_PCT
        is_d = r["last"] <= DUMPER_LAST_PCT or r["delisted"]
        if is_w:
            winners.append(r)
        elif is_d:
            dumpers.append(r)
        else:
            neutral.append(r)
    return winners, dumpers, neutral


def _metric_values(records: list[dict], phase: int, key: str) -> list[float]:
    out = []
    for r in records:
        v = r["metrics"].get((phase, key))
        if isinstance(v, bool):  # skip bools here; handled separately
            continue
        if isinstance(v, (int, float)):
            out.append(float(v))
    return out


def _fmt(v: Optional[float]) -> str:
    if v is None:
        return "   n/a"
    if abs(v) >= 1000:
        return f"{v:>8.0f}"
    return f"{v:>8.2f}"


async def report(min_horizon: int) -> None:
    records = await _load(settings.database_path, min_horizon)
    winners, dumpers, neutral = _bucket(records)
    nW, nD = len(winners), len(dumpers)

    print("\033[1m=== EDGE ANALYSIS — winners vs dumpers ===\033[0m")
    hz = settings.interval_labels.get(min_horizon, f"{min_horizon}s")
    print(f"Sample: {len(records)} tokens with >= {hz} of forward data")
    print(f"  \033[92mWINNERS\033[0m (peak >= +{WINNER_PEAK_PCT:.0f}%): {nW}")
    print(f"  \033[91mDUMPERS\033[0m (last <= {DUMPER_LAST_PCT:.0f}% or delisted): {nD}")
    print(f"  neutral: {len(neutral)}")
    print()

    if nW < 3 or nD < 3:
        print("\033[93mNot enough winners/dumpers yet for a stable signal "
              "(need >= 3 of each). Let the scanner accumulate forward data — "
              "the longer it runs, the sharper this gets.\033[0m")
        if not records:
            return

    print(f"  {'metric':<20}{'winners':>10}{'dumpers':>10}{'edge?':>14}")
    print("  " + "─" * 54)
    for phase, key, label, direction in _METRICS:
        wv = _metric_values(winners, phase, key)
        dv = _metric_values(dumpers, phase, key)
        if len(wv) < 2 or len(dv) < 2:
            print(f"  {label:<20}{'—':>10}{'—':>10}{'(sparse)':>14}")
            continue
        wm, dm = statistics.median(wv), statistics.median(dv)
        # Does the metric separate winners/dumpers in the expected direction?
        if direction == "low":
            edge = "✓ winners lower" if wm < dm else "✗ no edge"
        else:
            edge = "✓ winners higher" if wm > dm else "✗ no edge"
        color = "\033[92m" if edge.startswith("✓") else "\033[90m"
        print(f"  {label:<20}{_fmt(wm)}{_fmt(dm)}  {color}{edge:>12}\033[0m")

    # Boolean metrics (authority revoked) — share of each bucket that is True.
    print()
    for phase, key, label in [
        (1, "mint_authority_revoked", "mint revoked"),
        (1, "freeze_authority_revoked", "freeze revoked"),
    ]:
        wt = [r["metrics"].get((phase, key)) for r in winners]
        dt = [r["metrics"].get((phase, key)) for r in dumpers]
        wpct = _true_pct(wt)
        dpct = _true_pct(dt)
        print(f"  {label:<20}{_fmt(wpct)}%{'':1}{_fmt(dpct)}%")

    # Threshold hint for the dominant gate (top-10 %).
    print()
    _threshold_hint(winners, dumpers, 2, "top10_pct", "top-10 holders %", settings.top10_max_pct)


def _true_pct(vals: list) -> Optional[float]:
    bools = [v for v in vals if isinstance(v, bool)]
    if not bools:
        return None
    return sum(bools) / len(bools) * 100.0


def _threshold_hint(winners, dumpers, phase, key, label, current) -> None:
    wv = sorted(_metric_values(winners, phase, key))
    dv = sorted(_metric_values(dumpers, phase, key))
    if len(wv) < 3 or len(dv) < 3:
        print(f"\033[90mThreshold hint for {label}: insufficient data.\033[0m")
        return
    import statistics as st
    w_p75 = wv[int(len(wv) * 0.75)]
    print(f"\033[1mThreshold hint — {label}\033[0m (current gate: {current:.0f})")
    print(f"  75% of WINNERS were below {w_p75:.1f}; winner median "
          f"{st.median(wv):.1f}, dumper median {st.median(dv):.1f}.")
    print(f"  → a gate near {w_p75:.0f} would keep most winners while cutting "
          f"the more concentrated dumpers.")


def main() -> None:
    ap = argparse.ArgumentParser(description="Winner/dumper edge analysis")
    ap.add_argument("--min-horizon", type=int, default=3600,
                    help="only tokens with at least this many seconds of forward data")
    args = ap.parse_args()
    asyncio.run(report(args.min_horizon))


if __name__ == "__main__":
    main()
