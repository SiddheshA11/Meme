"""Web dashboard for the Solana token scanner.

Serves a dark-theme HTML page that auto-refreshes every 5 s by polling
a local JSON API backed by scanner.db.  No extra dependencies — uses
aiohttp.web which is already in requirements.txt.

Usage:
    python dashboard.py           # port 8080
    python dashboard.py --port 3000
    make dashboard
Then open http://localhost:8080
"""
from __future__ import annotations

import argparse
import asyncio
import json
import time
from datetime import datetime, timezone
from typing import Any, Optional

import aiosqlite
from aiohttp import web

from core.config import settings
from core.http import APIError, close_client, get_client
from ingest.poller import _DEFAULT_PAIRS_LIMITER, _liq_usd, _safe_top_float

# ---------------------------------------------------------------------------
# Live price cache — kept fresh by a background task so the "Now Δ" column
# reflects the CURRENT price between scheduled forward checks, without each
# page load triggering API calls.
#
# Uses DexScreener's BATCH token endpoint (up to 30 mints per call), so one
# refresh cycle is 1-2 HTTP calls regardless of survivor count — keeping the
# cache genuinely fresh instead of crawling through per-token rate limits.
# ---------------------------------------------------------------------------

# cache: {mint: {"price": float, "vol_h1": float}}
_live_prices: dict[str, dict] = {}
_live_prices_ok_ts: float = 0.0    # timestamp of last refresh that returned ≥1 price
_LIVE_REFRESH_SECS = 6.0
_LIVE_STALE_SECS = 30.0            # clear cache after this many seconds without data
_LIVE_MAX_TOKENS = 60   # cap live tracking to the most-recent survivors
_SURVIVOR_RENDER_LIMIT = 100  # cap the survivors table; true count shown separately
_DEAD_VOL_USD = 50.0    # < this 1h volume ⇒ "dead" (price won't move)
_DEX_BATCH = "https://api.dexscreener.com/tokens/v1/solana/{mints}"
_BATCH_SIZE = 30


async def _batch_live_prices(http, mints: list[str]) -> dict[str, dict]:
    """Fetch current price + 1h volume for many mints (DexScreener batch endpoint).

    Returns {mint: {"price", "vol_h1"}}. Highest-liquidity pair per mint wins.
    Mints absent from the response are omitted (they keep their last value).

    Note: DexScreener's tokens/v1 endpoint requires the token to be indexed in
    DexScreener's search index, which can take minutes-to-hours for brand-new
    Meteora/pump.fun pools. Tokens not yet indexed return no data here — the
    caller treats that as "no live price available" (is_live=False) rather than
    showing stale data.
    """
    out: dict[str, dict] = {}
    for i in range(0, len(mints), _BATCH_SIZE):
        chunk = mints[i:i + _BATCH_SIZE]
        url = _DEX_BATCH.format(mints=",".join(chunk))
        try:
            data = await http.get_json(url, limiter=_DEFAULT_PAIRS_LIMITER)
        except APIError as exc:
            logger.debug("Live price batch miss: %s", exc)
            continue
        if not isinstance(data, list):
            continue
        best: dict[str, float] = {}   # mint -> liquidity of chosen pair
        for p in data:
            if not isinstance(p, dict):
                continue
            base = (p.get("baseToken") or {}).get("address")
            if not base:
                continue
            liq = _liq_usd(p)
            if base not in best or liq > best[base]:
                best[base] = liq
                price = _safe_top_float(p, "priceUsd")
                vol = _safe_top_float(p.get("volume") or {}, "h1") \
                    if isinstance(p.get("volume"), dict) else None
                if price:
                    out[base] = {"price": price, "vol_h1": vol or 0.0}
    return out


async def _candidate_mints(db: "aiosqlite.Connection") -> dict[str, int]:
    """{mint: first_seen_ts} for every token that AFFIRMATIVELY passed every
    gate in ``settings.candidate_gates`` — newest-first ordering is the
    caller's job.

    Deliberately a FLAT SCAN + in-memory join, not a per-row correlated
    subquery (``(SELECT passed FROM phase_results WHERE token_mint=t.mint ...)
    = 1`` evaluated once per token). That pattern was already proven
    "minutes-slow" on this table at 12k tokens in validate.py and is exactly
    what re-appeared here once candidate_gates loosened to P4-only (~9% of all
    tokens, thousands of rows) — COUNT/SELECT with it pegs the CPU and hangs
    the whole dashboard. Two cheap flat reads + a Python set, like validate.py.
    """
    gates = settings.candidate_gates
    token_rows = await (await db.execute("SELECT mint, first_seen_ts FROM tokens")).fetchall()
    if not gates:
        return {r["mint"]: r["first_seen_ts"] for r in token_rows}
    placeholders = ",".join("?" * len(gates))
    phase_rows = await (await db.execute(
        f"SELECT token_mint, phase, passed FROM phase_results WHERE phase IN ({placeholders})",
        gates,
    )).fetchall()
    verdicts: dict[str, dict[int, Optional[int]]] = {}
    for r in phase_rows:
        verdicts.setdefault(r["token_mint"], {})[r["phase"]] = r["passed"]
    return {
        r["mint"]: r["first_seen_ts"] for r in token_rows
        if all(verdicts.get(r["mint"], {}).get(g) == 1 for g in gates)
    }


async def _survivor_mints(db_path: str, limit: int = _LIVE_MAX_TOKENS) -> list[str]:
    """Most-recent candidate mints, newest first (candidate_gates — currently P4)."""
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        cand = await _candidate_mints(db)
    newest = sorted(cand.items(), key=lambda kv: kv[1], reverse=True)[:limit]
    return [mint for mint, _ts in newest]


async def _live_price_refresher(app: web.Application) -> None:
    """Periodically refresh live prices for current survivors into the cache.

    On success (≥1 price returned) the cache is updated and the ok-timestamp
    advances. When the batch returns empty — either because DexScreener hasn't
    indexed these brand-new tokens yet, or the API is down — we leave the
    previous entries in place for up to ``_LIVE_STALE_SECS`` seconds, then
    clear them entirely. This gives the dashboard an honest "no live data"
    signal (is_live=False → "Now Δ" falls back to last snapshot) instead of
    showing a frozen price with a green dot.

    Errors are logged at WARNING so failures are visible without crashing.
    """
    global _live_prices_ok_ts
    http = get_client()
    db_path = app["db_path"]
    try:
        while True:
            try:
                mints = await _survivor_mints(db_path)
                fresh = await _batch_live_prices(http, mints)
                if fresh:
                    _live_prices.clear()
                    _live_prices.update(fresh)
                    _live_prices_ok_ts = time.time()
                elif time.time() - _live_prices_ok_ts > _LIVE_STALE_SECS:
                    # No data for too long — clear so is_live=False everywhere.
                    if _live_prices:
                        logger.warning(
                            "Live prices: no data from DexScreener batch for %.0fs "
                            "(tokens may not be indexed yet) — clearing cache",
                            time.time() - _live_prices_ok_ts,
                        )
                    _live_prices.clear()
            except Exception as exc:  # noqa: BLE001 — never let the refresher die
                logger.warning("Live price refresh error: %s", exc)
                if time.time() - _live_prices_ok_ts > _LIVE_STALE_SECS:
                    _live_prices.clear()
            await asyncio.sleep(_LIVE_REFRESH_SECS)
    except asyncio.CancelledError:
        pass

# ---------------------------------------------------------------------------
# Data layer
# ---------------------------------------------------------------------------

async def _query(db_path: str) -> dict[str, Any]:
    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row

        (total,) = await (await db.execute("SELECT COUNT(*) FROM tokens")).fetchone()

        # Phase funnel
        phase_names = {1: "Security", 2: "Holders", 3: "Smart money", 4: "Liq/McAp"}
        funnel_rows = await (await db.execute("""
            SELECT phase,
                   SUM(CASE WHEN passed=1 THEN 1 ELSE 0 END) passed,
                   SUM(CASE WHEN passed=0 THEN 1 ELSE 0 END) failed,
                   SUM(CASE WHEN passed IS NULL THEN 1 ELSE 0 END) unknown,
                   COUNT(*) total
            FROM phase_results GROUP BY phase ORDER BY phase
        """)).fetchall()
        funnel = [
            {**dict(r), "name": phase_names.get(r["phase"], f"Phase {r['phase']}")}
            for r in funnel_rows
        ]

        # Forward check summary
        check_rows = await (await db.execute(
            "SELECT status, COUNT(*) n FROM scheduled_checks GROUP BY status"
        )).fetchall()
        checks = {r["status"]: r["n"] for r in check_rows}

        # Real candidates: AFFIRMATIVELY passed every gate in candidate_gates
        # (single source of truth in core.config — currently P4 liquidity only,
        # the one gate with out-of-sample edge). P2/P5 still run and are shown as
        # signals below; they just don't block candidates. P1 is recorded-only.
        # True candidate count (P4-only is now ~9% of tokens — thousands). One
        # flat-scan helper (see _candidate_mints) instead of a correlated
        # subquery per token — that pattern hung the dashboard at this volume.
        candidates = await _candidate_mints(db)
        candidate_total = len(candidates)
        # Render only the most-recent slice; the full set lives in the DB.
        survivor_mints = sorted(
            candidates.items(), key=lambda kv: kv[1], reverse=True
        )[:_SURVIVOR_RENDER_LIMIT]

        # Unanalyzed: neither required gate (P2/P4) produced any verdict.
        (unanalyzed,) = await (await db.execute("""
            SELECT COUNT(*) FROM tokens t
            WHERE NOT EXISTS (
                SELECT 1 FROM phase_results
                WHERE token_mint=t.mint AND phase IN (2,4) AND passed IS NOT NULL
            )
        """)).fetchone()

        labels = settings.interval_labels
        intervals = [labels[s] for s in sorted(labels)]

        survivors = []
        for mint, first_seen_ts in survivor_mints:
            snaps = {r["interval_label"]: dict(r) for r in await (await db.execute(
                "SELECT interval_label, price_usd, liquidity_usd, mcap_usd, delisted "
                "FROM price_snapshots WHERE token_mint=?", (mint,)
            )).fetchall()}
            chk = {r["interval_label"]: r["status"] for r in await (await db.execute(
                "SELECT interval_label, status FROM scheduled_checks WHERE token_mint=?", (mint,)
            )).fetchall()}

            t0 = snaps.get("T0", {})
            t0_price = t0.get("price_usd")
            fwd = {}
            # Track the latest available snapshot → "current" price/%.
            cur_price = t0_price
            cur_pct = 0.0 if t0_price else None
            cur_delisted = False
            for lbl in intervals:
                s = snaps.get(lbl, {})
                if s:
                    p = s.get("price_usd")
                    delisted = bool(s.get("delisted"))
                    pct = ((p - t0_price) / t0_price * 100) if (p is not None and t0_price) else None
                    fwd[lbl] = {"price": p, "pct": pct, "delisted": delisted, "status": "done"}
                    # latest interval with data becomes "current"
                    cur_delisted = delisted
                    cur_price = 0.0 if delisted else p
                    cur_pct = -100.0 if delisted else pct
                else:
                    fwd[lbl] = {"price": None, "pct": None, "delisted": False,
                                "status": chk.get(lbl, "pending")}

            # Overlay the live price (background-refreshed) so "Now Δ" is current
            # between scheduled checkpoints, not stale to the last snapshot.
            live = _live_prices.get(mint)
            is_live = False
            is_active = False
            if live and t0_price and not cur_delisted:
                cur_price = live["price"]
                cur_pct = (cur_price - t0_price) / t0_price * 100
                is_live = True
                is_active = (live.get("vol_h1") or 0.0) >= _DEAD_VOL_USD

            survivors.append({
                "mint": mint,
                "short": mint[:8] + "…" + mint[-6:],
                "first_seen": datetime.fromtimestamp(first_seen_ts, tz=timezone.utc)
                              .strftime("%H:%M:%S"),
                "t0_price": t0_price,
                "t0_liq": t0.get("liquidity_usd"),
                "current_pct": cur_pct,
                "current_delisted": cur_delisted,
                "is_live": is_live,
                "is_active": is_active,
                "fwd": fwd,
            })

        # Recent 15 tokens (all, not just survivors)
        recent_rows = await (await db.execute("""
            SELECT t.mint, t.first_seen_ts,
                   MAX(CASE WHEN pr.phase=1 THEN pr.passed END) p1,
                   MAX(CASE WHEN pr.phase=2 THEN pr.passed END) p2,
                   MAX(CASE WHEN pr.phase=4 THEN pr.passed END) p4,
                   MAX(json_extract(pr.raw_json, '$.exit_phase')) exit_phase
            FROM tokens t
            JOIN phase_results pr ON pr.token_mint = t.mint
            GROUP BY t.mint
            ORDER BY t.first_seen_ts DESC
            LIMIT 15
        """)).fetchall()
        recent = [dict(r) for r in recent_rows]

        # ---- Shadow trades (paper positions on real Jupiter quotes) ----
        # Defensive: if the scanner hasn't created the shadow tables yet (first
        # boot before init_db), don't 500 the whole dashboard — show it empty.
        try:
            shadow = await _shadow_summary(db)
        except aiosqlite.OperationalError:
            shadow = {"open": 0, "closed": 0, "total_pnl": 0.0, "positions": []}

    return {
        "meta": {
            "tokens": total,
            "survivors": candidate_total,          # true count (table is capped)
            "survivors_shown": len(survivors),
            "unanalyzed": unanalyzed,
            "checks": checks,
            "intervals": intervals,
            "updated": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
        },
        "funnel": funnel,
        "survivors": survivors,
        "recent": recent,
        "shadow": shadow,
    }


def _position_pnl(p: dict) -> dict:
    """P&L for one shadow position: locked (realized) + mark-to-market on the
    remaining bag, expressed in $ and % of the $ deployed."""
    usd_in = p["usd_in"] or 0.0
    realized = p["realized_usd"] or 0.0
    remaining = p["tokens_remaining"] or 0
    bought = p["tokens_bought"] or 1
    last_ret = p["last_ret_pct"]
    cost_basis_rem = usd_in * remaining / bought if bought else 0.0
    unrealized = cost_basis_rem * (1 + (last_ret or 0.0) / 100.0) if remaining > 0 else 0.0
    pnl = (realized + unrealized) - usd_in
    return {
        "short": p["mint"][:6] + "…" + p["mint"][-4:],
        "mint": p["mint"],
        "strategy": p.get("strategy") or "unknown",
        "state": p["state"],
        "opened_ts": p["opened_ts"],
        "close_ts": p["close_ts"],
        "usd_in": usd_in,
        "ret_pct": last_ret,
        "peak_ret_pct": p.get("peak_ret_pct"),
        "realized_usd": realized,
        "pnl_usd": pnl,
        "pnl_pct": (pnl / usd_in * 100.0) if usd_in else None,
        "reason": p["close_reason"],
        "route": p["route_label"],
        "hold_secs": (p["close_ts"] - p["opened_ts"]) if p.get("close_ts") else None,
        "entry_age_secs": p.get("entry_token_age_secs"),
        "entry_liq": p.get("entry_liq_usd"),
        "entry_bsr": (p["entry_buys"] / max(p["entry_sells"] or 0, 1))
                      if p.get("entry_buys") else None,
    }


# --- Dead-pool phantom correction (mirrors scripts/liq_correction.py) --------
# A profitable exit into sub-floor liquidity (rugged token marked at its frozen
# price) was never realisable → re-book it as a rug. The live trader now prevents
# new phantoms, so the set is effectively STATIC: cache it and refresh lazily
# instead of running ~hundreds of per-position liquidity lookups on every 5 s poll.
_PHANTOM_FLOOR = 100.0
_PHANTOM_TTL = 90.0
_phantom_cache: dict[str, Any] = {"ts": 0.0, "ids": frozenset()}


async def _phantom_ids(db: "aiosqlite.Connection") -> frozenset:
    """Closed positions whose booked profit can't be trusted (winning exit into
    < $_PHANTOM_FLOOR liquidity). Cached for _PHANTOM_TTL seconds."""
    now = time.time()
    if now - _phantom_cache["ts"] < _PHANTOM_TTL:
        return _phantom_cache["ids"]
    ids = set()
    rows = await (await db.execute(
        "SELECT id, mint, usd_in, realized_usd, close_ts FROM shadow_positions "
        "WHERE state='closed'")).fetchall()
    for r in rows:
        if (r["realized_usd"] or 0) - (r["usd_in"] or 0) <= 0:
            continue  # only profitable exits can be phantoms
        lr = await (await db.execute(
            "SELECT liquidity_usd FROM price_snapshots "
            "WHERE token_mint=? AND price_usd IS NOT NULL AND liquidity_usd IS NOT NULL "
            "ORDER BY ABS(snapshot_ts-?) LIMIT 1", (r["mint"], r["close_ts"] or 0))).fetchone()
        if lr and lr[0] is not None and lr[0] < _PHANTOM_FLOOR:
            ids.add(r["id"])
    _phantom_cache["ts"] = now
    _phantom_cache["ids"] = frozenset(ids)
    return _phantom_cache["ids"]


async def _shadow_summary(db: "aiosqlite.Connection") -> dict[str, Any]:
    """Open + recently-closed shadow positions and aggregate P&L for the tape.

    All closed-position P&L/return is liquidity-corrected: phantom 'wins' (exits
    into dead liquidity) are re-booked as rugs via the ``phantom`` temp table JOIN,
    so the dashboard shows the honest number, not the inflated booked one."""
    # Identify (cached) the phantom positions and stage them for the JOIN.
    phantom = await _phantom_ids(db)
    await db.execute("DROP TABLE IF EXISTS phantom")
    await db.execute("CREATE TEMP TABLE phantom (id INTEGER PRIMARY KEY)")
    if phantom:
        await db.executemany("INSERT INTO phantom VALUES (?)", [(i,) for i in phantom])

    # Open positions (all of them — usually small).
    open_rows = await (await db.execute(
        "SELECT * FROM shadow_positions WHERE state='open' ORDER BY opened_ts DESC"
    )).fetchall()
    open_positions = [_position_pnl(dict(r)) for r in open_rows]

    # Recently closed — last 30. Phantom 'wins' are re-booked as rugs in-place.
    closed_rows = await (await db.execute(
        "SELECT * FROM shadow_positions WHERE state='closed' "
        "ORDER BY close_ts DESC LIMIT 30"
    )).fetchall()
    closed_positions = []
    for r in closed_rows:
        d = _position_pnl(dict(r))
        if r["id"] in phantom:
            d["pnl_usd"] = -(r["usd_in"] or 0.0)   # rug: lose the entry
            d["ret_pct"] = -100.0
            d["phantom"] = True
        closed_positions.append(d)

    # Aggregate totals (liquidity-corrected closed P&L).
    (open_n,) = await (await db.execute(
        "SELECT COUNT(*) FROM shadow_positions WHERE state='open'")).fetchone()
    (closed_n,) = await (await db.execute(
        "SELECT COUNT(*) FROM shadow_positions WHERE state='closed'")).fetchone()
    (closed_pnl,) = await (await db.execute(
        "SELECT COALESCE(SUM(CASE WHEN ph.id IS NOT NULL THEN -s.usd_in "
        "                       ELSE s.realized_usd - s.usd_in END), 0) "
        "FROM shadow_positions s LEFT JOIN phantom ph ON ph.id = s.id "
        "WHERE s.state='closed'")).fetchone()
    open_pnl = sum(p["pnl_usd"] for p in open_positions)

    # Per-strategy leaderboard (liquidity-corrected: phantom 'wins' → rugs).
    strat_rows = await (await db.execute(
        """
        SELECT strategy,
               SUM(CASE WHEN state='open'   THEN 1 ELSE 0 END) AS open_n,
               SUM(CASE WHEN state='closed' THEN 1 ELSE 0 END) AS closed_n,
               SUM(CASE WHEN state='closed'
                         AND (CASE WHEN ph.id IS NOT NULL THEN -100.0 ELSE last_ret_pct END) > 0
                    THEN 1 ELSE 0 END) AS wins,
               SUM(CASE WHEN state='closed'
                         AND (ph.id IS NOT NULL
                              OR (last_ret_pct <= -90 AND close_reason IN ('stop','no_route')))
                    THEN 1 ELSE 0 END) AS rugs,
               ROUND(SUM(CASE WHEN state='closed'
                              THEN (CASE WHEN ph.id IS NOT NULL THEN -usd_in
                                         ELSE realized_usd - usd_in END)
                              ELSE 0 END), 2) AS pnl,
               ROUND(AVG(CASE WHEN state='closed'
                              THEN (CASE WHEN ph.id IS NOT NULL THEN -100.0 ELSE last_ret_pct END)
                         END), 1) AS avg_ret,
               ROUND(AVG(CASE WHEN state='closed' THEN peak_ret_pct END), 1) AS avg_peak
        FROM shadow_positions s LEFT JOIN phantom ph ON ph.id = s.id
        GROUP BY strategy ORDER BY pnl DESC
        """
    )).fetchall()
    strategy_stats = [dict(r) for r in strat_rows]

    # Entry-condition breakdown: winner vs loser medians per strategy.
    # Helps answer "what should our entry gates look like?" at a glance.
    insight_rows = await (await db.execute(
        """
        SELECT strategy,
               CASE WHEN (CASE WHEN ph.id IS NOT NULL THEN -100.0 ELSE last_ret_pct END) > 0
                    THEN 'win' ELSE 'loss' END AS outcome,
               COUNT(*) AS n,
               ROUND(AVG(entry_liq_usd))                              AS avg_liq,
               ROUND(AVG(entry_mcap_usd))                             AS avg_mc,
               ROUND(AVG(entry_token_age_secs))                       AS avg_age_secs,
               ROUND(AVG(CAST(entry_buys AS REAL)
                         / MAX(COALESCE(entry_sells, 0), 1)), 2)      AS avg_bsr,
               ROUND(AVG(CASE WHEN ph.id IS NOT NULL THEN -100.0 ELSE last_ret_pct END), 1) AS avg_ret
        FROM shadow_positions s LEFT JOIN phantom ph ON ph.id = s.id
        WHERE state = 'closed'
          AND entry_liq_usd IS NOT NULL
        GROUP BY strategy, outcome
        ORDER BY strategy, outcome
        """
    )).fetchall()
    insights = [dict(r) for r in insight_rows]

    # Hold-time by exit reason (useful for tuning stagnation / time-cap)
    hold_rows = await (await db.execute(
        """
        SELECT strategy, close_reason,
               COUNT(*)                                                AS n,
               ROUND(AVG(close_ts - opened_ts))                       AS avg_hold_secs,
               ROUND(AVG(last_ret_pct), 1)                            AS avg_ret
        FROM shadow_positions
        WHERE state = 'closed' AND close_ts IS NOT NULL
        GROUP BY strategy, close_reason
        ORDER BY strategy, n DESC
        """
    )).fetchall()
    hold_stats = [dict(r) for r in hold_rows]

    return {
        "open": open_n,
        "closed": closed_n,
        "total_pnl": (closed_pnl or 0.0) + open_pnl,
        "n_phantom": len(phantom),
        "open_positions": open_positions,
        "closed_positions": closed_positions,
        "strategy_stats": strategy_stats,
        "insights": insights,
        "hold_stats": hold_stats,
    }


# ---------------------------------------------------------------------------
# API handler
# ---------------------------------------------------------------------------

async def handle_data(request: web.Request) -> web.Response:
    db_path = request.app["db_path"]
    try:
        data = await _query(db_path)
    except Exception as exc:
        return web.json_response({"error": str(exc)}, status=500)
    return web.json_response(data)


# ---------------------------------------------------------------------------
# HTML (inline — no separate static files needed)
# ---------------------------------------------------------------------------

_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Solana Trading Lab</title>
<style>
:root {
  --bg:     #0d1117; --card:   #161b22; --card2:  #1c2128;
  --border: #30363d; --text:   #e6edf3; --muted:  #7d8590;
  --green:  #3fb950; --red:    #f85149; --yellow: #d29922;
  --blue:   #58a6ff; --purple: #bc8cff; --orange: #ffa657;
}
* { box-sizing: border-box; margin: 0; padding: 0; }
body { background: var(--bg); color: var(--text);
       font-family: -apple-system, 'Segoe UI', sans-serif;
       font-size: 13px; line-height: 1.5; }
a { color: var(--blue); text-decoration: none; }

/* ── layout ── */
.page  { max-width: 1400px; margin: 0 auto; padding: 20px 24px; }
.row2  { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
.row3  { display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 16px; }

/* ── typography ── */
h1 { font-size: 17px; font-weight: 600; letter-spacing: -.3px; }
h2 { font-size: 11px; font-weight: 600; color: var(--muted);
     text-transform: uppercase; letter-spacing: .08em;
     margin: 20px 0 8px; }
.mono { font-family: 'SF Mono','Fira Code',monospace; font-size: 12px; }

/* ── header ── */
.header { display: flex; align-items: center; gap: 16px;
          border-bottom: 1px solid var(--border); padding-bottom: 16px; margin-bottom: 20px; }
.header-title { display: flex; align-items: center; gap: 10px; }
.dot-live { width:8px; height:8px; border-radius:50%; background:var(--green);
            animation: pulse 1.8s ease-in-out infinite; flex-shrink:0; }
.stat-chips { display:flex; gap:8px; flex-wrap:wrap; }
.chip { background:var(--card); border:1px solid var(--border); border-radius:20px;
        padding:3px 10px; font-size:12px; color:var(--muted); white-space:nowrap; }
.chip b { color:var(--text); }
.updated { margin-left:auto; color:var(--muted); font-size:11px; white-space:nowrap; }
@keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.3} }

/* ── stat cards ── */
.stat-card { background:var(--card); border:1px solid var(--border);
             border-radius:10px; padding:14px 16px; }
.stat-label { font-size:11px; color:var(--muted); margin-bottom:4px; }
.stat-val { font-size:24px; font-weight:600; letter-spacing:-.5px; }
.stat-sub { font-size:11px; color:var(--muted); margin-top:3px; }

/* ── card ── */
.card { background:var(--card); border:1px solid var(--border);
        border-radius:10px; padding:16px; }

/* ── tables ── */
table { width:100%; border-collapse:collapse; }
th { font-size:11px; font-weight:500; color:var(--muted); text-align:right;
     padding:6px 10px; border-bottom:1px solid var(--border); white-space:nowrap; }
th.left { text-align:left; }
td { padding:7px 10px; border-bottom:1px solid var(--border); text-align:right;
     font-size:12px; }
td.left { text-align:left; }
tr:last-child td { border-bottom:none; }
tr:hover td { background:var(--card2); }

/* ── colours ── */
.pos  { color:var(--green); }
.neg  { color:var(--red); }
.warn { color:var(--yellow); }
.muted { color:var(--muted); }
.dlist { color:var(--red); font-weight:600; }

/* ── strategy badge ── */
.sbadge { display:inline-block; padding:1px 7px; border-radius:4px;
          font-size:11px; font-weight:500; white-space:nowrap; }

/* ── strategy leaderboard bars ── */
.lb-row { display:grid; grid-template-columns: 160px 60px 56px 56px 90px 1fr 70px;
          align-items:center; gap:8px; padding:6px 0;
          border-bottom:1px solid var(--border); font-size:12px; }
.lb-row:last-child { border-bottom:none; }
.lb-bar-bg { background:var(--border); border-radius:3px; height:8px; overflow:hidden; }
.lb-bar    { height:100%; border-radius:3px; }

/* ── funnel ── */
.funnel-row { display:grid; grid-template-columns:110px 1fr 90px;
              align-items:center; gap:10px; padding:4px 0; font-size:12px; }
.bar-bg  { background:var(--border); border-radius:3px; height:8px; overflow:hidden; }
.bar-fill{ height:100%; border-radius:3px; }

/* ── copy mint ── */
.mint-cell { display:flex; align-items:center; gap:6px; }
.mint-addr { font-family:'SF Mono','Fira Code',monospace; font-size:11px;
             color:var(--muted); cursor:pointer; white-space:nowrap; }
.mint-addr:hover { color:var(--blue); }
.copy-btn { background:none; border:none; color:var(--muted); cursor:pointer;
            font-size:13px; padding:0 2px; line-height:1; flex-shrink:0; }
.copy-btn:hover { color:var(--blue); }
.copy-btn.ok { color:var(--green); }

/* ── live dot ── */
.ldot { display:inline-block; width:6px; height:6px; border-radius:50%;
        background:var(--green); margin-right:5px; vertical-align:middle;
        animation:pulse 1.6s ease-in-out infinite; }
.ddot { display:inline-block; width:6px; height:6px; border-radius:50%;
        background:var(--muted); margin-right:5px; vertical-align:middle; }

/* ── recent token feed ── */
.feed { display:grid; gap:3px; }
.feed-row { display:flex; align-items:center; gap:8px;
            background:var(--card); border:1px solid var(--border);
            border-radius:6px; padding:5px 10px; font-size:12px; }
.feed-mint { color:var(--muted); flex:1; font-family:monospace; font-size:11px; }
.fdot { width:7px; height:7px; border-radius:50%; flex-shrink:0; }
.fdot-y { background:var(--green); }
.fdot-n { background:var(--red); }
.fdot-u { background:var(--border); }

/* ── section collapse ── */
details > summary { cursor:pointer; user-select:none; list-style:none; display:flex;
                    align-items:center; gap:6px; }
details > summary::-webkit-details-marker { display:none; }
.toggle { font-size:10px; color:var(--muted); }

.empty { color:var(--muted); padding:20px; text-align:center; font-size:12px; }
.phantom-note { background:rgba(210,153,34,.12); border:1px solid var(--yellow);
                border-radius:8px; padding:8px 12px; margin-bottom:8px;
                font-size:12px; color:var(--yellow); }
.phantom-note b { color:var(--text); }
.ph-badge { display:inline-block; margin-left:6px; padding:0 5px; border-radius:3px;
            font-size:9px; font-weight:600; background:rgba(248,81,73,.18);
            color:var(--red); border:1px solid var(--red); vertical-align:middle; }
</style>
</head>
<body>
<div class="page">

<!-- ── Header ── -->
<div class="header">
  <div class="header-title">
    <div class="dot-live" title="live"></div>
    <h1>Solana Trading Lab</h1>
  </div>
  <div class="stat-chips">
    <div class="chip">tokens <b id="c-tokens">—</b></div>
    <div class="chip">candidates <b id="c-cands">—</b></div>
    <div class="chip">fwd pending <b id="c-pend">—</b></div>
    <div class="chip">shadow P&L <b id="c-pnl">—</b></div>
    <div class="chip">open <b id="c-open">—</b></div>
    <div class="chip">win rate <b id="c-wr">—</b></div>
    <div class="chip">trades <b id="c-trades">—</b></div>
  </div>
  <div class="updated" id="updated">—</div>
</div>

<!-- ── Strategy leaderboard ── -->
<h2>Strategy leaderboard</h2>
<div id="phantom-note" class="phantom-note" style="display:none"></div>
<div class="card">
  <div style="display:grid;grid-template-columns:160px 60px 56px 56px 90px 1fr 70px;
              gap:8px;padding:0 0 6px;border-bottom:1px solid var(--border);
              font-size:11px;color:var(--muted);font-weight:500;">
    <span>Strategy</span><span>Trades</span><span style="text-align:right">Win%</span>
    <span style="text-align:right">Rug%</span><span style="text-align:right">Avg ret</span>
    <span style="padding-left:4px">PnL bar</span><span style="text-align:right">Net PnL</span>
  </div>
  <div id="leaderboard"><div class="empty">Loading…</div></div>
</div>

<!-- ── Open positions ── -->
<h2>Open positions</h2>
<div class="card" id="open-card"><div class="empty">Loading…</div></div>

<!-- ── Recently closed ── -->
<h2>Recently closed</h2>
<div class="card" id="closed-card"><div class="empty">Loading…</div></div>

<!-- ── Entry-condition insights ── -->
<details>
  <summary><h2 style="margin:20px 0 8px;display:inline">Entry insights — winner vs loser</h2>
    <span class="toggle">▾</span></summary>
  <div class="card" style="margin-top:8px;overflow-x:auto" id="insights-card">
    <div class="empty">Loading…</div>
  </div>
</details>

<!-- ── Funnel + Survivors in collapsible sections ── -->
<details open>
  <summary><h2 style="margin:20px 0 8px;display:inline">Filter funnel</h2>
    <span class="toggle">▾</span></summary>
  <div class="card" style="margin-top:8px"><div id="funnel"></div></div>
</details>

<details open>
  <summary><h2 style="margin:20px 0 8px;display:inline">Survivors</h2>
    <span class="toggle" id="surv-toggle">▾ <span id="surv-count"></span></span></summary>
  <div class="card" style="margin-top:8px;overflow-x:auto" id="surv-card">
    <div class="empty">Loading…</div>
  </div>
</details>

<details>
  <summary><h2 style="margin:20px 0 8px;display:inline">Recent token feed</h2>
    <span class="toggle">▾</span></summary>
  <div class="feed" id="feed" style="margin-top:8px"></div>
</details>

</div><!-- end .page -->

<script>
/* ── helpers ── */
const $ = id => document.getElementById(id);
const fmtPct = (v, d=1) => v == null ? '—' : (v >= 0 ? '+' : '') + v.toFixed(d) + '%';
const fmtPnl = v => (v >= 0 ? '+$' : '-$') + Math.abs(v).toFixed(2);
const fmtAge = s => {
  s = Math.max(0, Math.floor(s));
  if (s < 60) return s + 's';
  if (s < 3600) return Math.floor(s/60) + 'm ' + (s%60) + 's';
  return Math.floor(s/3600) + 'h ' + Math.floor((s%3600)/60) + 'm';
};
const fmtPrice = v => {
  if (v == null) return '—';
  return v < 0.0001 ? v.toExponential(3) : '$' + v.toFixed(v < 0.01 ? 6 : 4);
};
const pctSpan = (pct, delisted) => {
  if (delisted) return '<span class="dlist">RUGGED</span>';
  if (pct == null) return '<span class="muted">—</span>';
  return `<span class="${pct >= 0 ? 'pos' : 'neg'}" style="font-weight:600">${fmtPct(pct)}</span>`;
};

/* ── strategy colours ── */
const STRAT_COLOR = {
  fresh_snipe:           '#3fb950',
  migration_survivor:    '#58a6ff',
  established_mover:     '#bc8cff',
  deep_liquidity:        '#d29922',
  liq_mcap_sweet:        '#ffa657',
  age_liquidity_survivor:'#f85149',
  dip_buy_survivor:      '#79c0ff',
  momentum_strength:     '#a5d6ff',
  volume_surge:          '#56d364',
  holder_growth:         '#3dc9b0',
};
const stratBadge = name => {
  const col = STRAT_COLOR[name] || '#7d8590';
  const short = name.replace(/_/g, ' ');
  return `<span class="sbadge" style="background:${col}22;color:${col};border:1px solid ${col}44">${short}</span>`;
};

/* ── copy ── */
function copyMint(mint, btn) {
  const write = () => {
    const prev = btn.textContent;
    btn.textContent = '✓'; btn.classList.add('ok');
    setTimeout(() => { btn.textContent = prev; btn.classList.remove('ok'); }, 1000);
  };
  if (navigator.clipboard?.writeText) navigator.clipboard.writeText(mint).then(write).catch(()=>fallback(mint,write));
  else fallback(mint, write);
}
function fallback(text, done) {
  const t = document.createElement('textarea');
  t.value = text; t.style.cssText = 'position:fixed;opacity:0';
  document.body.appendChild(t); t.select();
  try { document.execCommand('copy'); done(); } catch(e) {}
  document.body.removeChild(t);
}
function mintCell(mint) {
  const short = mint.slice(0,6)+'…'+mint.slice(-4);
  return `<div class="mint-cell">
    <span class="mint-addr" title="${mint}">${short}</span>
    <button class="copy-btn" onclick="copyMint('${mint}',this)" title="Copy">⧉</button>
  </div>`;
}

/* ── leaderboard ── */
function renderLeaderboard(stats) {
  if (!stats || !stats.length) { $('leaderboard').innerHTML = '<div class="empty">No trades yet</div>'; return; }
  const maxAbs = Math.max(...stats.map(s => Math.abs(s.pnl || 0)), 1);
  $('leaderboard').innerHTML = stats.map(s => {
    const col  = (s.pnl || 0) >= 0 ? 'var(--green)' : 'var(--red)';
    const barW = Math.abs(s.pnl || 0) / maxAbs * 100;
    const n    = (s.closed_n || 0) + (s.open_n || 0);
    const winPct = s.closed_n ? Math.round((s.wins || 0) / s.closed_n * 100) : 0;
    const rugPct = s.closed_n ? Math.round((s.rugs || 0) / s.closed_n * 100) : 0;
    const openTag = s.open_n ? `<span style="color:var(--green);font-size:10px"> +${s.open_n}</span>` : '';
    return `<div class="lb-row">
      <div>${stratBadge(s.strategy)}</div>
      <div class="muted">${s.closed_n}${openTag}</div>
      <div style="text-align:right;color:${winPct>=50?'var(--green)':'var(--muted)'}">${winPct}%</div>
      <div style="text-align:right;color:${rugPct>10?'var(--red)':'var(--muted)'}">${rugPct}%</div>
      <div style="text-align:right;color:var(--muted)">${fmtPct(s.avg_ret)}</div>
      <div class="lb-bar-bg"><div class="lb-bar" style="width:${barW.toFixed(1)}%;background:${col}"></div></div>
      <div style="text-align:right;font-weight:600;color:${col}">${fmtPnl(s.pnl||0)}</div>
    </div>`;
  }).join('');
}

/* ── open positions ── */
function renderOpen(positions) {
  const card = $('open-card');
  if (!positions || !positions.length) {
    card.innerHTML = '<div class="empty">No open positions</div>'; return;
  }
  const now = Date.now() / 1000;
  const rows = positions.map(p => {
    const ret = p.ret_pct;
    const retHtml = ret == null ? '<span class="muted">marking…</span>'
      : `<span class="${ret>=0?'pos':'neg'}" style="font-weight:700">${fmtPct(ret)}</span>`;
    const peakHtml = p.peak_ret_pct != null
      ? `<span class="muted">${fmtPct(p.peak_ret_pct)} pk</span>` : '';
    return `<tr>
      <td class="left">${mintCell(p.mint)}</td>
      <td class="left">${stratBadge(p.strategy)}</td>
      <td>${retHtml}</td>
      <td>${peakHtml}</td>
      <td class="muted">${fmtAge(now - p.opened_ts)}</td>
      <td class="muted" style="font-size:11px">${p.route || '—'}</td>
    </tr>`;
  }).join('');
  card.innerHTML = `<table>
    <thead><tr>
      <th class="left">Mint</th><th class="left">Strategy</th>
      <th>Return</th><th>Peak</th><th>Hold</th><th>Route</th>
    </tr></thead><tbody>${rows}</tbody></table>`;
}

/* ── recently closed ── */
const REASON_COLOR = { stop:'var(--red)', trail:'var(--green)', stagnation:'var(--muted)',
                       no_route:'var(--red)', stale_exit:'var(--yellow)', timecap:'var(--muted)' };
const fmtK = v => v == null ? '—' : (v >= 1000 ? '$'+(v/1000).toFixed(0)+'k' : '$'+v.toFixed(0));
function renderClosed(positions) {
  const card = $('closed-card');
  if (!positions || !positions.length) {
    card.innerHTML = '<div class="empty">No closed trades yet</div>'; return;
  }
  const rows = positions.map(p => {
    const ret   = p.ret_pct;
    const retHtml = ret == null ? '<span class="muted">—</span>'
      : `<span class="${ret>=0?'pos':'neg'}" style="font-weight:600">${fmtPct(ret)}</span>`;
    const pnlHtml = `<span class="${p.pnl_usd>=0?'pos':'neg'}">${fmtPnl(p.pnl_usd)}</span>`;
    const rCol  = REASON_COLOR[p.reason] || 'var(--muted)';
    const ageStr = p.entry_age_secs != null
      ? (p.entry_age_secs < 60 ? p.entry_age_secs+'s' : Math.round(p.entry_age_secs/60)+'m')
      : '—';
    const phBadge = p.phantom ? '<span class="ph-badge" title="exited into dead liquidity — re-booked as a rug">DEAD LIQ</span>' : '';
    return `<tr>
      <td class="left">${mintCell(p.mint)}</td>
      <td class="left">${stratBadge(p.strategy)}</td>
      <td>${retHtml}</td>
      <td class="muted" style="font-size:11px">${fmtPct(p.peak_ret_pct)} pk</td>
      <td style="color:${rCol};font-size:11px">${p.reason || '—'}${phBadge}</td>
      <td class="muted" style="font-size:11px">${p.hold_secs != null ? fmtAge(p.hold_secs) : '—'}</td>
      <td class="muted" style="font-size:11px">${fmtK(p.entry_liq)} · ${ageStr}</td>
      <td>${pnlHtml}</td>
    </tr>`;
  }).join('');
  card.innerHTML = `<table>
    <thead><tr>
      <th class="left">Mint</th><th class="left">Strategy</th>
      <th>Return</th><th>Peak</th><th>Exit</th><th>Hold</th>
      <th>Entry liq · age</th><th>P&L</th>
    </tr></thead><tbody>${rows}</tbody></table>`;
}

/* ── entry insights ── */
function renderInsights(insights) {
  const card = $('insights-card');
  if (!insights || !insights.length) {
    card.innerHTML = '<div class="empty">No data yet — needs closed positions with entry_liq captured</div>';
    return;
  }
  // Group by strategy
  const byStrat = {};
  insights.forEach(r => {
    if (!byStrat[r.strategy]) byStrat[r.strategy] = {};
    byStrat[r.strategy][r.outcome] = r;
  });
  const rows = Object.entries(byStrat).map(([strat, outcomes]) => {
    const w = outcomes.win  || {};
    const l = outcomes.loss || {};
    const fmtK = v => v == null ? '—' : (v >= 1000 ? '$' + (v/1000).toFixed(0) + 'k' : '$' + v.toFixed(0));
    const fmtAge = v => v == null ? '—' : (v < 60 ? v + 's' : Math.round(v/60) + 'm');
    const bsrCol = (w.avg_bsr || 0) > (l.avg_bsr || 0) ? 'var(--green)' : 'inherit';
    return `<tr>
      <td class="left">${stratBadge(strat)}</td>
      <td style="color:var(--green)">${w.n || 0}</td>
      <td style="color:var(--red)">${l.n || 0}</td>
      <td><span style="color:var(--green)">${fmtK(w.avg_liq)}</span> / <span style="color:var(--red)">${fmtK(l.avg_liq)}</span></td>
      <td><span style="color:var(--green)">${fmtK(w.avg_mc)}</span> / <span style="color:var(--red)">${fmtK(l.avg_mc)}</span></td>
      <td><span style="color:var(--green)">${fmtAge(w.avg_age_secs)}</span> / <span style="color:var(--red)">${fmtAge(l.avg_age_secs)}</span></td>
      <td style="color:${bsrCol}"><b>${w.avg_bsr ?? '—'}</b> / ${l.avg_bsr ?? '—'}</td>
      <td><span style="color:var(--green)">${fmtPct(w.avg_ret)}</span> / <span style="color:var(--red)">${fmtPct(l.avg_ret)}</span></td>
    </tr>`;
  }).join('');
  card.innerHTML = `<table><thead><tr>
    <th class="left">Strategy</th>
    <th style="color:var(--green)">Wins</th><th style="color:var(--red)">Losses</th>
    <th>Avg liq (W/L)</th><th>Avg MC (W/L)</th>
    <th>Age at entry (W/L)</th><th>B/S ratio (W/L)</th><th>Avg ret (W/L)</th>
  </tr></thead><tbody>${rows}</tbody></table>
  <p style="color:var(--muted);font-size:11px;margin-top:8px;padding:0 4px">
    W/L = winners / losers. B/S ratio = buys ÷ sells at entry snapshot. Only closed positions with entry data shown.
  </p>`;
}

/* ── funnel ── */
function renderFunnel(funnel) {
  $('funnel').innerHTML = funnel.map(r => {
    const pct = r.total ? Math.round(r.passed / r.total * 100) : 0;
    const col = pct > 50 ? 'var(--green)' : pct > 20 ? 'var(--yellow)' : 'var(--red)';
    return `<div class="funnel-row">
      <span class="muted">P${r.phase} ${r.name}</span>
      <div class="bar-bg"><div class="bar-fill" style="width:${pct}%;background:${col}"></div></div>
      <span style="text-align:right;color:var(--text)">${r.passed}/${r.total} (${pct}%)</span>
    </div>`;
  }).join('');
}

/* ── survivors ── */
function renderSurvivors(survivors, intervals) {
  $('surv-count').textContent = survivors.length ? `${survivors.length} shown` : '';
  const card = $('surv-card');
  if (!survivors.length) { card.innerHTML = '<div class="empty">None yet</div>'; return; }
  // Show only key intervals to avoid table overload: T0 is implicit, show 1m 5m 15m 30m 1h 2h 6h 24h
  const KEY = ['1m','5m','15m','30m','1h','2h','6h','24h'];
  const show = intervals.filter(l => KEY.includes(l));
  const heads = show.map(l => `<th>${l}</th>`).join('');
  const rows = survivors.map(s => {
    const liveDot = s.is_live
      ? (s.is_active ? '<span class="ldot"></span>' : '<span class="ddot"></span>')
      : '';
    const fwdCells = show.map(l => {
      const f = s.fwd[l] || {};
      const done = f.status === 'done' || f.delisted;
      return `<td>${done ? pctSpan(f.pct, f.delisted) : '<span class="muted" style="font-size:10px">·</span>'}</td>`;
    }).join('');
    return `<tr>
      <td class="left">${mintCell(s.mint)}</td>
      <td class="muted">${s.first_seen}</td>
      <td class="muted">${fmtPrice(s.t0_price)}</td>
      <td style="font-weight:600">${liveDot}${pctSpan(s.current_pct, s.current_delisted)}</td>
      ${fwdCells}
    </tr>`;
  }).join('');
  card.innerHTML = `<table><thead><tr>
    <th class="left">Mint</th><th>Seen</th><th>T0 price</th><th>Now Δ</th>${heads}
  </tr></thead><tbody>${rows}</tbody></table>`;
}

/* ── recent feed ── */
function renderFeed(recent) {
  $('feed').innerHTML = recent.map(r => {
    const ts = new Date(r.first_seen_ts * 1000).toTimeString().slice(0,8);
    const survived = r.exit_phase == null;
    const label = survived
      ? '<span class="pos">✓ candidate</span>'
      : `<span class="neg">exit P${r.exit_phase}</span>`;
    const d = (v) => v === 1 ? 'y' : v === 0 ? 'n' : 'u';
    return `<div class="feed-row">
      <span class="feed-mint">${r.mint.slice(0,10)}…${r.mint.slice(-6)}</span>
      <div class="fdot fdot-${d(r.p1)}" title="P1 security"></div>
      <div class="fdot fdot-${d(r.p2)}" title="P2 holders"></div>
      <div class="fdot fdot-u" title="P3"></div>
      <div class="fdot fdot-${d(r.p4)}" title="P4 liq/mcap"></div>
      ${label}
      <span class="muted" style="font-size:11px;margin-left:auto">${ts}</span>
    </div>`;
  }).join('');
}

/* ── main fetch ── */
async function fetchData() {
  try {
    const res = await fetch('/api/data');
    if (!res.ok) throw new Error(res.status);
    const d = await res.json();
    const sh = d.shadow || {};

    // header chips
    $('c-tokens').textContent = d.meta.tokens?.toLocaleString() || '—';
    $('c-cands').textContent  = d.meta.survivors?.toLocaleString() || '—';
    $('c-pend').textContent   = (d.meta.checks?.pending || 0).toLocaleString();
    $('c-open').textContent   = sh.open || 0;
    const pnl = sh.total_pnl ?? 0;
    $('c-pnl').innerHTML = `<span class="${pnl>=0?'pos':'neg'}" style="font-weight:600">${fmtPnl(pnl)}</span>`;
    $('updated').textContent = 'updated ' + d.meta.updated;
    // liquidity-correction note: shadow P&L excludes phantom (dead-pool) "wins"
    const pn = $('phantom-note');
    if (sh.n_phantom) {
      pn.style.display = '';
      pn.innerHTML = `⚠ Liquidity-corrected — <b>${sh.n_phantom}</b> phantom "wins" `
        + `(exited into dead liquidity) are re-booked as rugs. These numbers are the `
        + `honest, realisable P&L, not the raw booked figure.`;
    } else { pn.style.display = 'none'; }
    // aggregate win rate across all strategies
    if (sh.strategy_stats?.length) {
      const totW = sh.strategy_stats.reduce((s,r)=>s+(r.wins||0), 0);
      const totC = sh.strategy_stats.reduce((s,r)=>s+(r.closed_n||0), 0);
      const totN = sh.strategy_stats.reduce((s,r)=>s+(r.closed_n||0)+(r.open_n||0), 0);
      $('c-wr').textContent = totC ? Math.round(totW/totC*100)+'%' : '—';
      $('c-trades').textContent = totN;
    }

    renderLeaderboard(sh.strategy_stats);
    renderOpen(sh.open_positions);
    renderClosed(sh.closed_positions);
    renderInsights(sh.insights);
    renderFunnel(d.funnel);
    renderSurvivors(d.survivors, d.meta.intervals);
    renderFeed(d.recent);
  } catch(e) {
    $('updated').textContent = 'fetch error — retrying…';
  }
}

fetchData();
setInterval(fetchData, 5000);
</script>
</body>
</html>"""


async def handle_index(request: web.Request) -> web.Response:
    return web.Response(text=_HTML, content_type="text/html")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Scanner dashboard")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--host", default="127.0.0.1")
    args = parser.parse_args()

    app = web.Application()
    app["db_path"] = settings.database_path
    app.router.add_get("/", handle_index)
    app.router.add_get("/api/data", handle_data)

    async def _start_refresher(app: web.Application) -> None:
        app["refresher"] = asyncio.create_task(_live_price_refresher(app))

    async def _stop_refresher(app: web.Application) -> None:
        app["refresher"].cancel()
        try:
            await app["refresher"]
        except asyncio.CancelledError:
            pass
        await close_client()

    app.on_startup.append(_start_refresher)
    app.on_cleanup.append(_stop_refresher)

    print(f"Dashboard → http://{args.host}:{args.port}  (live prices on)")
    web.run_app(app, host=args.host, port=args.port, print=lambda _: None)


if __name__ == "__main__":
    main()
