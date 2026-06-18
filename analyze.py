"""Live analysis of scanner results — survivors and their forward returns.

Usage:
    python analyze.py           # one-shot report
    python analyze.py --watch   # refresh every 10 s (Ctrl+C to stop)
"""
from __future__ import annotations

import asyncio
import os
import sys
import time
from datetime import datetime, timezone
from typing import Optional

import aiosqlite

from core.config import settings
from storage import db as storage_db

_WATCH_INTERVAL = 10.0  # seconds between refreshes in --watch mode
# Candidates are now P4-only (~9% of tokens, thousands of rows). The per-token
# table renders the most-recent N; the full set is always in the DB.
_MAX_SURVIVOR_ROWS = 40


# ---------------------------------------------------------------------------
# Queries
# ---------------------------------------------------------------------------

async def _phase_funnel(conn: aiosqlite.Connection) -> list[dict]:
    rows = await (await conn.execute("""
        SELECT
            phase,
            COUNT(*) total,
            SUM(CASE WHEN passed = 1 THEN 1 ELSE 0 END) passed,
            SUM(CASE WHEN passed = 0 THEN 1 ELSE 0 END) failed,
            SUM(CASE WHEN passed IS NULL THEN 1 ELSE 0 END) unknown
        FROM phase_results
        GROUP BY phase
        ORDER BY phase
    """)).fetchall()
    return [dict(r) for r in rows]


async def _survivors(db_path: str) -> list[dict]:
    """Real candidates: AFFIRMATIVELY passed every gate in ``candidate_gates``.

    The candidate definition is the single source of truth in core.config
    (``candidate_gates``, currently P4-only — see that comment for the why).
    Other phases still run and record verdicts; they just don't block candidates.
    Tokens merely "not rejected" (no affirmative pass) are NOT candidates.

    Uses storage.db.candidate_mints (flat scan), NOT a per-token correlated
    subquery — that pattern is pathologically slow at this table's volume.
    """
    cand = await storage_db.candidate_mints(db_path=db_path)
    ordered = sorted(cand.items(), key=lambda kv: kv[1], reverse=True)
    return [{"mint": mint, "first_seen_ts": ts} for mint, ts in ordered]


async def _snapshots_for(conn: aiosqlite.Connection, mint: str) -> dict[str, dict]:
    """Return {interval_label: {price_usd, liquidity_usd, mcap_usd, delisted}}."""
    rows = await (await conn.execute("""
        SELECT interval_label, price_usd, liquidity_usd, mcap_usd, delisted
        FROM price_snapshots
        WHERE token_mint = ?
    """, (mint,))).fetchall()
    return {r[0]: dict(r) for r in rows}


async def _check_statuses(conn: aiosqlite.Connection, mint: str) -> dict[str, str]:
    """Return {interval_label: status} for all scheduled checks of a mint."""
    rows = await (await conn.execute("""
        SELECT interval_label, status
        FROM scheduled_checks
        WHERE token_mint = ?
    """, (mint,))).fetchall()
    return {r[0]: r[1] for r in rows}


async def _token_count(conn: aiosqlite.Connection) -> int:
    (n,) = await (await conn.execute("SELECT COUNT(*) FROM tokens")).fetchone()
    return n


# ---------------------------------------------------------------------------
# Formatting helpers
# ---------------------------------------------------------------------------

def _pct(new: Optional[float], old: Optional[float]) -> str:
    if new is None or old is None or old == 0:
        return "  —   "
    change = (new - old) / old * 100
    sign = "+" if change >= 0 else ""
    color = "\033[92m" if change >= 0 else "\033[91m"  # green / red
    reset = "\033[0m"
    return f"{color}{sign}{change:6.1f}%{reset}"


def _price(val: Optional[float], delisted: int = 0) -> str:
    if delisted:
        return "\033[91mDELISTED\033[0m"
    if val is None:
        return "    —    "
    if val < 0.0001:
        return f"${val:.8f}"
    if val < 1:
        return f"${val:.6f}"
    return f"${val:.4f}"


def _status_badge(status: Optional[str]) -> str:
    if status is None:
        return "  \033[90m-\033[0m      "
    return {"pending": "\033[90mpending\033[0m",
            "done":    "\033[92mdone   \033[0m",
            "missed":  "\033[91mmissed \033[0m"}.get(status, status)


def _bar(passed: int, total: int, width: int = 20) -> str:
    if total == 0:
        return " " * width
    filled = round(passed / total * width)
    return "\033[92m" + "█" * filled + "\033[90m" + "░" * (width - filled) + "\033[0m"


# ---------------------------------------------------------------------------
# Report renderer
# ---------------------------------------------------------------------------

async def report() -> None:
    db_path = settings.database_path
    async with aiosqlite.connect(db_path) as conn:
        conn.row_factory = aiosqlite.Row

        total_tokens = await _token_count(conn)
        funnel       = await _phase_funnel(conn)
        labels       = settings.interval_labels   # {secs: label}
        intervals    = [labels[s] for s in sorted(labels)]  # ["1m","5m","1h","24h"]

    survivors = await _survivors(db_path)  # own connection — flat scan, see above

    # ── Header ──────────────────────────────────────────────────────────────
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"\033[1m=== Solana Token Scanner  ·  {now} ===\033[0m")
    print(f"DB: {db_path}   tokens scanned: {total_tokens}")
    print()

    # ── Phase funnel ─────────────────────────────────────────────────────────
    phase_names = {1: "Security (RugCheck)", 2: "Holders", 3: "Smart money", 4: "Liq/McAp"}
    print("\033[1mFilter funnel\033[0m")
    print(f"  {'Phase':<22}  {'Pass':>5}  {'Fail':>5}  {'Unkn':>5}  {'Total':>6}  {'Pass rate'}")
    print("  " + "─" * 68)
    for r in funnel:
        t = r["total"] or 0
        p = r["passed"] or 0
        pct = p / t * 100 if t else 0.0
        name = phase_names.get(r["phase"], f"Phase {r['phase']}")
        print(
            f"  P{r['phase']}  {name:<18}  {p:>5}  {r['failed']:>5}  {r['unknown']:>5}"
            f"  {t:>6}  {_bar(p, t)}  {pct:.0f}%"
        )
    print()

    # ── Survivors ────────────────────────────────────────────────────────────
    surv_count = len(survivors)
    surv_rate  = surv_count / total_tokens * 100 if total_tokens else 0.0
    print(f"\033[1mSurvivors — {surv_count} of {total_tokens} tokens "
          f"({surv_rate:.1f}%) passed the candidate gate(s)\033[0m")
    if not survivors:
        print("  (none yet)")
        return

    shown = survivors[:_MAX_SURVIVOR_ROWS]
    if surv_count > len(shown):
        print(f"  (showing the {len(shown)} most recent; full set in the DB)")

    col_w = 12  # width per interval column
    header_intervals = "".join(f"  {lbl:^{col_w}}" for lbl in intervals)
    print()
    print(f"  {'Mint (full address)':<44}  {'T0 price':>12}{header_intervals}")
    print("  " + "─" * (44 + 14 + len(intervals) * (col_w + 2)))

    async with aiosqlite.connect(db_path) as conn:
        conn.row_factory = aiosqlite.Row
        for s in shown:
            mint    = s["mint"]
            snaps   = await _snapshots_for(conn, mint)
            checks  = await _check_statuses(conn, mint)
            t0      = snaps.get("T0", {})
            t0_p    = t0.get("price_usd")
            t0_str  = _price(t0_p, t0.get("delisted", 0))

            interval_cols = ""
            for lbl in intervals:
                snap   = snaps.get(lbl, {})
                status = checks.get(lbl)
                delisted = snap.get("delisted", 0)
                fwd_p  = snap.get("price_usd") if snap else None
                if snap:
                    if delisted:
                        cell = "\033[91m-100.0%\033[0m"
                    else:
                        cell = _pct(fwd_p, t0_p)
                else:
                    cell = _status_badge(status)
                interval_cols += f"  {cell:^{col_w}}"

            # Full mint address (selectable/copyable), padded to column width.
            print(f"  {mint:<44}  {t0_str:>12}{interval_cols}")

    print()
    print("\033[90mPhase 3 (smart money) is a stub — all tokens show ? for that gate.\033[0m")
    print("\033[90mRun `python analyze.py --watch` to auto-refresh every 10 s.\033[0m")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

async def _watch() -> None:
    try:
        while True:
            os.system("clear")
            await report()
            await asyncio.sleep(_WATCH_INTERVAL)
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass


if __name__ == "__main__":
    if "--watch" in sys.argv:
        asyncio.run(_watch())
    else:
        asyncio.run(report())
