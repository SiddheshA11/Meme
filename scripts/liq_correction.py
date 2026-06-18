"""Dead-pool liquidity correction for HISTORICAL shadow positions.

The live trader now refuses to mark a position whose pool liquidity has collapsed
below a floor (the phantom-profit fix in trading/poolquote.py). But positions that
closed BEFORE that fix still carry inflated, un-realisable "profits" in
shadow_positions.realized_usd — a rugged token (liquidity pulled, price frozen)
was booked at its frozen price.

This helper recomputes each closed position's outcome honestly: a PROFITABLE exit
into sub-floor liquidity could not have been realised, so it is re-booked as a rug
(lose the entry, ret -100%). It exposes the result as a temp table the analysis
scripts JOIN, so their existing SQL keeps working — it just reads corrected
pnl/ret instead of the raw recorded values.

Shared by scripts/strategy_compare.py and scripts/hypothesis_report.py.
"""
from __future__ import annotations

import sqlite3

DEFAULT_FLOOR = 100.0


def _liq_at_exit(conn: sqlite3.Connection, mint: str, close_ts) -> float | None:
    """Liquidity from the price snapshot nearest the position's close time."""
    row = conn.execute(
        "SELECT liquidity_usd FROM price_snapshots "
        "WHERE token_mint = ? AND price_usd IS NOT NULL AND liquidity_usd IS NOT NULL "
        "ORDER BY ABS(snapshot_ts - ?) LIMIT 1",
        (mint, close_ts or 0),
    ).fetchone()
    return row[0] if row else None


def build_correction(conn: sqlite3.Connection, floor: float = DEFAULT_FLOOR) -> tuple[int, float]:
    """Create a TEMP table ``pos_corrected(id, pnl, ret, phantom)`` for every
    closed position, applying the dead-pool floor. Returns
    ``(n_phantom, pnl_removed)`` for a header line.

    JOIN it in aggregation queries and read ``pc.pnl`` / ``pc.ret`` instead of
    ``realized_usd - usd_in`` / ``last_ret_pct``; a phantom is also flagged so rug
    counts can include the re-booked positions.
    """
    conn.execute("DROP TABLE IF EXISTS pos_corrected")
    conn.execute(
        "CREATE TEMP TABLE pos_corrected "
        "(id INTEGER PRIMARY KEY, pnl REAL, ret REAL, phantom INTEGER)"
    )
    rows = conn.execute(
        "SELECT id, mint, usd_in, realized_usd, last_ret_pct, close_ts "
        "FROM shadow_positions WHERE state = 'closed'"
    ).fetchall()

    n_phantom = 0
    pnl_removed = 0.0
    out = []
    for rid, mint, usd_in, realized, ret, close_ts in rows:
        usd_in = usd_in or 0.0
        realized = realized or 0.0
        pnl = realized - usd_in
        phantom = 0
        # Only profitable exits can be phantoms; a loser is a loser regardless.
        if pnl > 0:
            liq = _liq_at_exit(conn, mint, close_ts)
            if liq is not None and liq < floor:
                pnl_removed += pnl + usd_in   # profit erased + the entry now lost
                pnl = -usd_in                 # re-book as a rug (total loss)
                ret = -100.0
                phantom = 1
                n_phantom += 1
        out.append((rid, pnl, ret, phantom))

    conn.executemany("INSERT INTO pos_corrected VALUES (?, ?, ?, ?)", out)
    return n_phantom, pnl_removed
