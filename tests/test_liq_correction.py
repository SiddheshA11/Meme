"""Dead-pool liquidity correction for historical positions (the phantom-profit
fix applied retroactively in the analysis scripts)."""
import os
import sqlite3
import tempfile

import pytest

from storage import db
from scripts.liq_correction import build_correction


async def _setup():
    fd, path = tempfile.mkstemp(suffix=".db"); os.close(fd)
    await db.init_db(path)

    # PHANTOM: booked a huge profit, but exited into $0 liquidity (rugged).
    await db.insert_token("DEAD", source="t", db_path=path)
    await db.insert_snapshot("DEAD", "1m", price_usd=0.03, liquidity_usd=0.0, db_path=path)
    p1 = await db.open_shadow_position("DEAD", 15.0, 1000, strategy="fresh_snipe", db_path=path)
    await db.close_shadow_position(p1, "timecap", 3325.0, 44000.0, db_path=path)

    # REAL winner: deep liquidity → trustworthy, must stay a win.
    await db.insert_token("LIVE", source="t", db_path=path)
    await db.insert_snapshot("LIVE", "1m", price_usd=1.0, liquidity_usd=800_000.0, db_path=path)
    p2 = await db.open_shadow_position("LIVE", 15.0, 1000, strategy="fresh_snipe", db_path=path)
    await db.close_shadow_position(p2, "trail", 90.0, 500.0, db_path=path)

    # Loser: unaffected by the correction.
    await db.insert_token("LOSE", source="t", db_path=path)
    await db.insert_snapshot("LOSE", "1m", price_usd=0.5, liquidity_usd=5_000.0, db_path=path)
    p3 = await db.open_shadow_position("LOSE", 15.0, 1000, strategy="fresh_snipe", db_path=path)
    await db.close_shadow_position(p3, "stop", 5.0, -67.0, db_path=path)

    await db.close_db(path)
    return path, p1, p2, p3


async def test_phantom_rebooked_real_winner_kept():
    path, p1, p2, p3 = await _setup()
    try:
        conn = sqlite3.connect(path)
        n_phantom, removed = build_correction(conn, floor=100.0)
        rows = {r[0]: r for r in conn.execute("SELECT id, pnl, ret, phantom FROM pos_corrected")}
        conn.close()

        # phantom → re-booked as a rug
        assert rows[p1][3] == 1
        assert rows[p1][1] == pytest.approx(-15.0)   # pnl = -usd_in
        assert rows[p1][2] == pytest.approx(-100.0)  # ret = total loss

        # real winner (deep liq) → untouched
        assert rows[p2][3] == 0
        assert rows[p2][1] == pytest.approx(75.0)    # 90 - 15

        # loser → untouched
        assert rows[p3][3] == 0
        assert rows[p3][1] == pytest.approx(-10.0)   # 5 - 15

        assert n_phantom == 1
        assert removed == pytest.approx(3325.0)      # profit(3310) + entry(15)
    finally:
        os.unlink(path)


async def test_floor_zero_is_noop():
    """floor=0 disables the correction (restores raw booked numbers)."""
    path, p1, _p2, _p3 = await _setup()
    try:
        conn = sqlite3.connect(path)
        n_phantom, removed = build_correction(conn, floor=0.0)
        ph = conn.execute("SELECT phantom, pnl FROM pos_corrected WHERE id=?", (p1,)).fetchone()
        conn.close()
        assert n_phantom == 0 and removed == 0.0
        assert ph[0] == 0 and ph[1] == pytest.approx(3310.0)  # raw booked profit kept
    finally:
        os.unlink(path)
