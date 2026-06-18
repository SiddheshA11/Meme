"""PoolQuoter — direct-venue fill valuation from captured pool state.

These lock the two correctness invariants that make paper P&L exact:
  1. price-impact matches the constant-product term (size/(reserve+size));
  2. a flat-price round-trip returns ~0% (decimals/scale cancel), while a price
     move is reflected proportionally in the mark.
"""
import os
import tempfile

import pytest

from storage import db
from trading.poolquote import PoolQuoter, _RAW_SCALE


async def _fresh_db():
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    await db.init_db(path)
    await db.insert_token("MINT", source="test", db_path=path)  # FK target
    return path


async def test_buy_impact_matches_constant_product():
    path = await _fresh_db()
    try:
        # price $1, reserve $1000; a $100 buy → impact 100/1100 = 9.09%
        await db.upsert_pool("MINT", "POOL", "meteora", "WSOL", 1.0, 1000.0, db_path=path)
        q = await PoolQuoter(db_path=path).buy("MINT", 100.0)
        assert q is not None
        assert q.route_label == "pool:meteora"
        assert q.price_impact_pct == pytest.approx(100 / 1100 * 100, rel=1e-6)
        expected_whole = 100.0 / (1.0 * (1 + 100 / 1100))
        assert q.out_amount == round(expected_whole * _RAW_SCALE)
    finally:
        await db.close_db(path); os.unlink(path)


async def test_flat_round_trip_is_near_zero():
    path = await _fresh_db()
    try:
        await db.upsert_pool("MINT", "POOL", "meteora", "WSOL", 1.0, 100_000.0, db_path=path)
        pq = PoolQuoter(db_path=path)
        q = await pq.buy("MINT", 10.0)
        assert q is not None
        val = await pq.sell_value_usd("MINT", q.out_amount)
        assert val == pytest.approx(10.0, rel=0.01)  # deep pool ⇒ slip ~0
    finally:
        await db.close_db(path); os.unlink(path)


async def test_price_doubling_reflected_in_mark():
    path = await _fresh_db()
    try:
        await db.upsert_pool("MINT", "POOL", "meteora", "WSOL", 1.0, 1_000_000.0, db_path=path)
        pq = PoolQuoter(db_path=path)
        q = await pq.buy("MINT", 10.0)
        assert q is not None
        # forward tracker writes a fresher snapshot at 2x price (deep pool)
        await db.insert_snapshot("MINT", "1m", price_usd=2.0,
                                 liquidity_usd=1_000_000.0, mcap_usd=None, db_path=path)
        val = await pq.sell_value_usd("MINT", q.out_amount)
        assert val == pytest.approx(20.0, rel=0.02)
    finally:
        await db.close_db(path); os.unlink(path)


async def test_no_pool_state_is_no_route():
    path = await _fresh_db()
    try:
        pq = PoolQuoter(db_path=path)
        assert await pq.buy("MINT", 10.0) is None            # never priced
        assert await pq.sell_value_usd("MINT", 1_000) is None
    finally:
        await db.close_db(path); os.unlink(path)


async def test_dead_pool_refuses_to_mark():
    """Phantom-profit fix: a KNOWN sub-floor (rugged) pool must NOT mark at the
    frozen price — sell_value_usd returns None so the position books as a rug.
    Previously this valued the bag at full price (e.g. a +44,000% fake 'win')."""
    path = await _fresh_db()
    try:
        # liquidity $0 (rugged) — the exact failure mode behind the phantom wins.
        await db.upsert_pool("MINT", "POOL", "meteora", "WSOL", 1.0, 0.0, db_path=path)
        pq = PoolQuoter(db_path=path, min_sell_liq_usd=100.0)
        assert await pq.sell_value_usd("MINT", _RAW_SCALE) is None
        # also dead just below the floor
        await db.upsert_pool("MINT", "POOL", "meteora", "WSOL", 1.0, 50.0, db_path=path)
        assert await pq.sell_value_usd("MINT", _RAW_SCALE) is None
    finally:
        await db.close_db(path); os.unlink(path)


async def test_thin_pool_above_floor_marks_with_slippage():
    """Above the floor, a thin-but-alive pool still marks — with heavy modelled
    slippage (the constant-product term), not a refusal."""
    path = await _fresh_db()
    try:
        await db.upsert_pool("MINT", "POOL", "meteora", "WSOL", 1.0, 500.0, db_path=path)
        pq = PoolQuoter(db_path=path, min_sell_liq_usd=100.0)
        val = await pq.sell_value_usd("MINT", 200 * _RAW_SCALE)  # sell $200 into $500
        # heavy slip: 200/(500+200)=28.6% → ~$143, definitely marked, well below mid
        assert val is not None and 100.0 < val < 160.0
    finally:
        await db.close_db(path); os.unlink(path)


async def test_unknown_reserve_still_marks_at_mid():
    """When liquidity is genuinely UNKNOWN (None, not a known-zero), keep marking
    at mid so a data gap doesn't strand a live position — only KNOWN-dead refuses."""
    path = await _fresh_db()
    try:
        # price but NULL liquidity in the snapshot → reserve unknown.
        await db.insert_snapshot("MINT", "1m", price_usd=2.0,
                                 liquidity_usd=None, mcap_usd=None, db_path=path)
        pq = PoolQuoter(db_path=path, min_sell_liq_usd=100.0)
        val = await pq.sell_value_usd("MINT", _RAW_SCALE)  # 1 whole token @ $2
        assert val == pytest.approx(2.0, rel=0.01)
    finally:
        await db.close_db(path); os.unlink(path)
