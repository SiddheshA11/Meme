"""Smoke test: init the DB and insert/read one row of each table."""
from __future__ import annotations

import asyncio
import sys
import tempfile
from pathlib import Path

# Ensure the project root is importable when run standalone (python tests/test_db.py).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from storage import db


async def _run() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        db_path = str(Path(tmp) / "test.db")

        # Initialize schema.
        await db.init_db(db_path)

        mint = "So11111111111111111111111111111111111111112"

        # tokens
        await db.insert_token(
            mint, pair_address="PAIR123", source="test", db_path=db_path
        )
        token = await db.get_token(mint, db_path=db_path)
        assert token is not None, "token row not found"
        assert token["mint"] == mint
        assert token["pair_address"] == "PAIR123"
        assert token["source"] == "test"

        # phase_results
        pr_id = await db.insert_phase_result(
            mint, phase=1, passed=True, reason="ok", raw_json="{}", db_path=db_path
        )
        assert pr_id > 0
        rates = await db.phase_pass_rates(db_path=db_path)
        assert len(rates) == 1
        assert rates[0]["phase"] == 1
        assert rates[0]["passed"] == 1
        assert rates[0]["total"] == 1

        # price_snapshots
        snap_id = await db.insert_snapshot(
            mint,
            interval_label="1m",
            price_usd=1.23,
            liquidity_usd=10000.0,
            mcap_usd=50000.0,
            db_path=db_path,
        )
        assert snap_id > 0
        snaps = await db.snapshots_for_token(mint, db_path=db_path)
        assert len(snaps) == 1
        assert snaps[0]["interval_label"] == "1m"
        assert snaps[0]["price_usd"] == 1.23

        # join query
        joined = await db.tokens_with_snapshots("1m", db_path=db_path)
        assert len(joined) == 1
        assert joined[0]["mint"] == mint
        assert joined[0]["price_usd"] == 1.23

        print("OK: all tables init + insert + read verified")


def test_db_roundtrip() -> None:
    """Pytest-compatible wrapper."""
    asyncio.run(_run())


async def _run_t0_liquidity() -> None:
    """t0_liquidity reads, and update_t0_liquidity backfills only null T0 rows."""
    with tempfile.TemporaryDirectory() as tmp:
        db_path = str(Path(tmp) / "t0.db")
        await db.init_db(db_path)
        mint = "So11111111111111111111111111111111111111112"

        # No T0 row yet → None.
        assert await db.t0_liquidity(mint, db_path=db_path) is None

        # T0 row captured null → still None; backfill fills it and reports True.
        await db.insert_snapshot(mint, "T0", price_usd=0.01,
                                 liquidity_usd=None, db_path=db_path)
        assert await db.t0_liquidity(mint, db_path=db_path) is None
        assert await db.update_t0_liquidity(mint, 4200.0, db_path=db_path) is True
        assert await db.t0_liquidity(mint, db_path=db_path) == 4200.0

        # A second backfill must NOT overwrite an already-filled T0 row.
        assert await db.update_t0_liquidity(mint, 9999.0, db_path=db_path) is False
        assert await db.t0_liquidity(mint, db_path=db_path) == 4200.0

        # Backfill never touches a delisted T0 row.
        dmint = "DeListed1111111111111111111111111111111111"
        await db.insert_snapshot(dmint, "T0", price_usd=0.0, liquidity_usd=0.0,
                                 delisted=True, db_path=db_path)
        assert await db.update_t0_liquidity(dmint, 4200.0, db_path=db_path) is False


def test_t0_liquidity_helpers() -> None:
    asyncio.run(_run_t0_liquidity())


if __name__ == "__main__":
    asyncio.run(_run())
    asyncio.run(_run_t0_liquidity())
