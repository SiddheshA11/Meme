"""Async-safe SQLite access layer (aiosqlite).

Provides schema initialization plus insert/query helpers used by the
ingest, filter, tracking, and analysis stages. All functions are
coroutines and open a short-lived connection per call, which is safe for
the scanner's modest write volume and keeps callers free of connection
lifecycle management.
"""
from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Optional

import aiosqlite

from core.config import settings

_SCHEMA_PATH = Path(__file__).with_name("schema.sql")


def _now() -> int:
    """Current unix epoch in whole seconds."""
    return int(time.time())


_shared_conns: dict[str, aiosqlite.Connection] = {}

async def get_db(db_path: Optional[str] = None) -> aiosqlite.Connection:
    path = db_path or settings.database_path
    if path not in _shared_conns:
        conn = await aiosqlite.connect(path)
        conn.row_factory = aiosqlite.Row
        _shared_conns[path] = conn
    return _shared_conns[path]

async def close_db(db_path: Optional[str] = None) -> None:
    if db_path is None:
        for conn in _shared_conns.values():
            await conn.close()
        _shared_conns.clear()
    else:
        conn = _shared_conns.pop(db_path, None)
        if conn is not None:
            await conn.close()


async def init_db(db_path: Optional[str] = None) -> None:
    """Create tables and indexes if they do not already exist."""
    path = db_path or settings.database_path
    schema = _SCHEMA_PATH.read_text(encoding="utf-8")
    async with aiosqlite.connect(path) as db:
        await db.executescript(schema)
        await _migrate(db)
        # WAL lets analysis tools READ while the scanner WRITES, instead of
        # colliding on "database is locked". Persists on the DB file once set.
        await db.execute("PRAGMA journal_mode=WAL")
        await db.commit()


async def _migrate(db: "aiosqlite.Connection") -> None:
    """Idempotent column additions for pre-existing databases.

    ``CREATE TABLE IF NOT EXISTS`` won't add new columns to a table that
    already exists, so additive schema changes are applied here.
    """
    cur = await db.execute("PRAGMA table_info(price_snapshots)")
    cols = {row[1] for row in await cur.fetchall()}
    if "holder_count" not in cols:
        await db.execute("ALTER TABLE price_snapshots ADD COLUMN holder_count INTEGER")
    for col in ("buys", "sells", "volume_usd"):
        if col not in cols:
            typ = "REAL" if col == "volume_usd" else "INTEGER"
            await db.execute(f"ALTER TABLE price_snapshots ADD COLUMN {col} {typ}")

    cur = await db.execute("PRAGMA table_info(shadow_positions)")
    cols = {row[1] for row in await cur.fetchall()}
    if "ladder_completed_ts" not in cols:
        await db.execute(
            "ALTER TABLE shadow_positions ADD COLUMN ladder_completed_ts INTEGER"
        )
    if "strategy" not in cols:
        await db.execute(
            "ALTER TABLE shadow_positions ADD COLUMN strategy TEXT NOT NULL DEFAULT 'fresh_snipe'"
        )
    # Entry-time market snapshot: liq, mcap, buys, sells captured at position open.
    # These allow precise analysis of entry conditions without imprecise joins back
    # to price_snapshots (which may not have a snapshot exactly at opened_ts).
    for col, typ in (("entry_liq_usd", "REAL"), ("entry_mcap_usd", "REAL"),
                     ("entry_buys", "INTEGER"), ("entry_sells", "INTEGER"),
                     ("entry_token_age_secs", "INTEGER"), ("entry_source", "TEXT")):
        if col not in cols:
            await db.execute(f"ALTER TABLE shadow_positions ADD COLUMN {col} {typ}")
    # Idempotently ensure the per-(mint,strategy) open index (runs for fresh AND
    # pre-existing DBs), swapping out the old one-open-per-mint index. Done here
    # rather than in schema.sql because it references the `strategy` column added
    # just above — schema.sql runs before this migration.
    await db.execute("DROP INDEX IF EXISTS idx_shadow_open_per_mint")
    await db.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_shadow_open_per_mint_strat "
        "ON shadow_positions (mint, strategy) WHERE state = 'open'"
    )

    # Strategy-eligibility log (counterfactual entries for every hypothesis).
    await db.execute(
        """
        CREATE TABLE IF NOT EXISTS strategy_signals (
            id             INTEGER PRIMARY KEY AUTOINCREMENT,
            mint           TEXT NOT NULL,
            strategy       TEXT NOT NULL,
            kind           TEXT,
            interval_label TEXT,
            entry_price    REAL,
            liquidity_usd  REAL,
            mcap_usd       REAL,
            signal_ts      INTEGER NOT NULL,
            UNIQUE (mint, strategy)
        )
        """
    )
    await db.execute(
        "CREATE INDEX IF NOT EXISTS idx_strategy_signals_strat "
        "ON strategy_signals (strategy, signal_ts)"
    )

    # On-chain enrichment signals (budgeted, candidate-gated). New table, so the
    # schema.sql executescript already CREATEs it — guarded here too for parity
    # with the documented additive-schema pattern and so a _migrate-only path is
    # never missing it.
    await db.execute(
        """
        CREATE TABLE IF NOT EXISTS onchain_signals (
            mint                TEXT PRIMARY KEY,
            holder_count        INTEGER,
            raw_top1_pct        REAL,
            raw_top10_pct       REAL,
            real_top1_pct       REAL,
            real_top10_pct      REAL,
            pool_pct            REAL,
            real_holders_in_top INTEGER,
            enriched_ts         INTEGER NOT NULL
        )
        """
    )
    await db.execute(
        "CREATE INDEX IF NOT EXISTS idx_onchain_enriched ON onchain_signals (enriched_ts)"
    )

    # The pools table is additive for pre-existing databases (executescript only
    # CREATEs IF NOT EXISTS, which is enough since it's a new table, but guard
    # explicitly so the column set is always present for upsert_pool).
    await db.execute(
        """
        CREATE TABLE IF NOT EXISTS pools (
            mint          TEXT PRIMARY KEY,
            pool_address  TEXT,
            dex           TEXT,
            quote_mint    TEXT,
            base_price_usd REAL,
            reserve_usd   REAL,
            captured_ts   INTEGER NOT NULL
        )
        """
    )


# ---------------------------------------------------------------------------
# Inserts
# ---------------------------------------------------------------------------
async def insert_token(
    mint: str,
    pair_address: Optional[str] = None,
    source: Optional[str] = None,
    first_seen_ts: Optional[int] = None,
    db_path: Optional[str] = None,
) -> None:
    """Insert a token, ignoring duplicates on ``mint``."""
    db = await get_db(db_path)
    await db.execute(
        """
        INSERT OR IGNORE INTO tokens (mint, pair_address, first_seen_ts, source)
        VALUES (?, ?, ?, ?)
        """,
        (mint, pair_address, first_seen_ts or _now(), source),
    )
    await db.commit()


async def insert_phase_result(
    token_mint: str,
    phase: int,
    passed: Optional[bool],
    reason: Optional[str] = None,
    raw_json: Optional[str] = None,
    checked_ts: Optional[int] = None,
    db_path: Optional[str] = None,
) -> int:
    """Record the outcome of a filter phase. Returns the new row id.

    ``passed`` is tri-state: True (pass), False (reject), or None (unknown —
    missing data / timeout / not-yet-built). None is stored as SQL NULL and
    must never be coerced to a boolean.
    """
    passed_val = None if passed is None else int(passed)
    db = await get_db(db_path)
    cursor = await db.execute(
        """
        INSERT INTO phase_results
            (token_mint, phase, passed, reason, raw_json, checked_ts)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (token_mint, phase, passed_val, reason, raw_json, checked_ts or _now()),
    )
    await db.commit()
    return cursor.lastrowid or 0


async def insert_snapshot(
    token_mint: str,
    interval_label: str,
    price_usd: Optional[float] = None,
    liquidity_usd: Optional[float] = None,
    mcap_usd: Optional[float] = None,
    snapshot_ts: Optional[int] = None,
    delisted: bool = False,
    holder_count: Optional[int] = None,
    buys: Optional[int] = None,
    sells: Optional[int] = None,
    volume_usd: Optional[float] = None,
    db_path: Optional[str] = None,
) -> int:
    """Record a forward-check price snapshot. Returns the new row id.

    ``delisted=True`` marks a snapshot where the pair stopped returning data
    (rugged/delisted). Such rows carry price/liquidity/mcap of 0 — a critical
    data point for backtesting, not an error.

    ``holder_count`` is the on-chain holder count at this checkpoint (Helius);
    NULL when on-chain enrichment is disabled. Comparing it across intervals
    yields holder-growth velocity.

    ``buys`` / ``sells`` / ``volume_usd`` are the 5-minute trading-flow figures
    at this checkpoint (free in the DexScreener payload). Tracking sell-pressure
    over time is the visible signature of a dump — captured now so future
    analysis can test whether it predicts a rug/bleed.
    """
    db = await get_db(db_path)
    cursor = await db.execute(
        """
        INSERT INTO price_snapshots
            (token_mint, interval_label, price_usd, liquidity_usd,
             mcap_usd, holder_count, buys, sells, volume_usd, delisted, snapshot_ts)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            token_mint,
            interval_label,
            price_usd,
            liquidity_usd,
            mcap_usd,
            holder_count,
            buys,
            sells,
            volume_usd,
            int(delisted),
            snapshot_ts or _now(),
        ),
    )
    await db.commit()
    return cursor.lastrowid or 0


async def upsert_pool(
    mint: str,
    pool_address: Optional[str],
    dex: Optional[str],
    quote_mint: Optional[str],
    base_price_usd: Optional[float],
    reserve_usd: Optional[float],
    captured_ts: Optional[int] = None,
    db_path: Optional[str] = None,
) -> None:
    """Record (or refresh) the discovery-time AMM pool state for ``mint``.

    Upserts the latest sighting; COALESCE keeps any previously-captured field
    when a newer sighting omits it (e.g. a trending re-sighting without reserve),
    so a row never loses data it once had. Skips writing when there's nothing
    useful to store (no pool address and no price).
    """
    if not pool_address and base_price_usd is None:
        return
    db = await get_db(db_path)
    await db.execute(
        """
        INSERT INTO pools
            (mint, pool_address, dex, quote_mint, base_price_usd, reserve_usd, captured_ts)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(mint) DO UPDATE SET
            pool_address   = COALESCE(excluded.pool_address, pools.pool_address),
            dex            = COALESCE(excluded.dex, pools.dex),
            quote_mint     = COALESCE(excluded.quote_mint, pools.quote_mint),
            base_price_usd = COALESCE(excluded.base_price_usd, pools.base_price_usd),
            reserve_usd    = COALESCE(excluded.reserve_usd, pools.reserve_usd),
            captured_ts    = excluded.captured_ts
        """,
        (mint, pool_address, dex, quote_mint, base_price_usd, reserve_usd,
         captured_ts or _now()),
    )
    await db.commit()


async def upsert_onchain_signals(
    mint: str, signals: dict[str, Any], db_path: Optional[str] = None
) -> None:
    """Store the budgeted on-chain enrichment for ``mint`` (one row per mint).

    ``signals`` is the dict ``ingest.helius.onchain_signals`` returns; its keys
    are mapped to the table's columns. COALESCE on conflict keeps any previously
    stored field a later (possibly partial) re-enrichment omits. enriched_ts is
    refreshed each call — it's what the daily-budget counter counts.
    """
    db = await get_db(db_path)
    await db.execute(
        """
        INSERT INTO onchain_signals
            (mint, holder_count, raw_top1_pct, raw_top10_pct, real_top1_pct,
             real_top10_pct, pool_pct, real_holders_in_top, enriched_ts)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(mint) DO UPDATE SET
            holder_count        = COALESCE(excluded.holder_count, onchain_signals.holder_count),
            raw_top1_pct        = COALESCE(excluded.raw_top1_pct, onchain_signals.raw_top1_pct),
            raw_top10_pct       = COALESCE(excluded.raw_top10_pct, onchain_signals.raw_top10_pct),
            real_top1_pct       = COALESCE(excluded.real_top1_pct, onchain_signals.real_top1_pct),
            real_top10_pct      = COALESCE(excluded.real_top10_pct, onchain_signals.real_top10_pct),
            pool_pct            = COALESCE(excluded.pool_pct, onchain_signals.pool_pct),
            real_holders_in_top = COALESCE(excluded.real_holders_in_top, onchain_signals.real_holders_in_top),
            enriched_ts         = excluded.enriched_ts
        """,
        (
            mint,
            signals.get("onchain_holder_count"),
            signals.get("onchain_top1_pct"),
            signals.get("onchain_top10_pct"),
            signals.get("onchain_real_top1_pct"),
            signals.get("onchain_real_top10_pct"),
            signals.get("onchain_pool_pct"),
            signals.get("onchain_real_holders_in_top"),
            _now(),
        ),
    )
    await db.commit()


async def get_onchain_signals(
    mint: str, db_path: Optional[str] = None
) -> Optional[dict[str, Any]]:
    """The stored on-chain enrichment row for ``mint``, or None."""
    db = await get_db(db_path)
    cur = await db.execute("SELECT * FROM onchain_signals WHERE mint = ?", (mint,))
    row = await cur.fetchone()
    return dict(row) if row else None


async def onchain_already_enriched(
    mint: str, db_path: Optional[str] = None
) -> bool:
    """True if ``mint`` has already been on-chain enriched (don't double-spend budget)."""
    db = await get_db(db_path)
    cur = await db.execute("SELECT 1 FROM onchain_signals WHERE mint = ? LIMIT 1", (mint,))
    return await cur.fetchone() is not None


async def count_onchain_enriched_since(
    ts: int, db_path: Optional[str] = None
) -> int:
    """How many tokens have been on-chain enriched at/after ``ts`` (the daily counter)."""
    db = await get_db(db_path)
    cur = await db.execute(
        "SELECT COUNT(*) FROM onchain_signals WHERE enriched_ts >= ?", (ts,)
    )
    row = await cur.fetchone()
    return int(row[0]) if row else 0


async def record_strategy_signal(
    mint: str,
    strategy: str,
    kind: str,
    interval_label: str,
    entry_price: Optional[float],
    liquidity_usd: Optional[float],
    mcap_usd: Optional[float],
    signal_ts: Optional[int] = None,
    db_path: Optional[str] = None,
) -> None:
    """Log that ``strategy`` was eligible for ``mint`` (its counterfactual entry).

    INSERT OR IGNORE on (mint, strategy) → records only the FIRST qualifying
    moment, so each strategy gets exactly one virtual trade per token. Cheap and
    slot-independent: this is the dataset the weekend hypothesis analysis runs on.
    """
    db = await get_db(db_path)
    await db.execute(
        """
        INSERT OR IGNORE INTO strategy_signals
            (mint, strategy, kind, interval_label, entry_price, liquidity_usd,
             mcap_usd, signal_ts)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (mint, strategy, kind, interval_label, entry_price, liquidity_usd,
         mcap_usd, signal_ts or _now()),
    )
    await db.commit()


async def t0_snapshot(
    mint: str, db_path: Optional[str] = None
) -> Optional[dict[str, Any]]:
    """The token's T0 price/liquidity/mcap (the discovery-entry baseline), or None."""
    db = await get_db(db_path)
    cur = await db.execute(
        "SELECT price_usd, liquidity_usd, mcap_usd, buys, sells FROM price_snapshots "
        "WHERE token_mint=? AND interval_label='T0' ORDER BY id LIMIT 1", (mint,))
    row = await cur.fetchone()
    return dict(row) if row else None


async def checkpoint_history(
    mint: str, db_path: Optional[str] = None
) -> dict[str, Any]:
    """History bits a checkpoint strategy needs: T0 price, peak price, the prior
    holder reading, first-seen ts and source — one small query each.

    Returns a dict (values may be None when not yet observed).
    """
    db = await get_db(db_path)
    out: dict[str, Any] = {
        "t0_price": None, "peak_price": None, "prev_holders": None,
        "first_seen_ts": None, "source": None,
    }
    cur = await db.execute(
        "SELECT price_usd FROM price_snapshots WHERE token_mint=? AND interval_label='T0' "
        "AND delisted=0 AND price_usd>0 ORDER BY id LIMIT 1", (mint,))
    row = await cur.fetchone()
    if row:
        out["t0_price"] = row["price_usd"]
    cur = await db.execute(
        "SELECT MAX(price_usd) p FROM price_snapshots WHERE token_mint=? AND delisted=0 "
        "AND price_usd>0 AND liquidity_usd>500", (mint,))
    row = await cur.fetchone()
    if row:
        out["peak_price"] = row["p"]
    # second-most-recent non-null holder reading (the "previous" checkpoint's)
    cur = await db.execute(
        "SELECT holder_count FROM price_snapshots WHERE token_mint=? AND holder_count IS NOT NULL "
        "ORDER BY snapshot_ts DESC LIMIT 2", (mint,))
    hrows = await cur.fetchall()
    if len(hrows) >= 2:
        out["prev_holders"] = hrows[1]["holder_count"]
    cur = await db.execute("SELECT first_seen_ts, source FROM tokens WHERE mint=?", (mint,))
    row = await cur.fetchone()
    if row:
        out["first_seen_ts"] = row["first_seen_ts"]
        out["source"] = row["source"]
    return out


async def get_pool(
    mint: str, db_path: Optional[str] = None
) -> Optional[dict[str, Any]]:
    """The captured pool row for ``mint`` (pool address, dex, price, reserve)."""
    db = await get_db(db_path)
    cur = await db.execute("SELECT * FROM pools WHERE mint = ?", (mint,))
    row = await cur.fetchone()
    return dict(row) if row else None


async def latest_price_liq(
    mint: str, db_path: Optional[str] = None
) -> Optional[tuple[float, Optional[float]]]:
    """Most recent non-delisted (price_usd, liquidity_usd) for ``mint``.

    Prefers the freshest forward-tracker snapshot (updated each checkpoint),
    falling back to the captured discovery pool state. Powers the PoolQuoter's
    mark path so it tracks price movement without spending a quote API call —
    the forward tracker already resolves a fresh price for every tracked token.
    Returns None when no price has ever been observed.
    """
    db = await get_db(db_path)
    cur = await db.execute(
        "SELECT price_usd, liquidity_usd FROM price_snapshots "
        "WHERE token_mint = ? AND delisted = 0 AND price_usd > 0 "
        "ORDER BY snapshot_ts DESC LIMIT 1",
        (mint,),
    )
    row = await cur.fetchone()
    # Preserve a KNOWN-zero liquidity as 0.0 (distinct from SQL NULL → None): the
    # PoolQuoter's dead-pool guard needs to tell "rugged, liquidity pulled" (0.0)
    # apart from "liquidity unknown" (None). Collapsing 0.0→None (the old falsy
    # check) is what let rugged tokens mark at their frozen price (phantom profit).
    if row is not None and row["price_usd"]:
        return float(row["price_usd"]), (
            float(row["liquidity_usd"]) if row["liquidity_usd"] is not None else None
        )
    pool = await get_pool(mint, db_path=db_path)
    if pool and pool["base_price_usd"]:
        return float(pool["base_price_usd"]), (
            float(pool["reserve_usd"]) if pool["reserve_usd"] is not None else None
        )
    return None


async def latest_alive_mark(
    mint: str, db_path: Optional[str] = None
) -> Optional[tuple[float, Optional[float], int]]:
    """Most recent non-delisted (price_usd, liquidity_usd, snapshot_ts) for ``mint``.

    Like ``latest_price_liq`` but carries the snapshot timestamp so callers can
    judge freshness. Powers the shadow trader's last-known-good exit guard: a
    position the QUOTER can't mark may still be alive per the forward tracker, and
    that should not be booked as a -100% total loss. Returns None if never priced.
    """
    db = await get_db(db_path)
    cur = await db.execute(
        "SELECT price_usd, liquidity_usd, snapshot_ts FROM price_snapshots "
        "WHERE token_mint = ? AND delisted = 0 AND price_usd > 0 "
        "ORDER BY snapshot_ts DESC LIMIT 1",
        (mint,),
    )
    row = await cur.fetchone()
    if row is not None and row["price_usd"]:
        return (
            float(row["price_usd"]),
            float(row["liquidity_usd"]) if row["liquidity_usd"] else None,
            int(row["snapshot_ts"]),
        )
    return None


async def price_near_ts(
    mint: str, ts: int, db_path: Optional[str] = None
) -> Optional[float]:
    """The token's price_usd from the snapshot at/just before ``ts`` (its entry
    baseline), falling back to the earliest snapshot if none precedes ``ts``.

    Used to value a position by USD-price RATIO (price_now / price_entry), which
    is venue-agnostic — it sidesteps the pool-vs-Jupiter raw-unit scale mismatch
    that makes raw token counts non-comparable across venues.
    """
    db = await get_db(db_path)
    cur = await db.execute(
        "SELECT price_usd FROM price_snapshots "
        "WHERE token_mint = ? AND price_usd > 0 AND snapshot_ts <= ? "
        "ORDER BY snapshot_ts DESC LIMIT 1",
        (mint, ts),
    )
    row = await cur.fetchone()
    if row is None:  # opened before any snapshot — use the earliest we have
        cur = await db.execute(
            "SELECT price_usd FROM price_snapshots "
            "WHERE token_mint = ? AND price_usd > 0 "
            "ORDER BY snapshot_ts ASC LIMIT 1",
            (mint,),
        )
        row = await cur.fetchone()
    return float(row["price_usd"]) if row and row["price_usd"] else None


async def t0_liquidity(
    token_mint: str, db_path: Optional[str] = None
) -> Optional[float]:
    """Liquidity recorded on a token's T0 snapshot, or None if missing/null.

    Used to decide whether a later checkpoint still needs to spend a pools call:
    if T0 already carries liquidity (e.g. from the free discovery hint), the
    follow-up backfill is skipped.
    """
    db = await get_db(db_path)
    cur = await db.execute(
        "SELECT liquidity_usd FROM price_snapshots "
        "WHERE token_mint = ? AND interval_label = 'T0' ORDER BY id LIMIT 1",
        (token_mint,),
    )
    row = await cur.fetchone()
    if row is None or not row["liquidity_usd"]:
        return None
    return row["liquidity_usd"]


async def update_t0_liquidity(
    token_mint: str, liquidity_usd: float, db_path: Optional[str] = None
) -> bool:
    """Backfill the T0 snapshot's liquidity when it was first captured null.

    Updates only a non-delisted T0 row whose liquidity is NULL/0 — the
    entry-liquidity proxy for tokens whose pool reserve indexed after T0
    (GeckoTerminal's ~1-2min lag). Returns True if a row was updated.
    """
    db = await get_db(db_path)
    cur = await db.execute(
        "UPDATE price_snapshots SET liquidity_usd = ? "
        "WHERE token_mint = ? AND interval_label = 'T0' AND delisted = 0 "
        "AND (liquidity_usd IS NULL OR liquidity_usd = 0)",
        (liquidity_usd, token_mint),
    )
    await db.commit()
    return cur.rowcount > 0


async def phase_verdicts(
    phases: list[int], db_path: Optional[str] = None
) -> dict[str, dict[int, Optional[int]]]:
    """``{token_mint: {phase: passed}}`` for the given phases — ONE flat scan.

    NOT a per-token correlated subquery (``(SELECT passed FROM phase_results
    WHERE token_mint=t.mint AND phase=N) = 1``, evaluated once per row). That
    pattern is pathologically slow at this table's volume — proven: a single
    COUNT took 5+ minutes against ~20k tokens, even with a freshly checkpointed
    WAL, because SQLite re-runs the scalar subquery per outer row regardless of
    indexing. validate.py already avoided this (flat scan + in-memory join);
    every other reporting tool must use this helper instead of inlining SQL.
    """
    db = await get_db(db_path)
    placeholders = ",".join("?" * len(phases))
    rows = await (await db.execute(
        f"SELECT token_mint, phase, passed FROM phase_results "
        f"WHERE phase IN ({placeholders})",
        phases,
    )).fetchall()
    out: dict[str, dict[int, Optional[int]]] = {}
    for r in rows:
        out.setdefault(r["token_mint"], {})[r["phase"]] = r["passed"]
    return out


async def candidate_mints(db_path: Optional[str] = None) -> dict[str, int]:
    """``{mint: first_seen_ts}`` for every token that AFFIRMATIVELY passed
    every gate in ``settings.candidate_gates`` — the single source of truth
    for what a "candidate" is (see core.config). Flat scan + in-memory join
    (see ``phase_verdicts``), not a correlated subquery per token.
    """
    gates = settings.candidate_gates
    db = await get_db(db_path)
    token_rows = await (await db.execute(
        "SELECT mint, first_seen_ts FROM tokens"
    )).fetchall()
    if not gates:
        return {r["mint"]: r["first_seen_ts"] for r in token_rows}
    verdicts = await phase_verdicts(gates, db_path=db_path)
    return {
        r["mint"]: r["first_seen_ts"] for r in token_rows
        if all(verdicts.get(r["mint"], {}).get(g) == 1 for g in gates)
    }


# ---------------------------------------------------------------------------
# Scheduled forward checks (durable queue — survives restarts)
# ---------------------------------------------------------------------------
async def schedule_check(
    token_mint: str,
    interval_label: str,
    interval_secs: int,
    due_ts: int,
    created_ts: Optional[int] = None,
    db_path: Optional[str] = None,
) -> None:
    """Persist a pending forward check. Idempotent per (token, interval)."""
    db = await get_db(db_path)
    await db.execute(
        """
        INSERT OR IGNORE INTO scheduled_checks
            (token_mint, interval_label, interval_secs, due_ts,
             status, created_ts)
        VALUES (?, ?, ?, ?, 'pending', ?)
        """,
        (token_mint, interval_label, interval_secs, due_ts, created_ts or _now()),
    )
    await db.commit()


async def due_checks(
    now_ts: int, limit: int = 1000, db_path: Optional[str] = None
) -> list[dict[str, Any]]:
    """Pending checks whose due_ts has arrived, oldest first."""
    db = await get_db(db_path)
    cursor = await db.execute(
        """
        SELECT * FROM scheduled_checks
        WHERE status = 'pending' AND due_ts <= ?
        ORDER BY due_ts ASC
        LIMIT ?
        """,
        (now_ts, limit),
    )
    return [dict(r) for r in await cursor.fetchall()]


async def pending_checks(db_path: Optional[str] = None) -> list[dict[str, Any]]:
    """All pending checks (used by the scheduler on startup recovery)."""
    db = await get_db(db_path)
    cursor = await db.execute(
        "SELECT * FROM scheduled_checks WHERE status = 'pending' ORDER BY due_ts ASC"
    )
    return [dict(r) for r in await cursor.fetchall()]


async def update_check_due_ts(
    check_id: int, new_due_ts: int, db_path: Optional[str] = None
) -> None:
    """Push a check's due date forward (e.g., for backoff)."""
    db = await get_db(db_path)
    await db.execute(
        "UPDATE scheduled_checks SET due_ts = ? WHERE id = ?",
        (new_due_ts, check_id),
    )
    await db.commit()


async def update_check_status(
    check_id: int, status: str, db_path: Optional[str] = None
) -> None:
    """Transition a scheduled check to 'done' or 'missed'."""
    db = await get_db(db_path)
    await db.execute(
        "UPDATE scheduled_checks SET status = ? WHERE id = ?",
        (status, check_id),
    )
    await db.commit()


async def last_snapshot_delisted(
    mint: str, db_path: Optional[str] = None
) -> Optional[bool]:
    """delisted flag of the most recent snapshot for ``mint`` (None if none yet).

    Lets the forward tracker require TWO consecutive confirmed delists before it
    cancels a token's remaining checks — a single 'provider reached but absent'
    reading can be a transient indexing blip, two in a row is a real death.
    """
    db = await get_db(db_path)
    cur = await db.execute(
        "SELECT delisted FROM price_snapshots WHERE token_mint = ? "
        "ORDER BY id DESC LIMIT 1",
        (mint,),
    )
    row = await cur.fetchone()
    return bool(row["delisted"]) if row is not None else None


async def cancel_pending_checks(
    mint: str, db_path: Optional[str] = None
) -> int:
    """Cancel a dead token's remaining PENDING checks (it's confirmed delisted, so
    further checks would only re-confirm price=0). Returns how many were cancelled.
    'cancelled' is distinct from 'missed' (an honest gap) and 'done'."""
    db = await get_db(db_path)
    cur = await db.execute(
        "UPDATE scheduled_checks SET status = 'cancelled' "
        "WHERE token_mint = ? AND status = 'pending'",
        (mint,),
    )
    await db.commit()
    return cur.rowcount or 0

# ---------------------------------------------------------------------------
# Shadow trading (PAPER positions against real Jupiter quotes — no money)
# ---------------------------------------------------------------------------
async def open_shadow_position(
    mint: str,
    usd_in: float,
    tokens_bought: int,
    entry_impact_pct: Optional[float] = None,
    route_label: Optional[str] = None,
    opened_ts: Optional[int] = None,
    strategy: str = "fresh_snipe",
    entry_liq_usd: Optional[float] = None,
    entry_mcap_usd: Optional[float] = None,
    entry_buys: Optional[int] = None,
    entry_sells: Optional[int] = None,
    entry_token_age_secs: Optional[int] = None,
    entry_source: Optional[str] = None,
    initial_realized_usd: float = 0.0,
    db_path: Optional[str] = None,
) -> int:
    """Open a shadow position. Returns the new row id, or 0 if one is already
    open for this (mint, strategy) (the partial unique index enforces it).

    ``initial_realized_usd`` seeds ``realized_usd`` — the cost model passes the
    negative entry cost (fee + tip + entry haircut) so it flows straight into
    P&L (PnL = realized - usd_in) without a separate costs column.
    """
    db = await get_db(db_path)
    try:
        cur = await db.execute(
            """
            INSERT INTO shadow_positions
                (mint, strategy, opened_ts, usd_in, tokens_bought, tokens_remaining,
                 entry_impact_pct, route_label, realized_usd,
                 entry_liq_usd, entry_mcap_usd, entry_buys, entry_sells,
                 entry_token_age_secs, entry_source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (mint, strategy, opened_ts or _now(), usd_in, tokens_bought,
             tokens_bought, entry_impact_pct, route_label, initial_realized_usd,
             entry_liq_usd, entry_mcap_usd, entry_buys, entry_sells,
             entry_token_age_secs, entry_source),
        )
        await db.commit()
        return cur.lastrowid or 0
    except aiosqlite.IntegrityError:
        return 0  # already an open position for this (mint, strategy)


async def has_open_shadow_position(
    mint: str, strategy: Optional[str] = None, db_path: Optional[str] = None
) -> bool:
    db = await get_db(db_path)
    if strategy is None:
        cur = await db.execute(
            "SELECT 1 FROM shadow_positions WHERE mint = ? AND state = 'open' LIMIT 1",
            (mint,),
        )
    else:
        cur = await db.execute(
            "SELECT 1 FROM shadow_positions WHERE mint = ? AND strategy = ? "
            "AND state = 'open' LIMIT 1",
            (mint, strategy),
        )
    return await cur.fetchone() is not None


async def count_open_by_strategy(db_path: Optional[str] = None) -> dict[str, int]:
    """``{strategy: open_count}`` — per-strategy slot accounting."""
    db = await get_db(db_path)
    cur = await db.execute(
        "SELECT strategy, COUNT(*) FROM shadow_positions WHERE state='open' GROUP BY strategy"
    )
    return {row[0]: row[1] for row in await cur.fetchall()}


async def count_open_shadow_positions(db_path: Optional[str] = None) -> int:
    db = await get_db(db_path)
    cur = await db.execute(
        "SELECT COUNT(*) FROM shadow_positions WHERE state = 'open'"
    )
    (n,) = await cur.fetchone()
    return n


async def open_shadow_positions(db_path: Optional[str] = None) -> list[dict[str, Any]]:
    """All currently-open shadow positions, oldest first (management loop)."""
    db = await get_db(db_path)
    cur = await db.execute(
        "SELECT * FROM shadow_positions WHERE state = 'open' ORDER BY opened_ts ASC"
    )
    return [dict(r) for r in await cur.fetchall()]


async def update_shadow_position(
    position_id: int,
    tokens_remaining: int,
    rungs_done: str,
    peak_ret_pct: float,
    realized_usd: float,
    last_ret_pct: Optional[float],
    last_mark_ts: Optional[int] = None,
    ladder_completed_ts: Optional[int] = None,
    db_path: Optional[str] = None,
) -> None:
    """Persist mark-to-market + scale-out progress for an open position.

    ``ladder_completed_ts`` is written only once (when the caller first sets it);
    COALESCE preserves the existing value on subsequent ticks so the moonbag
    timer origin never shifts.
    """
    db = await get_db(db_path)
    await db.execute(
        """
        UPDATE shadow_positions
           SET tokens_remaining = ?, rungs_done = ?, peak_ret_pct = ?,
               realized_usd = ?, last_ret_pct = ?, last_mark_ts = ?,
               ladder_completed_ts = COALESCE(ladder_completed_ts, ?)
         WHERE id = ?
        """,
        (tokens_remaining, rungs_done, peak_ret_pct, realized_usd,
         last_ret_pct, last_mark_ts or _now(), ladder_completed_ts, position_id),
    )
    await db.commit()


async def close_shadow_position(
    position_id: int,
    close_reason: str,
    realized_usd: float,
    last_ret_pct: Optional[float] = None,
    close_ts: Optional[int] = None,
    db_path: Optional[str] = None,
) -> None:
    """Mark a shadow position closed (flat) with its final realized proceeds."""
    db = await get_db(db_path)
    await db.execute(
        """
        UPDATE shadow_positions
           SET state = 'closed', tokens_remaining = 0, close_reason = ?,
               realized_usd = ?, last_ret_pct = ?, close_ts = ?
         WHERE id = ?
        """,
        (close_reason, realized_usd, last_ret_pct, close_ts or _now(), position_id),
    )
    await db.commit()


async def record_shadow_fill(
    position_id: int,
    kind: str,
    fraction: Optional[float],
    tokens: Optional[int],
    usd: Optional[float],
    ret_pct: Optional[float] = None,
    ts: Optional[int] = None,
    db_path: Optional[str] = None,
) -> None:
    """Append one leg (buy / scale-out / exit) to a position's audit trail."""
    db = await get_db(db_path)
    await db.execute(
        """
        INSERT INTO shadow_fills
            (position_id, ts, kind, fraction, tokens, usd, ret_pct)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (position_id, ts or _now(), kind, fraction, tokens, usd, ret_pct),
    )
    await db.commit()


async def shadow_positions_for_dashboard(
    limit: int = 40, db_path: Optional[str] = None
) -> list[dict[str, Any]]:
    """Open positions first (newest), then recently-closed, for the dashboard."""
    db = await get_db(db_path)
    cur = await db.execute(
        """
        SELECT * FROM shadow_positions
        ORDER BY (state = 'open') DESC,
                 COALESCE(close_ts, opened_ts) DESC
        LIMIT ?
        """,
        (limit,),
    )
    return [dict(r) for r in await cur.fetchall()]


# ---------------------------------------------------------------------------
# Queries (used by analyze.py)
# ---------------------------------------------------------------------------
async def get_token(
    mint: str, db_path: Optional[str] = None
) -> Optional[dict[str, Any]]:
    """Fetch a single token row as a dict, or None if absent."""
    db = await get_db(db_path)
    cursor = await db.execute("SELECT * FROM tokens WHERE mint = ?", (mint,))
    row = await cursor.fetchone()
    return dict(row) if row else None


async def phase_pass_rates(
    db_path: Optional[str] = None,
) -> list[dict[str, Any]]:
    """Aggregate pass/fail/unknown counts grouped by phase.

    Three-state aware: ``passed`` counts only ``passed = 1`` rows, ``failed``
    only ``passed = 0``, and ``unknown`` the NULL (could-not-determine) rows.
    """
    db = await get_db(db_path)
    cursor = await db.execute(
        """
        SELECT
            phase,
            COUNT(*)                                        AS total,
            SUM(CASE WHEN passed = 1 THEN 1 ELSE 0 END)     AS passed,
            SUM(CASE WHEN passed = 0 THEN 1 ELSE 0 END)     AS failed,
            SUM(CASE WHEN passed IS NULL THEN 1 ELSE 0 END) AS unknown
        FROM phase_results
        GROUP BY phase
        ORDER BY phase
        """
    )
    rows = await cursor.fetchall()
    return [dict(r) for r in rows]


async def snapshots_for_token(
    token_mint: str, db_path: Optional[str] = None
) -> list[dict[str, Any]]:
    """All price snapshots for a token, oldest first."""
    db = await get_db(db_path)
    cursor = await db.execute(
        """
        SELECT * FROM price_snapshots
        WHERE token_mint = ?
        ORDER BY snapshot_ts ASC
        """,
        (token_mint,),
    )
    rows = await cursor.fetchall()
    return [dict(r) for r in rows]


async def tokens_with_snapshots(
    interval_label: str, db_path: Optional[str] = None
) -> list[dict[str, Any]]:
    """Join tokens -> price_snapshots for a given interval label.

    Powers analyze.py's performance reporting (e.g. price at 24h vs.
    first seen).
    """
    db = await get_db(db_path)
    cursor = await db.execute(
        """
        SELECT
            t.mint,
            t.source,
            t.first_seen_ts,
            s.interval_label,
            s.price_usd,
            s.liquidity_usd,
            s.mcap_usd,
            s.snapshot_ts
        FROM tokens t
        JOIN price_snapshots s ON s.token_mint = t.mint
        WHERE s.interval_label = ?
        ORDER BY t.first_seen_ts ASC
        """,
        (interval_label,),
    )
    rows = await cursor.fetchall()
    return [dict(r) for r in rows]
