-- Solana Token Paper-Trading Scanner — SQLite schema
-- Designed for aiosqlite access. Run via storage.db.init_db().

PRAGMA foreign_keys = ON;

-- ---------------------------------------------------------------------------
-- tokens: every mint the scanner has ever observed.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS tokens (
    mint          TEXT PRIMARY KEY,
    pair_address  TEXT,
    first_seen_ts INTEGER NOT NULL,   -- unix epoch seconds
    source        TEXT                 -- ingest source, e.g. "helius", "birdeye"
);

-- ---------------------------------------------------------------------------
-- pools: the discovery-time AMM pool state for a mint, captured FREE from the
-- GeckoTerminal new_pools/trending payload (pool address, dex, base price, and
-- reserve all arrive with discovery — no extra API call). This is what lets the
-- PoolQuoter value a fill DIRECTLY against the native venue for tokens Jupiter's
-- aggregator hasn't indexed yet (the ~85% "no route" tail). One row per mint;
-- upserted whenever a fresher discovery sighting carries pool data.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS pools (
    mint          TEXT PRIMARY KEY,
    pool_address  TEXT,
    dex           TEXT,                -- gecko dex id, e.g. "meteora", "pump-fun"
    quote_mint    TEXT,                -- the paired asset (usually wSOL/USDC)
    base_price_usd REAL,              -- base-token price at capture (USD)
    reserve_usd   REAL,                -- pool reserve_in_usd at capture
    captured_ts   INTEGER NOT NULL,    -- unix epoch seconds
    FOREIGN KEY (mint) REFERENCES tokens(mint) ON DELETE CASCADE
);

-- ---------------------------------------------------------------------------
-- onchain_signals: budgeted on-chain enrichment (holder concentration). Filled by
-- a candidate-gated, daily-budget-capped worker step so a free RPC tier lasts the
-- month (calling per-token blew the limit on day 1). raw_* = pool-INCLUSIVE (the
-- meaningless ~99%); real_* = pool-EXCLUDED (the figure that should predict rugs).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS onchain_signals (
    mint                TEXT PRIMARY KEY,
    holder_count        INTEGER,
    raw_top1_pct        REAL,
    raw_top10_pct       REAL,
    real_top1_pct       REAL,
    real_top10_pct      REAL,
    pool_pct            REAL,
    real_holders_in_top INTEGER,
    enriched_ts         INTEGER NOT NULL,
    FOREIGN KEY (mint) REFERENCES tokens(mint) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_onchain_enriched ON onchain_signals (enriched_ts);

-- ---------------------------------------------------------------------------
-- strategy_signals: EVERY token each strategy was eligible for (its counterfactual
-- entry), regardless of whether a paper slot was free. Decouples hypothesis
-- evaluation from slot-limited execution: joined to price_snapshots, this gives
-- each strategy's outcome over its FULL eligible population (thousands of virtual
-- trades) — the statistical power the 9 paper slots can't provide. One row per
-- (mint, strategy): the FIRST moment the token qualified.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS strategy_signals (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    mint           TEXT NOT NULL,
    strategy       TEXT NOT NULL,
    kind           TEXT,                -- discovery | checkpoint
    interval_label TEXT,                -- checkpoint it fired at ('T0' for discovery)
    entry_price    REAL,                -- price at eligibility (counterfactual entry)
    liquidity_usd  REAL,
    mcap_usd       REAL,
    signal_ts      INTEGER NOT NULL,
    UNIQUE (mint, strategy),
    FOREIGN KEY (mint) REFERENCES tokens(mint) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_strategy_signals_strat
    ON strategy_signals (strategy, signal_ts);

-- ---------------------------------------------------------------------------
-- phase_results: outcome of each filter phase applied to a token.
-- A token accumulates one row per phase it is evaluated against.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS phase_results (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    token_mint  TEXT NOT NULL,
    phase       INTEGER NOT NULL,      -- filter phase number
    passed      INTEGER,               -- 1=pass, 0=reject, NULL=unknown (first-class)
    reason      TEXT,                  -- short human-readable explanation
    raw_json    TEXT,                  -- raw provider payload for auditing
    checked_ts  INTEGER NOT NULL,      -- unix epoch seconds
    FOREIGN KEY (token_mint) REFERENCES tokens(mint) ON DELETE CASCADE
);

-- ---------------------------------------------------------------------------
-- price_snapshots: forward-check price/liquidity/mcap at each interval.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS price_snapshots (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    token_mint     TEXT NOT NULL,
    interval_label TEXT NOT NULL,      -- "T0", "1m", "5m", "1h", "24h"
    price_usd      REAL,
    liquidity_usd  REAL,
    mcap_usd       REAL,
    holder_count   INTEGER,            -- on-chain holders at this checkpoint (Helius; NULL if disabled)
    buys           INTEGER,            -- buy txns in the last 5min at this checkpoint (sell-pressure tracking)
    sells          INTEGER,            -- sell txns in the last 5min — a dump shows sells >> buys
    volume_usd     REAL,               -- 5min volume at this checkpoint
    delisted       INTEGER NOT NULL DEFAULT 0,  -- 1 = pair stopped returning data (rugged/delisted)
    snapshot_ts    INTEGER NOT NULL,   -- unix epoch seconds
    FOREIGN KEY (token_mint) REFERENCES tokens(mint) ON DELETE CASCADE
);

-- ---------------------------------------------------------------------------
-- scheduled_checks: durable queue of forward price checks. Persisted so the
-- scheduler survives process restarts (reload pending, re-run due, mark
-- overdue-past-grace as missed). One row per (token, interval).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS scheduled_checks (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    token_mint     TEXT NOT NULL,
    interval_label TEXT NOT NULL,      -- which forward interval this fulfils
    interval_secs  INTEGER NOT NULL,   -- offset from first_seen, seconds
    due_ts         INTEGER NOT NULL,   -- first_seen_ts + interval_secs (unix epoch)
    status         TEXT NOT NULL DEFAULT 'pending',  -- pending | done | missed
    created_ts     INTEGER NOT NULL,
    UNIQUE (token_mint, interval_label),             -- idempotent scheduling
    FOREIGN KEY (token_mint) REFERENCES tokens(mint) ON DELETE CASCADE
);

-- ---------------------------------------------------------------------------
-- shadow_positions: PAPER trades opened against real Jupiter quotes (no money,
-- no chain). One row per simulated position; managed by the ShadowTrader with
-- the scale-out plan. DB-backed so it survives restarts like scheduled_checks.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS shadow_positions (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    mint            TEXT NOT NULL,
    strategy        TEXT NOT NULL DEFAULT 'fresh_snipe',  -- which hypothesis opened it (attribution)
    opened_ts       INTEGER NOT NULL,
    usd_in          REAL NOT NULL,          -- simulated capital deployed
    tokens_bought   INTEGER NOT NULL,       -- raw token units from the buy quote
    tokens_remaining INTEGER NOT NULL,      -- raw units still held (scaled down)
    entry_impact_pct REAL,                  -- Jupiter price-impact on entry
    route_label     TEXT,                   -- first AMM in the entry route
    rungs_done      TEXT NOT NULL DEFAULT '[]',  -- json: ladder rung indices taken
    peak_ret_pct    REAL NOT NULL DEFAULT 0,
    realized_usd    REAL NOT NULL DEFAULT 0,     -- Σ proceeds from sells so far
    last_ret_pct    REAL,                    -- latest mark (for the dashboard)
    last_mark_ts    INTEGER,
    ladder_completed_ts INTEGER,                    -- unix epoch when last ladder rung triggered (moonbag timer starts here)
    state           TEXT NOT NULL DEFAULT 'open',  -- open | closed
    close_ts        INTEGER,
    close_reason    TEXT,
    FOREIGN KEY (mint) REFERENCES tokens(mint) ON DELETE CASCADE
);

-- NOTE: the unique open-position index (one per mint,strategy) is created in
-- storage.db._migrate, NOT here — it references the `strategy` column, which
-- _migrate adds to pre-existing databases AFTER this script runs.

CREATE INDEX IF NOT EXISTS idx_shadow_state
    ON shadow_positions (state, opened_ts);

-- ---------------------------------------------------------------------------
-- shadow_fills: every simulated leg of a shadow position (the buy, each
-- scale-out rung, the stop / trailing / time-cap exit). The audit trail.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS shadow_fills (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    position_id     INTEGER NOT NULL,
    ts              INTEGER NOT NULL,
    kind            TEXT NOT NULL,          -- buy | ladder | stop | trail | timecap | exit
    fraction        REAL,                   -- fraction of the ORIGINAL position
    tokens          INTEGER,                -- raw units transacted
    usd             REAL,                   -- cost (buy) or proceeds (sell)
    ret_pct         REAL,                   -- mark at the fill (sells)
    FOREIGN KEY (position_id) REFERENCES shadow_positions(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_shadow_fills_pos
    ON shadow_fills (position_id, ts);

-- ---------------------------------------------------------------------------
-- Indexes — tuned for the queries analyze.py runs.
-- ---------------------------------------------------------------------------

-- GROUP BY phase / pass-rate aggregation over phase_results.
CREATE INDEX IF NOT EXISTS idx_phase_results_phase
    ON phase_results (phase, passed);

-- Look up all phase results for a given token.
CREATE INDEX IF NOT EXISTS idx_phase_results_token
    ON phase_results (token_mint);

-- Join tokens -> price_snapshots, and filter snapshots by interval.
CREATE INDEX IF NOT EXISTS idx_snapshots_token_interval
    ON price_snapshots (token_mint, interval_label);

-- Time-ordered scans of snapshots.
CREATE INDEX IF NOT EXISTS idx_snapshots_ts
    ON price_snapshots (snapshot_ts);

-- Scheduler hot path: pull pending checks whose due_ts has arrived.
CREATE INDEX IF NOT EXISTS idx_scheduled_checks_due
    ON scheduled_checks (status, due_ts);

-- Filter / sort tokens by when they were first seen.
CREATE INDEX IF NOT EXISTS idx_tokens_first_seen
    ON tokens (first_seen_ts);
