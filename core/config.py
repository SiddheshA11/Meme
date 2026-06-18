"""Application configuration loaded from the environment.

All settings are sourced from environment variables (or a local ``.env``
file). No secrets are hardcoded — see ``.env.example`` for documentation of
every variable.
"""
from __future__ import annotations

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from trading.plan import ScaleOutPlan


class Settings(BaseSettings):
    """Strongly-typed application settings.

    Loaded once at import time via the module-level ``settings`` singleton.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # --- API credentials ---------------------------------------------------
    helius_api_key: str = Field(default="", alias="HELIUS_API_KEY")
    birdeye_api_key: str = Field(default="", alias="BIRDEYE_API_KEY")
    # Free public Solana mainnet RPC for on-chain concentration signals.
    # No API key needed. Override with SOLANA_RPC_URL for a private endpoint.
    solana_rpc_url: str = Field(
        default="https://api.mainnet-beta.solana.com", alias="SOLANA_RPC_URL"
    )
    rugcheck_base_url: str = Field(
        default="https://api.rugcheck.xyz/v1", alias="RUGCHECK_BASE_URL"
    )

    # --- Filter thresholds -------------------------------------------------
    # 65% chosen from backtest.py edge analysis: winner median top-10 was
    # ~56% (above the old 40% gate, which was cutting winners); ~75% of
    # winners sat below ~69%. 65% keeps most winners, cuts the worst dumpers.
    top10_max_pct: float = Field(default=65.0, alias="TOP10_MAX_PCT")
    min_smart_money: int = Field(default=3, alias="MIN_SMART_MONEY")
    min_liq_mcap_ratio: float = Field(default=0.10, alias="MIN_LIQ_MCAP_RATIO")
    smart_money_mc_ceiling: float = Field(
        default=100_000.0, alias="SMART_MONEY_MC_CEILING"
    )
    # Phase 1 (security): min % of LP that must be burned or locked.
    min_lp_locked_pct: float = Field(default=90.0, alias="MIN_LP_LOCKED_PCT")

    # --- Forward-check intervals (seconds) ---------------------------------
    # 1m, 5m, 15m, 30m, 1h, 2h — capped at the 2h exit timecap. We never hold past
    # 2h (the moonbag cap), so price data beyond it can't inform any entry/exit
    # decision; the old 3h/5h/10h/24h checks were ~40% of forward-tracking API
    # volume for zero decision value. The interval_labels map still carries the
    # long labels so any historical 3h-24h data renders. Re-add seconds here only
    # if a strategy starts holding longer. Override with FORWARD_CHECK_INTERVALS.
    forward_check_intervals: list[int] = Field(
        default=[60, 300, 900, 1800, 3600, 7200],
        alias="FORWARD_CHECK_INTERVALS",
    )

    # --- pump.fun real-time stream (PumpPortal WebSocket) ------------------
    pump_stream_enabled: bool = Field(default=True, alias="PUMP_STREAM_ENABLED")
    # Subscription mode:
    #   "migration" — tokens that GRADUATED the bonding curve to Raydium/pump-amm.
    #                 DEX-indexed and tradeable, so the full pipeline (RugCheck,
    #                 DexScreener, forward tracker) works. The quality firehose.
    #   "new"       — every new token creation (pre-DEX, mostly untrackable dust;
    #                 needs the market-cap pre-gate below). Experimental.
    pump_stream_mode: str = Field(default="migration", alias="PUMP_STREAM_MODE")
    # "new"-mode only: cheap pre-gate on the event's bonding-curve market cap
    # (SOL). New tokens start ~28-30 SOL; filters dust before the waterfall.
    pump_min_mcap_sol: float = Field(default=35.0, alias="PUMP_MIN_MCAP_SOL")
    # Throughput cap: max tokens/min handed to the waterfall from the stream,
    # protecting the RugCheck (~120/min) and DexScreener (250/min) budgets.
    pump_max_per_min: int = Field(default=60, alias="PUMP_MAX_PER_MIN")

    @field_validator("pump_stream_mode")
    @classmethod
    def _check_mode(cls, value: str) -> str:
        if value not in ("migration", "new"):
            raise ValueError("pump_stream_mode must be 'migration' or 'new'")
        return value

    # --- Shadow trading (PAPER — real Jupiter quotes, no wallet/money) ------
    # Default ON because it never touches a chain: it opens simulated positions
    # against live Jupiter routes so the workflow can be watched end-to-end.
    # The REAL-money arming flag is a separate Phase-2 concern, not this.
    shadow_enabled: bool = Field(default=True, alias="SHADOW_ENABLED")
    shadow_trade_usd: float = Field(default=15.0, alias="SHADOW_TRADE_USD")
    # High-throughput scalp config (2026-06-17): the PoolQuoter unblocked the
    # ~85% of candidates Jupiter couldn't route, so capacity became the ceiling.
    # 30 slots + 5s poll + 90s stagnation recycle slots fast enough to target
    # ~1 trade/min. Pool-routed marks are free DB reads (no rate limit); only
    # the Jupiter-routed minority touch the Jupiter limiter, which degrades
    # gracefully (skip-tick) under load.
    # Higher cap so 10 parallel strategies each get a workable sample (even split
    # → 9 slots each). All paper; pool-routed marks are free DB reads.
    shadow_max_positions: int = Field(default=90, alias="SHADOW_MAX_POSITIONS")
    shadow_poll_secs: float = Field(default=5.0, alias="SHADOW_POLL_SECS")
    # Parallel entry hypotheses run side by side; positions are tagged per
    # strategy for attribution and the slot budget is split evenly. Full suite:
    #   discovery  — fresh_snipe (control), migration_survivor, established_mover
    #   checkpoint — deep_liquidity, liq_mcap_sweet, age_liquidity_survivor,
    #                dip_buy_survivor, momentum_strength, volume_surge, holder_growth
    # The data picks the winner(s); see scripts/strategy_compare.py.
    shadow_strategies: list[str] = Field(
        default=[
            "fresh_snipe", "migration_survivor", "established_mover",
            "deep_liquidity", "liq_mcap_sweet", "age_liquidity_survivor",
            "dip_buy_survivor", "momentum_strength", "volume_surge", "holder_growth",
        ],
        alias="SHADOW_STRATEGIES",
    )

    @field_validator("shadow_strategies", mode="before")
    @classmethod
    def _parse_strategies(cls, value: object) -> object:
        if isinstance(value, str):
            return [p.strip() for p in value.split(",") if p.strip()]
        return value
    # Most fresh candidates have no Jupiter route at first sight (the pool isn't
    # indexed yet); retry the entry a few times before giving up so we don't lose
    # tokens that become routable ~1-2 min after migration.
    shadow_route_retries: int = Field(default=10, alias="SHADOW_ROUTE_RETRIES")
    shadow_route_retry_secs: float = Field(default=45.0, alias="SHADOW_ROUTE_RETRY_SECS")
    # Direct-venue fallback: when Jupiter has no route for a fresh token, value
    # the fill against the native AMM pool reserves (captured free from the
    # gecko discovery payload). This is what unlocks the ~85% of candidates that
    # otherwise die as "no route" before Jupiter indexes the pool. Set false to
    # revert to Jupiter-only entries.
    shadow_use_pool_quoter: bool = Field(default=True, alias="SHADOW_USE_POOL_QUOTER")
    # If a position gets no Jupiter route for this many seconds it is treated as
    # dead and closed with whatever realized proceeds are locked so far ($0 if
    # nothing was ever sold). Prevents rugged tokens from hanging open forever
    # when Jupiter permanently drops the pair. Pools that will ever index do so
    # within ~2 min of migration; 120s gives a comfortable margin and frees slots
    # fast rather than holding dead bags for 30 minutes.
    shadow_skip_max_secs: int = Field(default=120, alias="SHADOW_SKIP_MAX_SECS")
    # Last-known-good exit guard. When a position becomes unmarkable by the QUOTER
    # (e.g. Jupiter persistently 429s) we used to force-close it at realized-only,
    # i.e. a -100% total loss for an un-laddered bag — even when the token was
    # demonstrably ALIVE (the forward tracker still saw it with deep liquidity at a
    # positive price; #301 was +54% with $86k liq, booked as a loss). Before
    # booking total loss, consult the tracker's latest snapshot: if it is RECENT
    # (within max_secs) and still liquid (≥ min_liq), exit at that last-known-good
    # mark instead of fabricating a -100%. Only book total loss when the token is
    # genuinely gone (no recent snapshot, or liquidity collapsed).
    shadow_stale_mark_max_secs: int = Field(default=600, alias="SHADOW_STALE_MARK_MAX_SECS")
    shadow_stale_mark_min_liq: float = Field(default=1000.0, alias="SHADOW_STALE_MARK_MIN_LIQ")
    # Re-quote a Jupiter-routed position at most this often. At 30 positions × 5s
    # poll, marking every Jupiter position every tick 429-storms Jupiter's tight
    # free-tier limiter — which left marks failing and positions hanging open with
    # no stop/stagnation ever evaluated. Pool-routed marks are free DB reads and
    # ignore this throttle. 20s keeps stop/stagnation responsive enough while
    # cutting Jupiter call volume ~4×.
    shadow_jupiter_mark_secs: float = Field(default=20.0, alias="SHADOW_JUPITER_MARK_SECS")
    # Reject entry if the Jupiter BUY price impact exceeds this percent.
    # Historical data (61 trades): 0–3% entries were mostly flash rugs; the big
    # winners (+87%, +164%, +189%) entered at 4–30% impact. Impact measures pool
    # DEPTH, not rug risk — the honeypot check (buy+sell) is the correct rug
    # defense. 8% blocks the ~33% thin-pool noise from Jupiter while keeping
    # the 4–8% range that historically contained most winners.
    # Set SHADOW_MAX_ENTRY_IMPACT_PCT=0 to disable.
    shadow_max_entry_impact_pct: float = Field(default=8.0, alias="SHADOW_MAX_ENTRY_IMPACT_PCT")
    # Instant bid/ask spread gate. The honeypot check already fetches an immediate
    # SELL quote for what the BUY just bought; this turns that into a threshold:
    #   instant_loss_pct = (1 - sell_value / trade_usd) * 100
    # If you can buy $15 of a token but could only sell it back for, say, $9 right
    # now (a 40% round-trip tax), the pool is too thin / one-sided to trade — the
    # fingerprint of a flash-rug setup. Reject above this percent. The binary
    # honeypot check only caught sell==None (can't sell AT ALL); this catches the
    # severe-but-nonzero spread that was passing through. 0 disables.
    shadow_max_entry_spread_pct: float = Field(default=15.0, alias="SHADOW_MAX_ENTRY_SPREAD_PCT")
    # Exit plan knobs (see trading/plan.py). Ladder is "gain:frac,gain:frac".
    # ── PRINCIPAL-BACK RUNNER profile (2026-06-17) ──────────────────────────
    # Diagnosis: tokens we traded peaked +296%/+375% but we realized +10%/+25%.
    # The old "+25% rung + moonbag OFF" dumped the WHOLE position at +25% via
    # exit_remainder — capping every winner — while losses ran to -100%. That
    # asymmetry is mathematically fatal. Fix: sell HALF at +50% (recovers ~75% of
    # principal → de-risked) and let the other half RIDE as a near-free moonbag
    # with a wide trail, so the rare 2-10x explosion actually pays. This reverses
    # the earlier tradesim-driven moonbag-OFF: tradesim optimizes median/mean,
    # which is blind to the fat tail this strategy exists to catch.
    shadow_stop_pct: float = Field(default=20.0, alias="SHADOW_STOP_PCT")
    shadow_ladder: str = Field(default="50:0.5", alias="SHADOW_LADDER")
    # Wide 50% trail: a 3x runner must survive a normal 40% memecoin pullback
    # without being stopped out. A tight trail clips runners at the knees.
    shadow_trail_pct: float = Field(default=50.0, alias="SHADOW_TRAIL_PCT")
    shadow_moonbag: bool = Field(default=True, alias="SHADOW_MOONBAG")
    # 2h moonbag cap (was 1h): explosions can build past the hour; the wide trail
    # already exits a dead moonbag quickly, so a longer cap is safe.
    shadow_moonbag_max_secs: int = Field(default=7200, alias="SHADOW_MOONBAG_MAX_SECS")
    # 8min staleness dump (was 90s): 90s was murdering slow-starters — tokens that
    # later ran +296%/+375% were stagnation-dumped at +10%/+25% before they moved.
    # Only cut what's genuinely dead; give a runner room to begin its climb.
    shadow_stagnation_max_secs: int = Field(default=480, alias="SHADOW_STAGNATION_MAX_SECS")
    # Min pool age at entry: instant-rug setups crater in the first seconds, so a
    # pool that has survived this long is far less likely to flash-rug. Entry is
    # deferred (via the route-retry queue) until the token is at least this old —
    # explosions take minutes, so a ~90s delay costs little upside. 0 disables.
    shadow_min_pool_age_secs: int = Field(default=90, alias="SHADOW_MIN_POOL_AGE_SECS")
    # Minimum hold time before the hard stop can fire. The first mark arrives at
    # the poll interval (~5s); on exotic Jupiter routes (HumidiFi, GoonFi, etc.)
    # the very first sell-side quote can collapse to near-zero even on a token that
    # is genuinely pumping, triggering an instant -100% stop. Waiting 30s lets the
    # quote stabilise before cutting the position. 0 disables (stop can fire on the
    # very first mark). Set via SHADOW_MIN_HOLD_STOP_SECS.
    shadow_min_hold_stop_secs: int = Field(default=30, alias="SHADOW_MIN_HOLD_STOP_SECS")
    # Confidence Score: Tokens with a Liquidity / Market Cap ratio below this
    # threshold are rejected as "garbage tier" even if slots are open.
    shadow_min_liq_ratio_score: float = Field(default=90.0, alias="SHADOW_MIN_LIQ_RATIO_SCORE")

    # --- Paper→live realism (Tier 1) --------------------------------------
    # These make the shadow P&L a CONSERVATIVE proxy for live, so the number is a
    # benchmark you can trust when you start trading real money. Default ON.
    #
    # 1) COST MODEL — subtract real per-transaction costs + a residual slippage
    #    haircut (fees-beyond-impact, MEV/spread) from every fill. The live-reserve
    #    quoter already models mechanical price impact; this adds what it can't see.
    shadow_cost_model_enabled: bool = Field(default=True, alias="SHADOW_COST_MODEL_ENABLED")
    # Per-transaction Solana costs (SOL). base fee + priority fee to land + optional
    # Jito tip. A laddered position pays these on the entry and on each scale-out.
    shadow_base_fee_sol: float = Field(default=0.000005, alias="SHADOW_BASE_FEE_SOL")
    shadow_priority_fee_sol: float = Field(default=0.0003, alias="SHADOW_PRIORITY_FEE_SOL")
    shadow_jito_tip_sol: float = Field(default=0.0001, alias="SHADOW_JITO_TIP_SOL")
    # SOL/USD used to price those SOL-denominated fees. Fees are tiny so exact
    # precision is immaterial; refreshed from the live oracle when one is available.
    shadow_sol_price_usd: float = Field(default=71.0, alias="SHADOW_SOL_PRICE_USD")
    # Residual slippage/MEV haircut applied to EACH leg (entry + each exit), as a
    # percent of that leg's USD. 0.5% ≈ a conservative small-trade estimate; raise
    # it as trade size grows (bigger orders are more sandwichable / move the pool).
    shadow_slippage_haircut_pct: float = Field(default=0.5, alias="SHADOW_SLIPPAGE_HAIRCUT_PCT")
    # DEAD-POOL FLOOR (the phantom-profit fix). When a pool's liquidity is KNOWN and
    # below this, the position cannot actually be sold — so the mark/exit must NOT
    # use the frozen last price (that manufactured huge fake profits on rugged
    # tokens). Below this floor the mark returns None → the position books as a rug
    # via the no_route/stale path. Slippage on thin-but-alive pools above the floor
    # is still modelled by the constant-product fill. 0 disables (restores old bug).
    shadow_min_exit_liq_usd: float = Field(default=100.0, alias="SHADOW_MIN_EXIT_LIQ_USD")
    #
    # 2) LATENCY + MISS MODEL — a real snipe doesn't fill instantly at the signal
    #    price. Defer the entry by this many seconds (detection→build→land), so the
    #    fill reflects where price actually moved. If price ran up past the slippage
    #    tolerance in that window, the trade is booked as a MISS (tx would not land),
    #    which honestly models missing some of the fast movers.
    shadow_entry_latency_secs: float = Field(default=3.0, alias="SHADOW_ENTRY_LATENCY_SECS")
    # Max run-up between signal and fill before the entry is treated as a miss,
    # as a percent. Mirrors a real swap's slippage cap. 0 disables miss modelling
    # (still applies the latency re-price).
    shadow_entry_max_runup_pct: float = Field(default=15.0, alias="SHADOW_ENTRY_MAX_RUNUP_PCT")
    #
    # 3) EXECUTABILITY GATE (Tier 2) — for Jupiter-routed entries, build the real
    #    swap and simulateTransaction it against current chain state (read-only,
    #    no wallet/funds). ~22% of tokens that QUOTE fine fail to execute at our
    #    slippage (honeypots / freeze / transfer-hooks / slippage-exceeded); those
    #    are rejected instead of booked as fake paper fills. Needs a private RPC;
    #    fails OPEN (never drops a trade over our own infra hiccup).
    shadow_sim_executability_enabled: bool = Field(default=True, alias="SHADOW_SIM_EXECUTABILITY_ENABLED")
    # Read-only simulation signer — a consistently SOL-rich mainnet address. We
    # never sign/submit; simulateTransaction only evaluates against its balances.
    shadow_sim_signer_pubkey: str = Field(
        default="5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9",
        alias="SHADOW_SIM_SIGNER_PUBKEY")

    jupiter_quote_url: str = Field(
        default="https://lite-api.jup.ag/swap/v1/quote", alias="JUPITER_QUOTE_URL"
    )
    jupiter_slippage_bps: int = Field(default=100, alias="JUPITER_SLIPPAGE_BPS")
    # Jupiter API key. When set, all Jupiter calls use the keyed host (api.jup.ag)
    # with an x-api-key header and a much higher rate limit — this unsaturates the
    # keyless tier so marks, entry quotes, and the executability gate stop starving
    # each other. Empty = keyless lite-api tier (lower limit). Set via .env.
    jupiter_api_key: str = Field(default="", alias="JUPITER_API_KEY")

    # --- Storage -----------------------------------------------------------
    database_path: str = Field(default="scanner.db", alias="DATABASE_PATH")

    @field_validator("forward_check_intervals", mode="before")
    @classmethod
    def _parse_intervals(cls, value: object) -> object:
        """Accept a comma-separated string from the environment.

        ``FORWARD_CHECK_INTERVALS=60,300,3600,86400`` -> ``[60, 300, 3600, 86400]``
        """
        if isinstance(value, str):
            return [int(part) for part in value.split(",") if part.strip()]
        return value

    # Capture on-chain holder counts only at checkpoints due within this many
    # seconds (default 1h). Holder-growth velocity is informative early; the
    # 2h-24h checks add little signal but ~double Helius call volume and keep
    # hitting the API for hours on dead tokens. T0 is always captured.
    helius_holder_max_secs: int = Field(default=3600, alias="HELIUS_HOLDER_MAX_SECS")

    # Phase 5 gate: min on-chain holders at detection to qualify as a candidate.
    # Data (2026-06-15, ~4.5k tokens): winners' median holder count was ~54 vs
    # ~7 for dumpers, so a floor near 10 keeps winners while cutting dumpers.
    # RECALIBRATION KNOB: raise to tighten, set to 0 to effectively disable the
    # gate (every token with holder data passes) without touching code.
    min_onchain_holders: int = Field(default=10, alias="MIN_ONCHAIN_HOLDERS")

    # --- Budgeted on-chain enrichment (the §6 unblock) ---------------------
    # The previous RPC key blew its whole MONTHLY limit on DAY 1 because P5 ran
    # per-token (~9k tokens/day × multiple heavy getTokenLargestAccounts /
    # getMultipleAccounts calls). The fix is a daily BUDGET, spent only on P4
    # CANDIDATES, so a free tier lasts the month. The worker enriches a candidate
    # only while today's count is under this cap.
    onchain_daily_budget: int = Field(default=300, alias="ONCHAIN_DAILY_BUDGET")
    # When False (default), Phase 5 in the waterfall does NOT call the RPC — it
    # returns passed=None ("deferred") and the budgeted worker step does the one
    # enrichment per candidate. Set True ONLY to restore per-token P5 RPC calls
    # (which re-blows a free tier on day 1) — e.g. for gate-logic tests.
    onchain_enrich_in_waterfall: bool = Field(
        default=False, alias="ONCHAIN_ENRICH_IN_WATERFALL"
    )

    # --- Candidate definition (SINGLE SOURCE OF TRUTH) ---------------------
    # A token is a tradeable CANDIDATE iff it AFFIRMATIVELY passed EVERY gate
    # phase listed here. As of 2026-06-16, validate.py (realized, slippage,
    # out-of-sample) shows ONLY P4 (liquidity) has edge; P2 (holders) and P5
    # (on-chain holders) showed none — P5 negative — and stacking all three
    # shrank the cohort ~54x (1409 → 26) while collapsing test edge to
    # ~breakeven. So candidates = P4 only. P2/P5 STILL run and record their
    # verdicts (we track everything), so this is fully reversible: re-add 2
    # and/or 5 here to restore them as gates — no other code change needed.
    candidate_gates: list[int] = Field(default=[4], alias="CANDIDATE_GATES")

    @field_validator("candidate_gates", mode="before")
    @classmethod
    def _parse_gates(cls, value: object) -> object:
        """Accept a comma-separated string (e.g. ``CANDIDATE_GATES=2,4,5``)."""
        if isinstance(value, str):
            return [int(part) for part in value.split(",") if part.strip()]
        return value

    @property
    def helius_enabled(self) -> bool:
        """Whether on-chain enrichment (holder concentration + the future
        wallet-intelligence module) can actually collect.

        It needs an RPC that doesn't 429 on getTokenLargestAccounts /
        getMultipleAccounts — the free PUBLIC mainnet endpoint DOES throttle
        those hard, and Solscan's public holder API is dead. So this auto-enables
        ONLY when a private RPC is configured (SOLANA_RPC_URL set to anything
        other than the public default); otherwise it stays off rather than
        hammer the public endpoint with doomed calls.

        To light up on-chain data collection: point SOLANA_RPC_URL at a free
        Helius / QuickNode / Triton key (their free tiers handle these methods).
        """
        url = self.solana_rpc_url.strip().rstrip("/")
        return bool(url) and url != "https://api.mainnet-beta.solana.com"

    @property
    def helius_rpc_url(self) -> str:
        """Retained for backwards compatibility — no longer used by ingest/helius.py."""
        return f"https://mainnet.helius-rpc.com/?api-key={self.helius_api_key.strip()}"

    @property
    def interval_labels(self) -> dict[int, str]:
        """Human-readable label for each configured interval."""
        labels = {
            60: "1m", 300: "5m", 900: "15m", 1800: "30m", 3600: "1h",
            7200: "2h", 10800: "3h", 18000: "5h", 36000: "10h", 86400: "24h",
        }
        return {sec: labels.get(sec, f"{sec}s") for sec in self.forward_check_intervals}

    @property
    def shadow_plan(self) -> ScaleOutPlan:
        """Build the live scale-out plan from the configured knobs."""
        ladder: list[tuple[float, float]] = []
        for part in self.shadow_ladder.split(","):
            part = part.strip()
            if not part:
                continue
            gain, frac = part.split(":")
            ladder.append((float(gain), float(frac)))
        return ScaleOutPlan(
            stop_loss_pct=self.shadow_stop_pct,
            ladder=sorted(ladder),
            moonbag=self.shadow_moonbag,
            moonbag_trail_pct=self.shadow_trail_pct,
            moonbag_max_secs=self.shadow_moonbag_max_secs,
            stagnation_max_secs=self.shadow_stagnation_max_secs,
        )


# Module-level singleton — import this everywhere.
settings = Settings()

# NOTE: candidate membership (settings.candidate_gates) is resolved via
# storage.db.candidate_mints() — a flat scan + in-memory join, NOT a SQL
# WHERE-fragment of per-token correlated subqueries. That pattern was tried
# here and proven pathologically slow (5+ min for a single COUNT on ~20k
# tokens) once candidate_gates loosened to P4-only and the matching cohort
# grew from a couple dozen rows to thousands. Use storage.db.candidate_mints.
