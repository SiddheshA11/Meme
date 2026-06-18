"""Shadow trader — paper positions managed against real Jupiter quotes.

This is Phase 1 of going live: the full trade lifecycle (enter on a P4 signal →
mark-to-market → scale out → stop / trail / time-cap exit) running on the live
feed with real routes and real price impact, but NEVER submitting a transaction.
No wallet, no key, no money. It proves the workflow end-to-end and measures the
gap between the offline simulator and what a real fill would look like.

Entry cohort = the canonical CANDIDATE definition (``cfg.candidate_gates``,
currently P4-only — validate.py showed P4 liquidity is the only gate with
out-of-sample edge). Reading the shared config keeps shadow entries identical to
what the rest of the system calls a candidate; no separate gate logic to drift.

Honesty about the fill model:
  * Entry uses a real Jupiter BUY quote — how many tokens $X actually buys.
  * Each management tick takes ONE real SELL quote for the tokens still held
    (the mark). Partial scale-out proceeds are derived from that mark's
    value-per-token — a partial sale is smaller than the mark trade, so its
    real impact would be *lower*, making this estimate mildly conservative.
  * No route right now ⇒ we SKIP the tick (never fabricate a fill or a death),
    same discipline as the market resolver's MarketUnavailable handling.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Optional

from core.http import APIError, HTTPClient
from storage import db
from ingest.poolstate import PoolStateReader
from trading.costs import TradeCostModel
from trading.jupiter import JupiterQuoter
from trading.jupsim import JupiterSimulator
from trading.plan import ScaleOutPlan, evaluate_exit, ladder_fraction
from trading.poolquote import PoolQuoter
from trading.router import RouterQuoter, is_pool_route
from trading.strategies import Strategy, build_strategies

logger = logging.getLogger(__name__)


def _now() -> int:
    return int(time.time())


def _short(mint: str) -> str:
    return f"{mint[:6]}…{mint[-4:]}"


class ShadowTrader:
    """Opens and manages PAPER positions on real Jupiter quotes."""

    def __init__(
        self,
        http: HTTPClient,
        cfg: Any,
        db_path: Optional[str] = None,
        quoter: Optional[JupiterQuoter] = None,
        plan: Optional[ScaleOutPlan] = None,
        poll_secs: Optional[float] = None,
    ) -> None:
        self._cfg = cfg
        self._db_path = db_path
        self._enabled = bool(getattr(cfg, "shadow_enabled", False))
        self._trade_usd = float(getattr(cfg, "shadow_trade_usd", 10.0))
        self._max_positions = int(getattr(cfg, "shadow_max_positions", 10))
        self._poll = float(poll_secs if poll_secs is not None
                           else getattr(cfg, "shadow_poll_secs", 20.0))
        self._plan = plan if plan is not None else getattr(cfg, "shadow_plan", None)
        self._gates = list(getattr(cfg, "candidate_gates", [4]))
        self._route_retries = int(getattr(cfg, "shadow_route_retries", 3))
        self._route_retry_secs = float(getattr(cfg, "shadow_route_retry_secs", 45.0))
        # Reject entries whose Jupiter buy price impact exceeds this threshold.
        # High impact ≈ thin/manipulated pool — the fingerprint of bundler/sniper
        # dump setups that flash-rug before the stop-loss poll can react.
        # Set to 0 to disable the gate.
        self._max_entry_impact = float(getattr(cfg, "shadow_max_entry_impact_pct", 3.0))
        # Reject entries whose instant round-trip (buy then immediately sell) loses
        # more than this percent — a severe one-sided spread is the flash-rug
        # fingerprint the binary honeypot check (sell==None) misses. 0 disables.
        self._max_entry_spread = float(getattr(cfg, "shadow_max_entry_spread_pct", 0.0))
        # Close a position as dead if we get no Jupiter route for this long.
        # Rugged tokens often become permanently unroutable; without this guard
        # they stay open forever and appear at cost in the P&L summary.
        self._skip_max_secs = int(getattr(cfg, "shadow_skip_max_secs", 1200))
        # Last-known-good exit guard: before booking an unmarkable position as a
        # total loss, accept a forward-tracker snapshot as the mark if it is this
        # fresh and this liquid (else the token is treated as genuinely dead).
        self._stale_mark_max_secs = int(getattr(cfg, "shadow_stale_mark_max_secs", 600))
        self._stale_mark_min_liq = float(getattr(cfg, "shadow_stale_mark_min_liq", 1000.0))
        # Defer entry until the pool is at least this old — instant-rug setups
        # die in the first seconds, so surviving past this age filters many of
        # them. Measured from the token's first_seen_ts (discovery ≈ pool birth
        # for new-pool sightings). 0 disables.
        self._min_pool_age = int(getattr(cfg, "shadow_min_pool_age_secs", 0))
        # Minimum seconds a position must be held before the hard stop can fire.
        # Prevents a bad first-mark on exotic DEX routes (quote collapses briefly
        # after entry) from triggering an immediate -100% stop on a live token.
        self._min_hold_stop_secs = int(getattr(cfg, "shadow_min_hold_stop_secs", 30))
        # Paper→live realism (Tier 1): cost model + entry latency/miss model.
        self._cost = TradeCostModel.from_cfg(cfg)
        # Defer entry by this long to model detection→build→land; 0 = enter
        # immediately (tests). If price runs up past _entry_max_runup in the window
        # the entry is booked as a miss (a real swap would exceed slippage & fail).
        self._entry_latency = float(getattr(cfg, "shadow_entry_latency_secs", 0.0))
        self._entry_max_runup = float(getattr(cfg, "shadow_entry_max_runup_pct", 0.0))
        # Re-quote a Jupiter-routed position at most this often (pool marks are
        # free DB reads and ignore this). Caps Jupiter call volume so the tight
        # free-tier limiter doesn't 429-storm and starve marks.
        self._jup_mark_secs = float(getattr(cfg, "shadow_jupiter_mark_secs", 20.0))
        # In-memory queue of candidates awaiting a Jupiter route (mint -> state).
        # Deliberately not durable: a missed retry across a restart is a skipped
        # opportunity, not corrupted data, and fresh pools route within minutes.
        self._pending: dict[str, dict] = {}
        # Live-reserve reader (shared): prices pool fills off CURRENT chain state,
        # and gives the latency/miss model a live entry price. Inert (returns None →
        # snapshot fallback) unless a private SOLANA_RPC_URL is configured.
        self._state_reader: Optional[PoolStateReader] = None
        self._sim: Optional[JupiterSimulator] = None
        if quoter is not None:
            self._quoter = quoter
        else:
            jup_key = getattr(cfg, "jupiter_api_key", "").strip() if getattr(cfg, "jupiter_api_key", "") else ""
            jup = JupiterQuoter(
                http,
                base_url=getattr(cfg, "jupiter_quote_url", "https://lite-api.jup.ag/swap/v1/quote"),
                slippage_bps=int(getattr(cfg, "jupiter_slippage_bps", 100)),
                api_key=jup_key,
            )
            if jup_key:
                logger.info("Jupiter API key: ON (keyed api.jup.ag, raised rate limit)")
            self._state_reader = PoolStateReader(http, getattr(cfg, "solana_rpc_url", ""),
                                                 api_key=jup_key)
            if self._state_reader.enabled:
                logger.info("Shadow pool pricing: LIVE reserves via RPC (%s…)",
                            self._state_reader._rpc_url.split("/v2/")[0])
            # Tier 2 executability gate for Jupiter-routed entries.
            self._sim = JupiterSimulator(
                http, getattr(cfg, "solana_rpc_url", ""),
                signer_pubkey=getattr(cfg, "shadow_sim_signer_pubkey", ""),
                slippage_bps=int(getattr(cfg, "jupiter_slippage_bps", 100)),
                sol_price_fn=self._state_reader.sol_price_usd,
                api_key=jup_key,
                enabled=bool(getattr(cfg, "shadow_sim_executability_enabled", True)),
            )
            if self._sim.enabled:
                logger.info("Shadow executability gate: ON (Jupiter entries simulated)")
            # Default production quoter: Jupiter first, native-pool fallback for
            # the ~85% of fresh tokens Jupiter hasn't indexed yet. Disable with
            # SHADOW_USE_POOL_QUOTER=false to revert to Jupiter-only.
            if bool(getattr(cfg, "shadow_use_pool_quoter", True)):
                self._quoter = RouterQuoter(
                    jup, PoolQuoter(
                        db_path=db_path, state_reader=self._state_reader,
                        min_sell_liq_usd=float(getattr(cfg, "shadow_min_exit_liq_usd", 100.0)),
                    ))
            else:
                self._quoter = jup
        # Only a RouterQuoter knows how to dispatch a sell by the position's
        # venue; bare/stub quoters keep the original 2-arg sell signature.
        self._router_aware = isinstance(self._quoter, RouterQuoter)
        # Parallel entry hypotheses. Each tags the positions it opens for
        # attribution; slots are split evenly across them (see build_strategies).
        self._strategies_list = build_strategies(cfg)
        if plan is not None:
            # Explicit test-injected plan overrides every strategy so tests control
            # exit behaviour precisely (no per-strategy variation in unit tests).
            for s in self._strategies_list:
                s.plan = plan
        self._strategies = {s.name: s for s in self._strategies_list}
        self._discovery = [s for s in self._strategies_list if s.kind == "discovery"]
        self._checkpoint = [s for s in self._strategies_list if s.kind == "checkpoint"]

    @property
    def enabled(self) -> bool:
        return self._enabled

    # ------------------------------------------------------------------
    # Entry — called by the waterfall worker once a token is judged
    # ------------------------------------------------------------------

    async def consider_entry(
        self, mint: str, results: list[Any], hint_liquidity: Optional[float] = None,
        source: Optional[str] = None,
    ) -> Optional[int]:
        """Evaluate every discovery-time strategy against this token.

        Each eligible strategy independently attempts an entry (tagged with its
        name for attribution). Returns the first opened position id, or None.
        """
        if not self._enabled:
            return None
        ctx = {"results": results, "source": source}
        eligible = [s for s in self._discovery if s.eligible(ctx)]
        if not eligible:
            return None
        # Baseline for the counterfactual signal log (T0 reading).
        t0 = await db.t0_snapshot(mint, db_path=self._db_path)
        ep = t0.get("price_usd") if t0 else None
        liq = (t0.get("liquidity_usd") if t0 else None) or hint_liquidity
        mc = t0.get("mcap_usd") if t0 else None
        first_pid: Optional[int] = None
        for strat in eligible:
            await self._log_signal(mint, strat.name, "discovery", "T0", ep, liq, mc)
            pid = await self._begin_entry(mint, hint_liquidity, strat, signal_price=ep)
            if pid and first_pid is None:
                first_pid = pid
        return first_pid

    async def _log_signal(self, mint, strategy, kind, interval, price, liq, mcap) -> None:
        """Record a strategy's eligibility (slot-independent) — never breaks trading."""
        try:
            await db.record_strategy_signal(mint, strategy, kind, interval, price,
                                            liq, mcap, db_path=self._db_path)
        except Exception as exc:  # noqa: BLE001
            logger.debug("signal log failed %s [%s]: %s", _short(mint), strategy, exc)

    async def _begin_entry(
        self, mint: str, hint: Optional[float], strat: Strategy, signal_price: Optional[float]
    ) -> Optional[int]:
        """Start an entry. With latency configured, defer it by ``_entry_latency``
        (modelling detection→build→land) so the fill prices off where the market
        moved; the deferred attempt also miss-checks the run-up. With latency 0
        (tests) the entry is attempted immediately, exactly as before."""
        if self._entry_latency <= 0:
            return await self._attempt_entry(mint, hint, attempt=0, strategy=strat,
                                             signal_price=signal_price)
        key = (mint, strat.name)
        if key in self._pending:
            return None
        self._pending[key] = {
            "next_ts": _now() + self._entry_latency,
            "attempt": 0, "hint": hint, "strategy": strat.name,
            "signal_price": signal_price,
        }
        return None

    async def _entry_price(self, mint: str, route_label: Optional[str]) -> Optional[float]:
        """Best available CURRENT USD price for the miss check: live chain price for
        pool tokens (via the reader), else the freshest forward snapshot."""
        if self._state_reader is not None and self._state_reader.enabled:
            pool = await db.get_pool(mint, db_path=self._db_path)
            if pool and pool.get("pool_address"):
                live = await self._state_reader.reserves(
                    pool["pool_address"], mint, dex=pool.get("dex"))
                if live is not None:
                    return live.price_usd
        res = await db.latest_price_liq(mint, db_path=self._db_path)
        return res[0] if res else None

    async def evaluate_checkpoint(
        self, mint: str, interval_label: str, market: dict, holders: Optional[int]
    ) -> None:
        """Evaluate checkpoint-time strategies after a forward snapshot.

        Called by the forward tracker with the just-written market reading. Most
        snapshots are at intervals no checkpoint strategy fires on, so we bail
        cheaply before touching the DB; only when a strategy is interested do we
        assemble the richer context and consider entry.
        """
        if not self._enabled or not self._checkpoint:
            return
        interested = [s for s in self._checkpoint if interval_label in s.intervals]
        if not interested:
            return
        hist = await db.checkpoint_history(mint, db_path=self._db_path)
        price = market.get("price_usd")
        t0 = hist["t0_price"]
        peak = hist["peak_price"]
        ctx = {
            "interval": interval_label,
            "source": hist["source"],
            "price": price,
            "liquidity": market.get("liquidity_usd"),
            "mcap": market.get("mcap_usd"),
            "buys": market.get("buys"),
            "sells": market.get("sells"),
            "volume_usd": market.get("volume_usd"),
            "holders": holders,
            "prev_holders": hist["prev_holders"],
            "t0_price": t0,
            "peak_price": peak,
            "age_secs": (_now() - hist["first_seen_ts"]) if hist["first_seen_ts"] else None,
            "ret_pct": ((price / t0 - 1) * 100.0) if (price and t0) else None,
            "from_peak_pct": ((price / peak - 1) * 100.0) if (price and peak) else None,
        }
        for strat in interested:
            try:
                if strat.eligible(ctx):
                    await self._log_signal(mint, strat.name, "checkpoint", interval_label,
                                           ctx["price"], ctx["liquidity"], ctx["mcap"])
                    await self._begin_entry(mint, market.get("liquidity_usd"),
                                            strat, signal_price=price)
            except Exception as exc:  # noqa: BLE001 — a strategy bug must not stall tracking
                logger.error("checkpoint strategy %s error on %s: %s",
                             strat.name, _short(mint), exc)

    async def _attempt_entry(
        self, mint: str, hint_liquidity: Optional[float], attempt: int, strategy: Strategy,
        signal_price: Optional[float] = None,
    ) -> Optional[int]:
        """One entry attempt for ONE strategy; queues a retry on no route."""
        key = (mint, strategy.name)
        if await db.has_open_shadow_position(mint, strategy.name, db_path=self._db_path):
            self._pending.pop(key, None)
            return None
        counts = await db.count_open_by_strategy(db_path=self._db_path)
        if counts.get(strategy.name, 0) >= strategy.max_positions:
            # This strategy is at its slot budget → skip cleanly. Closes happen
            # only in the management loop (one writer per position). Slots free as
            # the loop hits stop / stagnation / scale-out exits.
            logger.info("SHADOW skip %s [%s]: at budget (%d slots)",
                        _short(mint), strategy.name, strategy.max_positions)
            self._pending.pop(key, None)
            return None

        # Min pool age: defer entry on too-fresh pools (instant-rug filter).
        if self._min_pool_age > 0:
            tok = await db.get_token(mint, db_path=self._db_path)
            if tok is not None:
                age = _now() - int(tok["first_seen_ts"])
                if age < self._min_pool_age:
                    logger.debug("SHADOW defer %s [%s]: pool age %ds < %ds",
                                 _short(mint), strategy.name, age, self._min_pool_age)
                    self._queue_route_retry(mint, hint_liquidity, attempt, strategy,
                                            signal_price=signal_price)
                    return None

        quote = await self._quoter.buy(mint, self._trade_usd)
        if quote is None:
            self._queue_route_retry(mint, hint_liquidity, attempt, strategy,
                                    signal_price=signal_price)
            return None

        # Latency miss model: on the initial (latency-delayed) attempt, if price ran
        # up past the slippage tolerance during the detection→land window, a real
        # swap would exceed its slippage cap and fail to land — book it as a miss.
        # Only on attempt 0 (route retries are a separate "couldn't route" path).
        if (attempt == 0 and signal_price and signal_price > 0
                and self._entry_max_runup > 0):
            now_price = await self._entry_price(mint, quote.route_label)
            if now_price and now_price > 0:
                runup = (now_price / signal_price - 1.0) * 100.0
                if runup > self._entry_max_runup:
                    logger.info(
                        "SHADOW MISS %s [%s]: +%.1f%% run-up in latency window "
                        "> %.1f%% cap — tx would not land",
                        _short(mint), strategy.name, runup, self._entry_max_runup,
                    )
                    self._pending.pop(key, None)
                    return None

        if self._max_entry_impact > 0 and quote.price_impact_pct > self._max_entry_impact:
            logger.info(
                "SHADOW skip %s [%s]: entry impact %.2f%% > max %.2f%%",
                _short(mint), strategy.name, quote.price_impact_pct, self._max_entry_impact,
            )
            self._pending.pop(key, None)
            return None

        # HONEYPOT DEFENSE: Ensure we can instantly sell what we just bought.
        # Sell must route to the venue that just filled the buy (quote.route_label)
        # so the raw-unit scale matches — a pool buy can't be sold via Jupiter.
        try:
            sell_value = await self._sell_value(mint, quote.out_amount, quote.route_label)
        except APIError as exc:
            logger.debug("SHADOW honeypot check transient error %s: %s", _short(mint), exc)
            self._queue_route_retry(mint, hint_liquidity, attempt, strategy,
                                    signal_price=signal_price)
            return None

        if sell_value is None:
            logger.info("SHADOW skip %s [%s]: honeypot/rug detected (buy ok, sell failed)",
                        _short(mint), strategy.name)
            self._pending.pop(key, None)
            return None

        # Instant bid/ask spread gate: reject a severe one-sided round-trip (buy
        # $X, can only sell back for far less right now) — the flash-rug setup the
        # binary honeypot check above lets through. Counterfactual is recoverable:
        # every rejected mint is still forward-tracked, so we can later verify it
        # rugs more than entries (and loosen/drop the gate if it clips winners).
        if self._max_entry_spread > 0:
            instant_loss_pct = (1.0 - sell_value / self._trade_usd) * 100.0
            if instant_loss_pct > self._max_entry_spread:
                logger.info(
                    "SHADOW SPREAD-REJECT %s [%s]: instant round-trip loss %.1f%% "
                    "> max %.1f%% (buy $%.2f → sell $%.2f)",
                    _short(mint), strategy.name, instant_loss_pct,
                    self._max_entry_spread, self._trade_usd, sell_value,
                )
                self._pending.pop(key, None)
                return None

        # EXECUTABILITY GATE (Tier 2): Jupiter-routed tokens can quote fine yet
        # fail to actually execute (freeze/transfer-hook/slippage). Simulate the
        # real swap; only reject on a definite False (fail-open on None so our own
        # infra hiccup never drops a trade). Pool routes are quoted from reserves
        # directly and aren't Jupiter-simulatable, so they skip this.
        if (self._sim is not None and self._sim.enabled
                and not is_pool_route(quote.route_label)):
            ok = await self._sim.executable(mint, self._trade_usd)
            if ok is False:
                logger.info("SHADOW skip %s [%s]: not executable in sim (quotes ok, "
                            "swap fails) via %s", _short(mint), strategy.name, quote.route_label)
                self._pending.pop(key, None)
                return None

        # Capture entry-time market snapshot for later analysis (liq, mcap, flow).
        # Best-effort: missing data is NULL, never blocks the trade.
        t0 = await db.t0_snapshot(mint, db_path=self._db_path) or {}
        tok = await db.get_token(mint, db_path=self._db_path)
        entry_age = (_now() - int(tok["first_seen_ts"])) if tok else None
        entry_source = tok.get("source") if tok else None
        # Charge the entry cost (fee + tip + entry-side slippage haircut) up front
        # by seeding realized_usd negative; it flows straight into PnL.
        entry_cost = self._cost.entry_cost_usd(self._trade_usd)
        pid = await db.open_shadow_position(
            mint=mint, usd_in=self._trade_usd, tokens_bought=quote.out_amount,
            entry_impact_pct=quote.price_impact_pct, route_label=quote.route_label,
            strategy=strategy.name,
            entry_liq_usd=t0.get("liquidity_usd"),
            entry_mcap_usd=t0.get("mcap_usd"),
            entry_buys=t0.get("buys"),
            entry_sells=t0.get("sells"),
            entry_token_age_secs=entry_age,
            entry_source=entry_source,
            initial_realized_usd=-entry_cost,
            db_path=self._db_path,
        )
        self._pending.pop(key, None)
        if pid == 0:
            return None  # raced — already open for this (mint, strategy)
        await db.record_shadow_fill(pid, "buy", 1.0, quote.out_amount,
                                    self._trade_usd, 0.0, db_path=self._db_path)
        logger.info("SHADOW ENTER %s [%s]  $%.0f → %d units  via %s  (impact %.2f%%)%s",
                    _short(mint), strategy.name, self._trade_usd, quote.out_amount,
                    quote.route_label or "?", quote.price_impact_pct,
                    f"  (after {attempt} route retries)" if attempt else "")
        return pid

    def _queue_route_retry(
        self, mint: str, hint_liquidity: Optional[float], attempt: int, strategy: Strategy,
        signal_price: Optional[float] = None,
    ) -> None:
        """Schedule another routability attempt for this (mint, strategy)."""
        key = (mint, strategy.name)
        if attempt >= self._route_retries:
            self._pending.pop(key, None)
            logger.info("SHADOW give up %s [%s]: still no route after %d tries",
                        _short(mint), strategy.name, attempt + 1)
            return
        if len(self._pending) > 1000 and key not in self._pending:
            return  # bound the queue defensively
        # Preserve the signal price across retries (carried from the prior pending
        # entry when not passed explicitly), so attribution stays intact.
        prior = self._pending.get(key, {})
        self._pending[key] = {
            "next_ts": _now() + self._route_retry_secs,
            "attempt": attempt + 1,
            "hint": hint_liquidity,
            "strategy": strategy.name,
            "signal_price": signal_price if signal_price is not None else prior.get("signal_price"),
        }

    async def _process_pending_entries(self) -> None:
        """Retry queued candidates whose backoff has elapsed."""
        now = _now()
        due = [(k, d) for k, d in list(self._pending.items()) if d["next_ts"] <= now]
        for key, d in due:
            self._pending.pop(key, None)  # _attempt_entry re-queues if still no route
            strat = self._strategies.get(d["strategy"])
            if strat is not None:
                await self._attempt_entry(key[0], d["hint"], d["attempt"], strat,
                                          signal_price=d.get("signal_price"))

    # ------------------------------------------------------------------
    # Management loop
    # ------------------------------------------------------------------

    async def run(self, stop: asyncio.Event) -> None:
        """Mark + manage every open position until ``stop`` is set."""
        if not self._enabled:
            logger.info("Shadow trader disabled (set SHADOW_ENABLED=true to run)")
            return
        logger.info(
            "Shadow trader started  trade=$%.0f  poll=%.0fs  strategies: %s",
            self._trade_usd, self._poll,
            ", ".join(f"{s.name}({s.max_positions} slots, {s.kind})"
                      for s in self._strategies_list),
        )
        while not stop.is_set():
            try:
                await self._process_pending_entries()
                open_positions = await db.open_shadow_positions(db_path=self._db_path)
                
                if open_positions:
                    sem = asyncio.Semaphore(10)
                    
                    async def _bounded_manage(pos: dict) -> None:
                        async with sem:
                            try:
                                await self._manage(pos)
                            except Exception as exc:
                                logger.error("Error managing shadow position for %s: %s", _short(pos["mint"]), exc)
                                
                    await asyncio.gather(*[_bounded_manage(pos) for pos in open_positions])
                    
            except Exception as exc:  # noqa: BLE001 — never let the loop die
                logger.error("Shadow loop error: %s", exc)
            try:
                await asyncio.wait_for(stop.wait(), timeout=self._poll)
            except asyncio.TimeoutError:
                pass
        logger.info("Shadow trader stopped")

    async def _sell_value(
        self, mint: str, token_amount_raw: int, route_label: Optional[str]
    ) -> Optional[float]:
        """Mark a holding, routing the sell to the venue that opened it.

        Threads ``route_label`` only to a router-aware quoter so the venue stays
        consistent across a position's life (Jupiter and pool speak different
        raw-unit scales). Bare/stub quoters keep the plain 2-arg call.
        """
        if self._router_aware:
            return await self._quoter.sell_value_usd(
                mint, token_amount_raw, route_label=route_label
            )
        return await self._quoter.sell_value_usd(mint, token_amount_raw)

    async def _last_known_good_value(
        self, pos: dict, remaining: int
    ) -> Optional[tuple[float, float]]:
        """Value an unquotable position from the forward tracker, or None if dead.

        Returns (usd_value_of_remaining, mark_ret_pct) when the tracker holds a
        RECENT, still-LIQUID snapshot — meaning the token is alive and the quoter
        just couldn't price it (typically a Jupiter rate-limit). Values the bag by
        USD-price ratio (price_now / price_at_entry), which is venue-agnostic and
        sidesteps the pool-vs-Jupiter raw-unit mismatch. Returns None when there
        is no fresh/liquid snapshot — i.e. the token is genuinely gone (real rug),
        so the caller books it as a total loss.
        """
        mint = pos["mint"]
        latest = await db.latest_alive_mark(mint, db_path=self._db_path)
        if latest is None:
            return None
        price_now, liq_now, snap_ts = latest
        if (_now() - snap_ts) > self._stale_mark_max_secs:
            return None  # stale snapshot — can't claim the token is still alive
        if not liq_now or liq_now < self._stale_mark_min_liq:
            return None  # liquidity collapsed — treat as a real rug
        price_entry = await db.price_near_ts(mint, pos["opened_ts"], db_path=self._db_path)
        if not price_entry or price_entry <= 0:
            return None
        cost_basis = pos["usd_in"] * remaining / pos["tokens_bought"]
        value_now = cost_basis * (price_now / price_entry)
        mark_ret = (value_now / cost_basis - 1) * 100.0 if cost_basis > 0 else 0.0
        return value_now, mark_ret

    async def _manage(self, pos: dict) -> None:
        """One mark-to-market + scale-out/exit pass over a single position."""
        mint = pos["mint"]
        remaining = int(pos["tokens_remaining"])
        if remaining <= 0:
            await db.close_shadow_position(pos["id"], pos["close_reason"] or "flat",
                                           pos["realized_usd"], pos["last_ret_pct"],
                                           db_path=self._db_path)
            return

        route = pos["route_label"]
        secs_no_mark = _now() - (pos["last_mark_ts"] or pos["opened_ts"])

        # Throttle Jupiter marks. They hit Jupiter's tight free-tier limiter, and
        # at 30 positions × 5s poll that 429-storms — which (before this) left
        # every mark raising APIError and the position hanging open forever with
        # no stop/stagnation ever evaluated. Pool marks are free DB reads, so they
        # always run; Jupiter positions re-quote at most every _jup_mark_secs.
        if (not is_pool_route(route) and pos["last_mark_ts"]
                and secs_no_mark < self._jup_mark_secs):
            return

        try:
            value_now: Optional[float] = await self._sell_value(mint, remaining, route)
        except APIError as exc:
            # Transient (429/5xx). Never fabricate a fill — but DON'T just skip
            # forever either: fall through to the staleness check so a position we
            # genuinely cannot mark gets closed instead of hanging unmanaged.
            logger.debug("SHADOW mark transient error %s: %s", _short(mint), exc)
            value_now = None

        if value_now is None:
            # Couldn't mark (no route, or persistent transient error). Skip the
            # tick while recent; once unmarkable past the cap, close it so NO
            # position ever hangs open with its exits unevaluated.
            if secs_no_mark >= self._skip_max_secs:
                # Quoter can't mark it — but is it actually DEAD, or just unquotable
                # (e.g. Jupiter 429ing) while the forward tracker still sees it
                # alive? Booking a live, liquid token at -100% manufactures losses.
                lkg = await self._last_known_good_value(pos, remaining)
                if lkg is not None:
                    value_now, mark_ret = lkg
                    realized = pos["realized_usd"] + value_now
                    await db.record_shadow_fill(
                        pos["id"], "stale_exit", remaining / pos["tokens_bought"],
                        remaining, value_now, mark_ret, db_path=self._db_path,
                    )
                    await db.close_shadow_position(
                        pos["id"], "stale_exit", realized, mark_ret,
                        db_path=self._db_path,
                    )
                    logger.info(
                        "SHADOW STALE-EXIT %s  unquotable %ds but alive per tracker "
                        "→ marked @ %+.1f%%  realized=$%.2f  pnl=$%+.2f",
                        _short(mint), secs_no_mark, mark_ret, realized,
                        realized - pos["usd_in"],
                    )
                    return
                await db.record_shadow_fill(
                    pos["id"], "no_route", 1.0, remaining, 0.0, None,
                    db_path=self._db_path,
                )
                await db.close_shadow_position(
                    pos["id"], "no_route", pos["realized_usd"], pos["last_ret_pct"],
                    db_path=self._db_path,
                )
                logger.info(
                    "SHADOW DEAD %s  unmarkable for %ds → closed  locked=$%.2f",
                    _short(mint), secs_no_mark, pos["realized_usd"],
                )
            else:
                logger.debug("SHADOW mark skip %s: unmarkable (%ds)", _short(mint), secs_no_mark)
            return

        cost_basis = pos["usd_in"] * remaining / pos["tokens_bought"]
        ret = (value_now / cost_basis - 1) * 100.0 if cost_basis > 0 else 0.0
        value_per_token = value_now / remaining
        peak = max(pos["peak_ret_pct"], ret)
        rungs_done = set(json.loads(pos["rungs_done"] or "[]"))

        # Moonbag timer runs from when the ladder completed, not from position
        # open. Before ladder completion pass 0 so the timecap never fires early.
        ladder_completed_ts: Optional[int] = pos.get("ladder_completed_ts")
        moonbag_secs = _now() - ladder_completed_ts if ladder_completed_ts else 0

        # Exit per the position's OWN strategy plan (strategies may differ).
        strat = self._strategies.get(pos["strategy"])
        plan = strat.plan if strat is not None else self._plan

        held_secs = _now() - pos["opened_ts"]
        # During the first min_hold_stop_secs, suppress the hard stop: if the
        # mark would trigger it, skip this tick entirely and try again next poll.
        # This prevents a collapsed first-mark quote on exotic Jupiter routes
        # (HumidiFi, GoonFi, etc.) from immediately stopping a live position.
        strat_plan = plan  # already the strategy-specific plan (may differ from self._plan)
        if (self._min_hold_stop_secs > 0
                and held_secs < self._min_hold_stop_secs
                and ret <= -strat_plan.stop_loss_pct):
            logger.debug(
                "SHADOW stop suppressed %s [%s]: held=%ds < min=%ds  ret=%.1f%%",
                _short(mint), pos["strategy"], held_secs, self._min_hold_stop_secs, ret,
            )
            return
        new_rungs, terminal = evaluate_exit(plan, ret, peak, held_secs, moonbag_secs, rungs_done)
        realized = pos["realized_usd"]

        for i in new_rungs:
            frac = ladder_fraction(plan, i)
            tokens_sell = min(remaining, int(round(frac * pos["tokens_bought"])))
            rungs_done.add(i)
            if tokens_sell <= 0:
                continue
            gross = tokens_sell * value_per_token
            proceeds = gross - self._cost.exit_cost_usd(gross)   # fee + exit haircut
            realized += proceeds
            remaining -= tokens_sell
            await db.record_shadow_fill(pos["id"], "ladder", frac, tokens_sell,
                                        proceeds, ret, db_path=self._db_path)
            logger.info("SHADOW SCALE %s  sold %.0f%% @ %+.1f%% → $%.2f",
                        _short(mint), frac * 100, ret, proceeds)

        if terminal and remaining > 0:
            gross = remaining * value_per_token
            proceeds = gross - self._cost.exit_cost_usd(gross)
            realized += proceeds
            await db.record_shadow_fill(pos["id"], terminal, remaining / pos["tokens_bought"],
                                        remaining, proceeds, ret, db_path=self._db_path)
            remaining = 0

        # Record when the ladder first completed (COALESCE in the DB ensures
        # this timestamp is written exactly once and never overwritten).
        if ladder_completed_ts is None and len(rungs_done) >= len(plan.ladder):
            ladder_completed_ts = _now()

        if remaining <= 0:
            reason = terminal or "flat"
            await db.close_shadow_position(pos["id"], reason, realized, ret,
                                           db_path=self._db_path)
            logger.info("SHADOW CLOSE %s  reason=%s  realized=$%.2f  pnl=$%+.2f",
                        _short(mint), reason, realized, realized - pos["usd_in"])
        else:
            await db.update_shadow_position(
                pos["id"], remaining, json.dumps(sorted(rungs_done)), peak,
                realized, ret,
                ladder_completed_ts=ladder_completed_ts,
                db_path=self._db_path,
            )


def _passed(results: list[Any], phase: int) -> Optional[bool]:
    """The tri-state verdict for ``phase`` among a token's PhaseResults."""
    for r in results:
        if getattr(r, "phase", None) == phase:
            return getattr(r, "passed", None)
    return None
