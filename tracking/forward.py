"""Forward price tracking — the component that makes this a backtester.

When a token finishes the waterfall, we schedule forward price checks at the
configured intervals (60/300/3600/86400s after first_seen) and capture a T+0
baseline snapshot at ingestion. At each interval we fetch current
price/liquidity/mcap from DexScreener and write a ``price_snapshots`` row.
Comparing each interval against the T+0 baseline yields the forward return —
the ground truth the filters are ultimately judged against.

Design decisions (per the constraints):

* **Durable, restart-safe.** Pending checks live in the ``scheduled_checks``
  table, not in memory. On startup ``recover()`` reloads them: not-yet-due
  and within-grace checks stay pending (the scheduler picks them up); checks
  overdue beyond ``grace_secs`` are marked ``missed`` (we can't fabricate a
  price for a window that already passed).

* **One scheduler, not one task per token.** A single ``run()`` loop polls
  the DB for due checks. With potentially thousands of tokens, spawning a
  sleeping task each would be wasteful and fragile; a DB-backed due-queue is
  both cheaper and the thing that makes restart-recovery trivial.

* **Delisting is data, not an error.** If a token's pair stops returning
  data (rugged/delisted), we still write a snapshot with price/liquidity/mcap
  = 0 and ``delisted=True``. A token going to zero is one of the most
  important outcomes a backtester can record.

Checks within a single poll tick are executed concurrently via `asyncio.gather`
bounded by a semaphore, as the underlying database now utilizes a persistent connection
pool with WAL mode, eliminating SQLite write contention.
"""
from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Optional

from core.http import HTTPClient
from ingest import helius
from ingest.marketdata import (
    MarketData,
    MarketUnavailable,
    pool_liquidity,
    resolve_market,
    resolve_markets_batch,
)
from storage import db

logger = logging.getLogger(__name__)

_T0_LABEL = "T0"

# Checks processed per scheduler tick. The DexScreener batch resolve makes the
# indexed majority cheap (≤ ceil(N/30) calls), so a larger batch drains backlog
# faster; only the genuine fresh-token misses fall to the rate-limited Gecko tail.
_TICK_BATCH = 150


def _now() -> int:
    return int(time.time())


def _label_secs(label: str, cfg: Any) -> Optional[int]:
    """Seconds-offset for an interval label (T0 == 0), or None if unknown."""
    if label == _T0_LABEL:
        return 0
    for secs, lbl in cfg.interval_labels.items():
        if lbl == label:
            return secs
    return None


def _entry_followup_label(cfg: Any) -> Optional[str]:
    """Label of the earliest forward checkpoint (smallest interval, e.g. 1m).

    GeckoTerminal indexes a pool's reserve ~1-2min after creation, so liquidity
    is null at T0 but live by this checkpoint. Liquidity captured here is written
    back onto the T0 row as the entry-liquidity proxy.
    """
    intervals = getattr(cfg, "forward_check_intervals", None)
    if not intervals:
        return None
    smallest = min(intervals)
    return cfg.interval_labels.get(smallest, f"{smallest}s")


def should_fetch_holders(label: str, cfg: Any) -> bool:
    """Whether to make a Helius holder-count call at this checkpoint.

    Only when Helius is enabled AND the checkpoint is within
    ``helius_holder_max_secs`` (T0 always qualifies) — caps call volume to the
    early window where holder-growth velocity actually matters.
    """
    if not getattr(cfg, "helius_enabled", False):
        return False
    secs = _label_secs(label, cfg)
    if secs is None:
        return False
    return secs <= getattr(cfg, "helius_holder_max_secs", 3600)


async def fetch_market(http: HTTPClient, mint: str) -> Optional[dict]:
    """Resolve current price/liquidity/mcap across all market-data providers.

    Returns ``{"price_usd", "liquidity_usd", "mcap_usd"}`` or ``None`` only when
    a provider was reached and reported the token absent — the real "not
    tradeable anywhere" signal (genuine delisting / still on the pre-DEX bonding
    curve). Propagates ``MarketUnavailable`` when no provider could be reached,
    so the caller can skip rather than fabricate a delisting.
    """
    md = await resolve_market(http, mint)
    if md is None:
        return None
    return _market_dict(md)


def _market_dict(md: "MarketData") -> dict:
    """Flatten a MarketData (incl. the free 5min trading-flow signals) for a snapshot."""
    extra = md.extra or {}
    return {
        "price_usd": md.price_usd,
        "liquidity_usd": md.liquidity_usd,
        "mcap_usd": md.mcap_usd,
        "buys": extra.get("buys_m5"),
        "sells": extra.get("sells_m5"),
        "volume_usd": extra.get("volume_m5"),
    }


class ForwardTracker:
    """Schedules and executes durable forward price checks.

    Args:
        http:          Shared HTTP client.
        cfg:           Settings (provides ``forward_check_intervals`` and
                       ``interval_labels``).
        db_path:       Override the database path (tests).
        grace_secs:    How late a check may run before it is abandoned as
                       ``missed``. Defaults to 5 minutes; tune to the shortest
                       interval you care about.
        poll_interval: Seconds between scheduler polls of the due-queue.
    """

    def __init__(
        self,
        http: HTTPClient,
        cfg: Any,
        db_path: Optional[str] = None,
        grace_secs: int = 900,
        poll_interval: float = 5.0,
        shadow: Any = None,
    ) -> None:
        self._http = http
        self._cfg = cfg
        self._db_path = db_path
        self._grace = grace_secs
        self._poll = poll_interval
        # Optional ShadowTrader — checkpoint-time strategies (survivor, momentum,
        # dip) are evaluated here, after each snapshot, on the fresh reading.
        self._shadow = shadow

    # ------------------------------------------------------------------
    # Scheduling (called when a token finishes the waterfall)
    # ------------------------------------------------------------------

    async def schedule_token(
        self,
        mint: str,
        first_seen_ts: Optional[int] = None,
        hint_liquidity: Optional[float] = None,
    ) -> None:
        """Capture the T+0 baseline and enqueue all forward-interval checks.

        ``hint_liquidity`` is a free entry-liquidity value carried from discovery
        (the GeckoTerminal feed's ``reserve_in_usd``). It backfills T0 liquidity
        when the live market resolve lacks it — most tokens are Meteora DBC pairs
        that DexScreener reports without a liquidity field.
        """
        first_seen = first_seen_ts if first_seen_ts is not None else _now()

        # T+0 baseline: snapshot the entry price right now.
        await self._snapshot(mint, _T0_LABEL, hint_liquidity=hint_liquidity)

        labels = self._cfg.interval_labels
        for secs in self._cfg.forward_check_intervals:
            label = labels.get(secs, f"{secs}s")
            await db.schedule_check(
                token_mint=mint,
                interval_label=label,
                interval_secs=secs,
                due_ts=first_seen + secs,
                db_path=self._db_path,
            )
        logger.info(
            "Scheduled %d forward checks for %s…%s",
            len(self._cfg.forward_check_intervals), mint[:6], mint[-4:],
        )

    # ------------------------------------------------------------------
    # Restart recovery
    # ------------------------------------------------------------------

    async def recover(self) -> dict[str, int]:
        """Reload pending checks on startup.

        Not-yet-due and within-grace checks are left pending (the scheduler
        loop will run them). Checks overdue beyond ``grace_secs`` are marked
        ``missed``. Returns counts for logging/observability.
        """
        now = _now()
        pending = await db.pending_checks(db_path=self._db_path)
        missed = 0
        kept = 0
        for c in pending:
            orig_due_ts = c["created_ts"] + c["interval_secs"]
            if now - orig_due_ts > self._grace:
                await db.update_check_status(c["id"], "missed", db_path=self._db_path)
                missed += 1
            else:
                kept += 1
        logger.info(
            "Recovery: %d pending checks reloaded (%d still schedulable, %d missed)",
            len(pending), kept, missed,
        )
        return {"reloaded": len(pending), "kept": kept, "missed": missed}

    # ------------------------------------------------------------------
    # The single scheduler loop
    # ------------------------------------------------------------------

    async def run(self, stop: asyncio.Event) -> None:
        """Poll the due-queue until ``stop`` is set."""
        logger.info("Forward scheduler started (poll=%.0fs, grace=%ds)", self._poll, self._grace)
        while not stop.is_set():
            try:
                await self._tick()
            except Exception as exc:  # noqa: BLE001 — never let the loop die
                logger.error("Scheduler tick error: %s", exc)
            try:
                await asyncio.wait_for(stop.wait(), timeout=self._poll)
            except asyncio.TimeoutError:
                pass
        logger.info("Forward scheduler stopped")

    async def _tick(self) -> int:
        """Process the due batch concurrently. Returns the number handled.

        One DexScreener batch call resolves the indexed majority up front; each
        check then either uses its prefetched result (fast) or, on a batch miss,
        falls back to a full single-mint resolve (the fresh-token / delisting
        path). This keeps the indexed bulk from queuing behind the Gecko limiter.
        """
        now = _now()
        due = await db.due_checks(now, limit=1000, db_path=self._db_path)
        if not due:
            return 0
        batch = due[:_TICK_BATCH]

        # Pre-resolve only checks still within grace (past-grace ones are marked
        # missed without any market call).
        live_mints = list({
            c["token_mint"] for c in batch
            if now - (c["created_ts"] + c["interval_secs"]) <= self._grace
        })
        hits = await resolve_markets_batch(self._http, live_mints) if live_mints else {}

        sem = asyncio.Semaphore(20)

        async def _bounded_process(c: dict) -> None:
            async with sem:
                await self._process_check(c, now, hits.get(c["token_mint"]))

        await asyncio.gather(*[_bounded_process(c) for c in batch])
        return len(batch)

    async def _process_check(
        self, check: dict, now: int, prefetched: Optional[MarketData] = None
    ) -> None:
        """Execute one due check: snapshot the market, then mark it done.

        If the snapshot couldn't be taken because providers were UNREACHABLE
        (``_snapshot`` returns False), the check is left ``pending`` so the next
        tick retries it — a transient 429/timeout shouldn't lose the horizon.
        Once it ages past grace it becomes ``missed`` (an honest gap), never a
        fabricated delisting."""
        orig_due_ts = check["created_ts"] + check["interval_secs"]
        if now - orig_due_ts > self._grace:
            await db.update_check_status(check["id"], "missed", db_path=self._db_path)
            logger.warning(
                "Check %d (%s %s) missed: %ds past grace",
                check["id"], check["token_mint"][:6], check["interval_label"],
                now - orig_due_ts - self._grace,
            )
            return

        wrote = await self._snapshot(
            check["token_mint"], check["interval_label"], prefetched=prefetched
        )
        if wrote:
            await db.update_check_status(check["id"], "done", db_path=self._db_path)
        else:
            # Providers unreachable (likely 429). We push the due_ts forward in the
            # database to back this check off for 60 seconds without blocking the queue.
            # Because we check expiry against the original due date (created_ts + interval_secs),
            # this avoids creating immortal zombie checks.
            logger.debug("Check %d hitting API wall — DB backoff for 60s", check["id"])
            await db.update_check_due_ts(check["id"], now + 60, db_path=self._db_path)

    # ------------------------------------------------------------------
    # Snapshot writer (shared by T+0 and interval checks)
    # ------------------------------------------------------------------

    async def _backfill_liquidity(
        self,
        mint: str,
        interval_label: str,
        market: dict,
        hint_liquidity: Optional[float],
    ) -> None:
        """Fill a missing liquidity reading at the entry checkpoints (T0, 1m).

        T0:  prefer the free discovery ``hint_liquidity``; else one pools call
             (usually null this early — the pool reserve hasn't indexed yet).
        1m:  only when T0 still lacks liquidity (the hint didn't cover it), spend
             one pools call — reserve is live by now — and write the value back
             onto the T0 row as the entry-liquidity proxy.

        Mutates ``market['liquidity_usd']`` in place when a value is found.
        """
        if interval_label == _T0_LABEL:
            backfill = hint_liquidity if hint_liquidity else await pool_liquidity(self._http, mint)
            if backfill:
                market["liquidity_usd"] = backfill
                logger.info(
                    "T0 liquidity backfill %s…%s: $%.0f (%s)",
                    mint[:6], mint[-4:], backfill,
                    "hint" if hint_liquidity else "pools",
                )
            return

        if interval_label != _entry_followup_label(self._cfg):
            return
        # 1m follow-up: skip the call if T0 already has liquidity.
        if await db.t0_liquidity(mint, db_path=self._db_path) is not None:
            return
        backfill = await pool_liquidity(self._http, mint)
        if backfill:
            market["liquidity_usd"] = backfill
            await db.update_t0_liquidity(mint, backfill, db_path=self._db_path)
            logger.info(
                "T0 liquidity write-back from %s %s…%s: $%.0f (pools)",
                interval_label, mint[:6], mint[-4:], backfill,
            )

    async def _snapshot(
        self,
        mint: str,
        interval_label: str,
        hint_liquidity: Optional[float] = None,
        prefetched: Optional[MarketData] = None,
    ) -> bool:
        """Fetch current market data + on-chain holder count and write one row.

        Returns True when a row was written (token judged: priced or genuinely
        delisted), False when providers were unreachable and the snapshot was
        skipped (so the caller can retry the check instead of marking it done).

        Provider reached & token absent → a delisted snapshot (price/liq/mcap = 0,
        delisted=1) — a real death, recorded with any holder count Helius supplies.
        Providers UNREACHABLE (``MarketUnavailable``) → we skip the row entirely:
        a transient API failure is "couldn't judge", NOT a death. Recording it as
        delisted is the false-delist bug that fabricated price=0 returns.

        When the live resolve has price but no liquidity (the common Meteora-DBC
        case), liquidity is backfilled at the entry checkpoints — see
        ``_backfill_liquidity``. This is what makes ``validate.py`` slippage real
        instead of a $3000 floor.
        """
        if prefetched is not None:
            # Resolved already by the tick's DexScreener batch — skip the per-mint
            # round trip entirely (the throughput win for indexed tokens).
            market: Optional[dict] = _market_dict(prefetched)
        else:
            # No prefetch: T0 ingestion path, or a DexScreener batch miss (fresh
            # token). Full single-mint resolve keeps the delisting / no-false-
            # delist (MarketUnavailable) semantics intact.
            try:
                market = await fetch_market(self._http, mint)
            except MarketUnavailable:
                logger.warning(
                    "Snapshot %s…%s %s: providers unreachable — skipping, NOT delisting",
                    mint[:6], mint[-4:], interval_label,
                )
                return False
        holders = (
            await helius.holder_count(self._http, mint, self._cfg)
            if should_fetch_holders(interval_label, self._cfg)
            else None
        )

        if market is not None and not market.get("liquidity_usd"):
            await self._backfill_liquidity(mint, interval_label, market, hint_liquidity)

        if market is None:
            # Provider reached, token genuinely absent → a real delist. Check
            # whether the PRIOR snapshot was also delisted: two consecutive confirmed
            # delists = a dead token, so cancel its remaining checks (a fresh token's
            # one-off indexing blip won't trigger this — the next live read clears it).
            prior_delisted = await db.last_snapshot_delisted(mint, db_path=self._db_path)
            await db.insert_snapshot(
                token_mint=mint,
                interval_label=interval_label,
                price_usd=0.0,
                liquidity_usd=0.0,
                mcap_usd=0.0,
                delisted=True,
                holder_count=holders,
                db_path=self._db_path,
            )
            if prior_delisted:
                cancelled = await db.cancel_pending_checks(mint, db_path=self._db_path)
                logger.info("Snapshot %s %s: DELISTED (confirmed) → cancelled %d "
                            "remaining checks", mint[:6], interval_label, cancelled)
            else:
                logger.info("Snapshot %s %s: DELISTED (price=0)", mint[:6], interval_label)
            return True

        await db.insert_snapshot(
            token_mint=mint,
            interval_label=interval_label,
            price_usd=market["price_usd"],
            liquidity_usd=market["liquidity_usd"],
            mcap_usd=market["mcap_usd"],
            delisted=False,
            holder_count=holders,
            buys=market.get("buys"),
            sells=market.get("sells"),
            volume_usd=market.get("volume_usd"),
            db_path=self._db_path,
        )
        # Checkpoint-time strategy entry (survivor / momentum / dip) on the fresh
        # reading. Guarded so a shadow error never breaks forward tracking.
        if self._shadow is not None:
            try:
                await self._shadow.evaluate_checkpoint(mint, interval_label, market, holders)
            except Exception as exc:  # noqa: BLE001
                logger.error("checkpoint eval error %s %s: %s",
                             mint[:6], interval_label, exc)
        return True
