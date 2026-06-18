"""Solana token paper-trading scanner — entry point.

Topology
--------
    DexScreenerPoller ─► asyncio.Queue ─► N waterfall workers
                                                │
                                          run_waterfall(token)
                                                │
                                        ForwardTracker.schedule_token(mint)
                                                │
                                    ForwardTracker.run(stop)  ← background loop

All four filter phases always run (paper-mode contract). No trading, no
alerts — log-only output.

Shutdown (SIGINT / SIGTERM)
---------------------------
1. ``stop`` event fires — poller and scheduler stop accepting new work.
2. ``queue.join()`` — workers drain any in-flight tokens (every task_done()
   is called before we move on).
3. Remaining tasks are cancelled; HTTP session is closed.
"""
from __future__ import annotations

import asyncio
import logging
import logging.handlers
import os
import signal
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import aiosqlite

from core.config import settings
from core.http import HTTPClient, close_client, get_client
from filters.waterfall import run_waterfall
from ingest.helius import onchain_signals
from ingest.dedup import Deduplicator
from ingest.geckopoller import GeckoDiscoveryPoller
from ingest.poller import DexScreenerPoller
from ingest.pumpstream import PumpStream
from storage import db
from tracking.forward import ForwardTracker
from trading.shadow import ShadowTrader

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

_LOG_DIR = Path("logs")
_LOG_FILE = _LOG_DIR / "scanner.log"
_LOG_FMT = "%(asctime)s %(levelname)-8s %(name)-32s %(message)s"
_LOG_DATE = "%Y-%m-%dT%H:%M:%S"


def _setup_logging() -> None:
    """Attach stdout + rotating-file handlers to the root logger.

    Idempotent: no-ops if handlers are already attached, so importing this
    module in tests (or calling run() twice) never doubles log output.
    """
    root = logging.getLogger()
    if root.handlers:
        return

    _LOG_DIR.mkdir(exist_ok=True)
    formatter = logging.Formatter(_LOG_FMT, datefmt=_LOG_DATE)

    stdout_h = logging.StreamHandler(sys.stdout)
    stdout_h.setFormatter(formatter)

    file_h = logging.handlers.RotatingFileHandler(
        _LOG_FILE,
        maxBytes=10 * 1024 * 1024,  # 10 MB per shard
        backupCount=5,
        encoding="utf-8",
    )
    file_h.setFormatter(formatter)

    root.setLevel(logging.INFO)
    root.addHandler(stdout_h)
    root.addHandler(file_h)


logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Tunables
# ---------------------------------------------------------------------------

_WORKER_COUNT = int(os.environ.get("SCANNER_WORKERS", "4"))
_STATS_INTERVAL = 60.0  # seconds between stats log lines
_WORKER_POLL_TIMEOUT = 1.0  # seconds each worker waits for a new queue item


# ---------------------------------------------------------------------------
# Budgeted on-chain enrichment (the §6 keystone)
# ---------------------------------------------------------------------------

def _utc_midnight_ts() -> int:
    """Epoch seconds at the start of today (UTC) — the daily-budget window."""
    now = datetime.now(timezone.utc)
    return int(now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp())


def _passed(results: list[Any], phase: int) -> Optional[bool]:
    """Tri-state verdict for ``phase`` among a token's PhaseResults."""
    for r in results:
        if getattr(r, "phase", None) == phase:
            return getattr(r, "passed", None)
    return None


async def _onchain_enrich(
    http: HTTPClient, mint: str, results: list[Any], db_path: Optional[str]
) -> None:
    """Budgeted, candidate-gated, once-per-mint on-chain enrichment.

    Spends at most ``settings.onchain_daily_budget`` RPC enrichments per UTC day,
    ONLY on P4 candidates, exactly once per mint — so a free RPC tier lasts the
    month instead of being blown on day 1 by per-token calls (the §6 lesson).
    Dormant (collects nothing) until SOLANA_RPC_URL points at a private endpoint
    (``helius_enabled``). Best-effort telemetry — never raises out, never blocks
    trading or tracking.
    """
    if not settings.helius_enabled:
        return
    if not all(_passed(results, g) is True for g in settings.candidate_gates):
        return
    if await db.onchain_already_enriched(mint, db_path=db_path):
        return
    spent = await db.count_onchain_enriched_since(_utc_midnight_ts(), db_path=db_path)
    if spent >= settings.onchain_daily_budget:
        logger.debug("on-chain budget spent (%d/%d) — skip %s",
                     spent, settings.onchain_daily_budget, mint[:8])
        return
    try:
        signals = await onchain_signals(http, mint, settings)
    except Exception as exc:  # noqa: BLE001 — enrichment must never break the worker
        logger.debug("on-chain enrich failed %s: %s", mint[:8], exc)
        return
    if not signals:
        return
    await db.upsert_onchain_signals(mint, signals, db_path=db_path)
    logger.info(
        "ONCHAIN ENRICH %s…%s  holders=%s  real_top10=%.1f%%  (%d/%d today)",
        mint[:6], mint[-4:], signals.get("onchain_holder_count"),
        signals.get("onchain_real_top10_pct") or 0.0,
        spent + 1, settings.onchain_daily_budget,
    )


# ---------------------------------------------------------------------------
# Waterfall worker
# ---------------------------------------------------------------------------

async def _worker(
    worker_id: int,
    queue: asyncio.Queue,
    http: HTTPClient,
    tracker: ForwardTracker,
    stop: asyncio.Event,
    db_path: Optional[str] = None,
    shadow: Optional[ShadowTrader] = None,
) -> None:
    """Consume RawTokens, run the four-phase waterfall, schedule forward checks.

    Exits when *stop* is set AND the queue is empty — graceful drain ensures
    every in-flight token is processed before shutdown, regardless of when the
    signal arrives.

    ``queue.task_done()`` is called in a ``finally`` block so ``queue.join()``
    in the main shutdown sequence always returns correctly.
    """
    logger.info("Worker %d started", worker_id)
    while True:
        if stop.is_set() and queue.empty():
            break
        try:
            token = await asyncio.wait_for(queue.get(), timeout=_WORKER_POLL_TIMEOUT)
        except asyncio.TimeoutError:
            continue
        try:
            results = await run_waterfall(token, http, settings, db_path=db_path)
            await tracker.schedule_token(token.mint, hint_liquidity=token.liquidity_usd)
            # Persist discovery-time pool state (free from the gecko payload) so
            # the PoolQuoter can value a fill against the native venue even when
            # Jupiter hasn't indexed the pool. Written BEFORE consider_entry so
            # the quoter is guaranteed to find it on this same token.
            if getattr(token, "pool_address", None) or getattr(token, "base_price_usd", None):
                await db.upsert_pool(
                    token.mint,
                    pool_address=getattr(token, "pool_address", None),
                    dex=getattr(token, "dex", None),
                    quote_mint=getattr(token, "quote_mint", None),
                    base_price_usd=getattr(token, "base_price_usd", None),
                    reserve_usd=token.liquidity_usd,
                    db_path=db_path,
                )
            # Budgeted on-chain enrichment for P4 candidates (dormant until a
            # private RPC is configured). Runs before consider_entry so a future
            # concentration-based entry gate can read it on this same token.
            await _onchain_enrich(http, token.mint, results, db_path)
            if shadow is not None:
                # Open a PAPER position if the token passed P4 (the validated
                # gate). Never raises out — guarded below like the rest.
                await shadow.consider_entry(
                    token.mint, results, hint_liquidity=token.liquidity_usd,
                    source=token.source,
                )
        except Exception as exc:  # noqa: BLE001 — never drop a queued token silently
            logger.error(
                "Worker %d: unhandled error on %s…%s — %s: %s",
                worker_id, token.mint[:6], token.mint[-4:],
                type(exc).__name__, exc,
            )
        finally:
            queue.task_done()
    logger.info("Worker %d stopped", worker_id)


# ---------------------------------------------------------------------------
# Stats printer
# ---------------------------------------------------------------------------

async def _stats_printer(stop: asyncio.Event, db_path: Optional[str] = None) -> None:
    """Emit a structured summary line every _STATS_INTERVAL seconds."""
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=_STATS_INTERVAL)
        except asyncio.TimeoutError:
            pass
        if not stop.is_set():
            await _emit_stats(db_path)


async def _emit_stats(db_path: Optional[str] = None) -> None:
    path = db_path or settings.database_path
    try:
        phase_rates = await db.phase_pass_rates(db_path=path)
        async with aiosqlite.connect(path) as conn:
            (token_count,) = await (
                await conn.execute("SELECT COUNT(*) FROM tokens")
            ).fetchone()
            check_rows = await (
                await conn.execute(
                    "SELECT status, COUNT(*) FROM scheduled_checks GROUP BY status"
                )
            ).fetchall()
        check_counts: dict[str, int] = {r[0]: r[1] for r in check_rows}
        phase_str = "  ".join(
            f"P{r['phase']}={r['passed']}✓/{r['failed']}✗/{r['unknown']}?"
            for r in phase_rates
        ) or "(no data yet)"
        logger.info(
            "STATS  tokens=%d  %s  fwd: pending=%d done=%d missed=%d",
            token_count,
            phase_str,
            check_counts.get("pending", 0),
            check_counts.get("done", 0),
            check_counts.get("missed", 0),
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("Stats emit error: %s", exc)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def run(db_path: Optional[str] = None) -> None:
    """Initialize all components and run the scanner until a stop signal."""
    _setup_logging()
    logger.info(
        "Scanner starting  workers=%d  db=%s",
        _WORKER_COUNT, db_path or settings.database_path,
    )

    await db.init_db(db_path)

    http = get_client()
    dedup = Deduplicator(db_path=db_path)
    await dedup.load_from_db()

    queue: asyncio.Queue = asyncio.Queue()
    stop = asyncio.Event()

    # Shadow trader: paper positions on real Jupiter quotes (no money). When
    # disabled it's left as None and the workers/loop simply skip it. Built before
    # the tracker so checkpoint-time strategies can be evaluated from it.
    shadow: Optional[ShadowTrader] = None
    if settings.shadow_enabled:
        shadow = ShadowTrader(http, settings, db_path=db_path)

    tracker = ForwardTracker(http, settings, db_path=db_path, shadow=shadow)
    await tracker.recover()

    loop = asyncio.get_running_loop()

    def _handle_signal(sig: signal.Signals) -> None:
        logger.info("Received %s — stopping", sig.name)
        stop.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _handle_signal, sig)
        except NotImplementedError:
            pass  # Windows

    poller = DexScreenerPoller(queue, dedup)
    gecko_poller = GeckoDiscoveryPoller(queue, dedup)
    tasks = [
        asyncio.create_task(poller.run(stop), name="poller"),
        asyncio.create_task(gecko_poller.run(stop), name="gecko-poller"),
        *[
            asyncio.create_task(
                _worker(i, queue, http, tracker, stop, db_path=db_path, shadow=shadow),
                name=f"worker-{i}",
            )
            for i in range(_WORKER_COUNT)
        ],
        asyncio.create_task(tracker.run(stop), name="scheduler"),
        asyncio.create_task(_stats_printer(stop, db_path=db_path), name="stats"),
    ]

    # Shadow position manager (mark-to-market + scale-out/exit loop).
    if shadow is not None:
        tasks.append(asyncio.create_task(shadow.run(stop), name="shadow"))

    # Real-time pump.fun firehose (the high-volume discovery source).
    if settings.pump_stream_enabled:
        pump = PumpStream(queue, dedup, settings)
        tasks.append(asyncio.create_task(pump.run(stop), name="pumpstream"))

    logger.info("Scanner running  Ctrl+C to stop")
    await stop.wait()

    logger.info("Draining queue  qsize=%d", queue.qsize())
    await queue.join()
    logger.info("Queue drained  cancelling tasks")

    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    await close_client()
    await db.close_db()
    logger.info("Scanner stopped cleanly")


if __name__ == "__main__":
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass
