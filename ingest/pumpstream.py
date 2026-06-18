"""Real-time pump.fun token stream via the PumpPortal WebSocket.

Two subscription modes (``cfg.pump_stream_mode``):

* **migration** (default, recommended) — ``subscribeMigration``. Streams
  tokens that GRADUATED from the bonding curve to Raydium/pump-amm. Each is
  already DEX-indexed and tradeable, so the full pipeline (RugCheck forensics,
  DexScreener liquidity, forward price tracking) works correctly and produces
  clean rows. "Survived the bonding curve" is itself a strong quality filter.
  Volume is dozens/day — far lower than creations, but every token is a real
  candidate you could actually paper-trade.

* **new** — ``subscribeNewToken``. Streams every new token creation. These
  live on the bonding curve and are NOT yet on any DEX/indexer, so the
  pipeline can only record ``None``/delisted rows until (if) they migrate. A
  cheap market-cap pre-gate (``pump_min_mcap_sol``) and a throughput cap keep
  the flood off the rate-limited waterfall. Experimental — mostly dust.

Robustness: the WS connection auto-reconnects with exponential backoff on any
drop and stops promptly when the shared ``stop`` event is set.

Schemas verified live 2026-06-15:
  migrate: {signature, mint, txType:"migrate", pool:"pump-amm"}
  create : {mint, name, symbol, marketCapSol, vSolInBondingCurve, ... txType:"create"}
"""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Optional

import aiohttp

from core.ratelimit import RateLimiter
from ingest.dedup import Deduplicator
from ingest.poller import RawToken

logger = logging.getLogger(__name__)

_WS_URL = "wss://pumpportal.fun/api/data"

# Per-mode subscription method and the txType its events carry.
_MODE_CONFIG = {
    "migration": {"method": "subscribeMigration", "tx_type": "migrate"},
    "new":       {"method": "subscribeNewToken",  "tx_type": "create"},
}
_MODE_SOURCE = {"migration": "pumpfun-migration", "new": "pumpfun-new"}

# Reconnect backoff bounds (seconds).
_RECONNECT_MIN = 1.0
_RECONNECT_MAX = 30.0
# WS heartbeat: aiohttp pings this often to detect dead connections.
_WS_HEARTBEAT = 20.0


class PumpStream:
    """Streams pump.fun tokens onto the shared waterfall queue.

    Args:
        queue:    Downstream consumers (waterfall workers) read from here.
        dedup:    Shared deduplicator (same instance as the DexScreener poller).
        cfg:      Settings (pump_stream_mode, pump_min_mcap_sol, pump_max_per_min).
        session:  Optional aiohttp session override (tests).
    """

    def __init__(
        self,
        queue: asyncio.Queue,
        dedup: Deduplicator,
        cfg: Any,
        session: Optional[aiohttp.ClientSession] = None,
    ) -> None:
        self._queue = queue
        self._dedup = dedup
        self._cfg = cfg
        self._session = session
        self._own_session = session is None

        mode = getattr(cfg, "pump_stream_mode", "migration")
        if mode not in _MODE_CONFIG:
            raise ValueError(f"unknown pump_stream_mode: {mode!r}")
        self._mode = mode
        self._method = _MODE_CONFIG[mode]["method"]
        self._tx_type = _MODE_CONFIG[mode]["tx_type"]
        self._source = _MODE_SOURCE[mode]

        # Throughput cap → protects the rate-limited waterfall.
        self._throttle = RateLimiter(rate=cfg.pump_max_per_min, per_seconds=60.0)
        # Lightweight counters for the stats line.
        self.received = 0
        self.gated = 0
        self.queued = 0

    async def run(self, stop: asyncio.Event) -> None:
        """Connect, subscribe, and forward events until ``stop`` is set.

        Reconnects with exponential backoff on any disconnect or error.
        """
        logger.info(
            "PumpStream starting (mode=%s, max/min=%d%s)",
            self._mode, self._cfg.pump_max_per_min,
            f", min_mcap_sol={self._cfg.pump_min_mcap_sol:.0f}" if self._mode == "new" else "",
        )
        session = self._session or aiohttp.ClientSession()
        backoff = _RECONNECT_MIN
        try:
            while not stop.is_set():
                try:
                    await self._consume(session, stop)
                    backoff = _RECONNECT_MIN  # clean exit (stop set) → reset
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001 — never let the stream die
                    if stop.is_set():
                        break
                    logger.warning(
                        "PumpStream disconnected (%s); reconnecting in %.0fs",
                        type(exc).__name__, backoff,
                    )
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=backoff)
                    except asyncio.TimeoutError:
                        pass
                    backoff = min(_RECONNECT_MAX, backoff * 2)
        finally:
            if self._own_session:
                await session.close()
        logger.info(
            "PumpStream stopped (received=%d gated=%d queued=%d)",
            self.received, self.gated, self.queued,
        )

    async def _consume(self, session: aiohttp.ClientSession, stop: asyncio.Event) -> None:
        """Open one WS connection and process messages until it closes."""
        async with session.ws_connect(_WS_URL, heartbeat=_WS_HEARTBEAT) as ws:
            await ws.send_json({"method": self._method})
            logger.info("PumpStream connected; subscribed via %s", self._method)
            async for msg in ws:
                if stop.is_set():
                    return
                if msg.type == aiohttp.WSMsgType.TEXT:
                    await self._handle_text(msg.data)
                elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                    raise ConnectionError(f"ws closed: {msg.type.name}")

    async def _handle_text(self, raw: str) -> None:
        """Parse one WS text frame and forward if it clears the gates."""
        try:
            event = json.loads(raw)
        except (ValueError, TypeError):
            return
        if not isinstance(event, dict):
            return
        # Ignore the subscription ack and any frame for a different txType.
        if event.get("txType") != self._tx_type:
            return

        token = self._parse_event(event)
        if token is None:
            return
        self.received += 1

        # "new" mode only: cheap market-cap pre-gate (no API call) drops dust.
        # "migration" mode needs no gate — graduating the curve IS the gate.
        if self._mode == "new":
            mcap_sol = _safe_float(event, "marketCapSol")
            if mcap_sol is None or mcap_sol < self._cfg.pump_min_mcap_sol:
                self.gated += 1
                return

        if self._dedup.is_seen(token.mint):
            return

        # Throughput cap: protect the rate-limited waterfall. acquire() blocks
        # this coroutine only — the WS read loop continues buffering frames.
        await self._throttle.acquire()

        self._dedup.mark_seen(token.mint)
        await self._queue.put(token)
        self.queued += 1
        logger.debug(
            "PumpStream queued %s…%s (%s)", token.mint[:6], token.mint[-4:], self._mode,
        )

    def _parse_event(self, event: dict) -> Optional[RawToken]:
        """Build a RawToken from an event. Returns None if no mint.

        liquidity_usd / mcap_usd are left None — migration events carry no
        market numbers, and phase 4 + the forward tracker fetch fresh USD
        values from DexScreener by mint anyway.
        """
        mint = event.get("mint")
        if not mint or not isinstance(mint, str):
            return None
        # Migration events have no pair/curve key; "new" events carry one.
        pair = event.get("bondingCurveKey", "") or ""
        return RawToken(
            mint=mint,
            pair_address=pair,
            liquidity_usd=None,
            mcap_usd=None,
            source=self._source,
        )


def _safe_float(obj: dict, key: str) -> Optional[float]:
    val = obj.get(key)
    if val is None:
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None
