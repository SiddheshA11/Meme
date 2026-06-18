"""GeckoTerminal discovery poller — the broad DEX-wide discovery firehose.

Where the other sources are narrow — DexScreener profiles/boosts are paid
promotion lists, and the pump.fun stream only sees migrations — GeckoTerminal
exposes two complementary discovery feeds we poll together:

  new_pools       EVERY newly-created Solana DEX pool across all DEXs (Raydium,
                  Orca, Meteora, pump-amm, …) — catches tokens at birth.
  trending_pools  Currently-hot movers — catches tokens that are PUMPING NOW
                  but were created before we started (or slipped past new_pools).

The trending feed closes a real blind spot: the missed-winner analysis found
hard movers (e.g. +2339% in 24h) that trended without ever entering our DB.
Both feeds are DEX-indexed, so every mint is immediately trackable.

Endpoints (verified live 2026-06-15), both 20 pools/page, same shape:
    GET /api/v2/networks/solana/new_pools?page=N
    GET /api/v2/networks/solana/trending_pools?page=N
    base token mint = relationships.base_token.data.id  ("solana_<mint>")

Rate limit: GeckoTerminal free tier is ~30 req/min, SHARED with the market-data
resolver's fallback. We poll one page of each feed per cycle (2 calls) to stay
within budget.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any, Optional

from core.http import APIError, get_client
from core.ratelimit import RateLimiter
from ingest.dedup import Deduplicator
from ingest.marketdata import _GECKO_LIMITER, _coerce_float  # share the one Gecko budget
from ingest.poller import RawToken

logger = logging.getLogger(__name__)

_BASE = "https://api.geckoterminal.com/api/v2/networks/solana"
_NEW_POOLS_URL = f"{_BASE}/new_pools"
_TRENDING_URL = f"{_BASE}/trending_pools"

# (url, source-tag) feeds polled each cycle.
_FEEDS = [
    (_NEW_POOLS_URL, "geckoterminal-newpool"),
    (_TRENDING_URL, "geckoterminal-trending"),
]


class GeckoDiscoveryPoller:
    """Polls GeckoTerminal new_pools + trending_pools for Solana tokens.

    Args:
        queue:         Downstream waterfall workers read from here.
        dedup:         Shared deduplicator (same instance as other sources).
        poll_interval: Seconds between polls (default 20s).
        limiter:       Override the shared Gecko rate limiter (tests).
    """

    def __init__(
        self,
        queue: asyncio.Queue,
        dedup: Deduplicator,
        poll_interval: float = 20.0,
        limiter: Optional[RateLimiter] = None,
    ) -> None:
        self._queue = queue
        self._dedup = dedup
        self._poll_interval = poll_interval
        self._limiter = limiter or _GECKO_LIMITER
        self._http = get_client()
        self.queued = 0

    async def run(self, stop: asyncio.Event) -> None:
        logger.info(
            "GeckoTerminal discovery poller started (interval=%.0fs, feeds=new_pools+trending)",
            self._poll_interval,
        )
        while not stop.is_set():
            try:
                await self._poll_once()
            except Exception as exc:  # noqa: BLE001
                logger.error("Gecko discovery poll error: %s", exc)
            try:
                await asyncio.wait_for(stop.wait(), timeout=self._poll_interval)
            except asyncio.TimeoutError:
                pass
        logger.info("GeckoTerminal discovery poller stopped (queued=%d)", self.queued)

    async def _poll_once(self) -> None:
        for url, source in _FEEDS:
            for rec in await self._fetch(url):
                if self._dedup.is_seen(rec.mint):
                    continue
                self._dedup.mark_seen(rec.mint)
                # ``reserve`` is the pool's reserve_in_usd straight from the feed —
                # a FREE T0-liquidity hint (no extra API call). None for pools too
                # fresh to be indexed yet; the tracker falls back to a pools lookup.
                # pool_address/dex/base_price ride along too: full venue state for
                # the PoolQuoter, all from this one already-paid discovery call.
                await self._queue.put(
                    RawToken(
                        mint=rec.mint, pair_address="", liquidity_usd=rec.reserve_usd,
                        mcap_usd=None, source=source,
                        pool_address=rec.pool_address, dex=rec.dex,
                        quote_mint=rec.quote_mint, base_price_usd=rec.base_price_usd,
                    )
                )
                self.queued += 1

    async def _fetch(self, url: str) -> list["PoolRecord"]:
        """Fetch one feed page; return unique per-mint pool records."""
        try:
            data = await self._http.get_json(
                url, params={"page": 1}, limiter=self._limiter
            )
        except APIError as exc:
            logger.warning("Gecko fetch %s failed: %s", url.rsplit("/", 1)[-1], exc)
            return []
        return _extract_base_pools(data)


@dataclass
class PoolRecord:
    """One mint's deepest-pool state extracted from a Gecko pools response."""
    mint: str
    reserve_usd: Optional[float]
    pool_address: Optional[str] = None
    dex: Optional[str] = None
    quote_mint: Optional[str] = None
    base_price_usd: Optional[float] = None


def _rel_id(rel: dict, key: str) -> Optional[str]:
    """``relationships.<key>.data.id`` with the ``solana_`` chain prefix stripped."""
    node = rel.get(key, {}) if isinstance(rel, dict) else {}
    data = node.get("data", {}) if isinstance(node, dict) else {}
    raw = data.get("id") if isinstance(data, dict) else None
    if not raw or not isinstance(raw, str):
        return None
    return raw.split("solana_", 1)[-1] if raw.startswith("solana_") else raw


def _extract_base_pools(data: Any) -> list[PoolRecord]:
    """Extract per-mint ``PoolRecord``s from a Gecko pools response.

    base_token id is formatted ``solana_<mint>``; the chain prefix is stripped.
    When a mint appears in multiple pools, the largest-reserve pool is kept (the
    deepest pool is where a trade actually fills) and its address / dex / price
    travel with it. Returns [] defensively on any bad shape.
    """
    if not isinstance(data, dict):
        return []
    pools = data.get("data")
    if not isinstance(pools, list):
        return []
    order: list[str] = []
    best: dict[str, PoolRecord] = {}
    for pool in pools:
        if not isinstance(pool, dict):
            continue
        rel = pool.get("relationships", {})
        mint = _rel_id(rel, "base_token")
        if not mint:
            continue
        attr = pool.get("attributes", {}) if isinstance(pool.get("attributes"), dict) else {}
        reserve = _coerce_float(attr.get("reserve_in_usd"))
        rec = PoolRecord(
            mint=mint,
            reserve_usd=reserve,
            pool_address=attr.get("address") if isinstance(attr.get("address"), str) else None,
            dex=_rel_id(rel, "dex"),
            quote_mint=_rel_id(rel, "quote_token"),
            base_price_usd=_coerce_float(attr.get("base_token_price_usd")),
        )
        prev = best.get(mint)
        if prev is None:
            order.append(mint)
            best[mint] = rec
        else:
            # Keep the deepest pool; treat None reserve as shallowest.
            prev_r = prev.reserve_usd if prev.reserve_usd is not None else -1.0
            new_r = reserve if reserve is not None else -1.0
            if new_r > prev_r:
                best[mint] = rec
    return [best[m] for m in order]
