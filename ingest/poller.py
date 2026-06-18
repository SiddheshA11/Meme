"""DexScreener ingest poller.

Polls two DexScreener discovery endpoints in parallel to maximise unique
Solana mint coverage per poll cycle, then fetches pair data for each new
mint and pushes ``RawToken`` objects onto an ``asyncio.Queue``.

Discovery sources (polled concurrently, mints deduplicated before queuing):

  /token-profiles/latest/v1   ~21 Solana mints per call, 60 req/min
  /token-boosts/latest/v1     ~27 Solana mints per call, 60 req/min
      Only ~3 overlap → combined yield ~45 unique mints per poll cycle.

Pair fetch (Phase 2):

  /token-pairs/v1/solana/{mint}
      Raw JSON array of all pairs for a mint; we pick highest liquidity.usd.
      Rate limit: ~300 req/min → use 250/min conservatively.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Any, Optional

from core.config import settings
from core.http import APIError, get_client
from core.ratelimit import RateLimiter
from ingest.dedup import Deduplicator

logger = logging.getLogger(__name__)

_PROFILES_URL = "https://api.dexscreener.com/token-profiles/latest/v1"
_BOOSTS_URL   = "https://api.dexscreener.com/token-boosts/latest/v1"
_PAIRS_URL_TMPL = "https://api.dexscreener.com/token-pairs/v1/solana/{mint}"

# Conservative rate limits (module-level so they accumulate correctly across
# the process even if the poller is recreated in tests).
# start_full=False — never let a refilled bucket fire a full-rate burst at the
# provider (the 429-storm trigger, esp. when recover() floods the due-queue).
_DEFAULT_PROFILES_LIMITER = RateLimiter(rate=55, per_seconds=60.0, start_full=False)
_DEFAULT_BOOSTS_LIMITER   = RateLimiter(rate=55, per_seconds=60.0, start_full=False)
_DEFAULT_PAIRS_LIMITER    = RateLimiter(rate=250, per_seconds=60.0, start_full=False)


@dataclass
class RawToken:
    """Minimal token record produced by the poller.

    The ``pool_*`` / ``base_price_usd`` fields are populated only by the
    GeckoTerminal discovery poller, whose payload carries full pool state for
    free (pool address, dex, base price). They let the worker persist a ``pools``
    row so the PoolQuoter can value a fill directly against the native venue for
    tokens Jupiter hasn't indexed. Other sources leave them None.
    """
    mint: str
    pair_address: str
    liquidity_usd: Optional[float]
    mcap_usd: Optional[float]
    source: str = field(default="dexscreener")
    pool_address: Optional[str] = None
    dex: Optional[str] = None
    quote_mint: Optional[str] = None
    base_price_usd: Optional[float] = None


class DexScreenerPoller:
    """Continuously polls DexScreener for new Solana tokens.

    Args:
        queue:            Downstream consumers read from here.
        dedup:            Deduplication tracker (call load_from_db first).
        poll_interval:    Seconds between discovery polls (default 15s).
        profiles_limiter: Override the profiles rate limiter (useful in tests).
        boosts_limiter:   Override the boosts rate limiter (useful in tests).
        pairs_limiter:    Override the pairs rate limiter (useful in tests).
    """

    def __init__(
        self,
        queue: asyncio.Queue,
        dedup: Deduplicator,
        poll_interval: float = 15.0,
        profiles_limiter: Optional[RateLimiter] = None,
        boosts_limiter: Optional[RateLimiter] = None,
        pairs_limiter: Optional[RateLimiter] = None,
    ) -> None:
        self._queue = queue
        self._dedup = dedup
        self._poll_interval = poll_interval
        self._profiles_limiter = profiles_limiter or _DEFAULT_PROFILES_LIMITER
        self._boosts_limiter   = boosts_limiter   or _DEFAULT_BOOSTS_LIMITER
        self._pairs_limiter    = pairs_limiter     or _DEFAULT_PAIRS_LIMITER
        self._http = get_client()

    async def run(self, stop: asyncio.Event) -> None:
        """Main loop. Runs until ``stop`` is set."""
        logger.info(
            "DexScreener poller started (interval=%.0fs, known=%d)",
            self._poll_interval,
            self._dedup.seen_count,
        )
        while not stop.is_set():
            try:
                await self._poll_once()
            except Exception as exc:  # noqa: BLE001
                logger.error("Unhandled poll error: %s", exc)
            try:
                await asyncio.wait_for(stop.wait(), timeout=self._poll_interval)
            except asyncio.TimeoutError:
                pass
        logger.info("DexScreener poller stopped")

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    async def _poll_once(self) -> None:
        """One poll cycle: fetch profiles + boosts in parallel → fan out pair lookups.

        Both discovery endpoints are fetched concurrently; mints are merged and
        deduplicated before the pair-lookup fan-out so each mint is only fetched once.
        """
        profiles_data, boosts_data = await asyncio.gather(
            self._fetch_discovery(_PROFILES_URL, self._profiles_limiter, "profiles"),
            self._fetch_discovery(_BOOSTS_URL,   self._boosts_limiter,   "boosts"),
        )
        # Merge and deduplicate at the mint level (order-preserving).
        seen_this_poll: set[str] = set()
        solana_mints: list[str] = []
        for mint in _extract_solana_mints(profiles_data) + _extract_solana_mints(boosts_data):
            if mint not in seen_this_poll:
                seen_this_poll.add(mint)
                solana_mints.append(mint)

        if not solana_mints:
            return
        # Fan out: all pair lookups run concurrently (each awaits the limiter).
        results = await asyncio.gather(
            *[self._process_mint(mint) for mint in solana_mints],
            return_exceptions=True,
        )
        for r in results:
            if isinstance(r, Exception):
                logger.warning("Exception during pair lookup: %s", r)

    async def _fetch_discovery(
        self, url: str, limiter: "RateLimiter", label: str
    ) -> list[Any]:
        """Fetch a discovery endpoint (profiles or boosts). Returns [] on any error."""
        try:
            data = await self._http.get_json(url, limiter=limiter)
        except APIError as exc:
            logger.warning("%s fetch failed: %s", label, exc)
            return []
        if not isinstance(data, list):
            logger.warning("%s endpoint returned unexpected type %s", label, type(data).__name__)
            return []
        return data

    async def _process_mint(self, mint: str) -> None:
        """Fetch pair data for a single mint and push to queue if new."""
        if self._dedup.is_seen(mint):
            return  # silently drop duplicates
        token = await self._fetch_best_pair(mint)
        if token is None:
            return
        self._dedup.mark_seen(mint)
        await self._queue.put(token)
        logger.debug(
            "Queued %s…%s pair=%s liq=%.0f mcap=%s",
            mint[:6], mint[-4:],
            token.pair_address[:8],
            token.liquidity_usd or 0.0,
            f"{token.mcap_usd:.0f}" if token.mcap_usd is not None else "n/a",
        )

    async def _fetch_best_pair(self, mint: str) -> Optional[RawToken]:
        """Fetch the pairs array for ``mint`` and return the highest-liquidity pair.

        Returns None (with a warning) when:
        - The HTTP call fails.
        - The response is not a list or is empty.
        - No pair has a ``pairAddress``.
        - Any required field cannot be parsed.
        """
        url = _PAIRS_URL_TMPL.format(mint=mint)
        try:
            data = await self._http.get_json(url, limiter=self._pairs_limiter)
        except APIError as exc:
            logger.warning("Pair lookup failed for %s: %s", mint, exc)
            return None

        if not isinstance(data, list):
            logger.warning(
                "Pair lookup for %s: unexpected response type %s",
                mint, type(data).__name__,
            )
            return None
        if not data:
            logger.warning("Pair lookup for %s: empty array", mint)
            return None

        # Filter to confirmed Solana pairs with a pair address.
        valid: list[dict] = []
        for item in data:
            if not isinstance(item, dict):
                continue
            if item.get("chainId") != "solana":
                continue
            if not item.get("pairAddress"):
                continue
            valid.append(item)

        if not valid:
            logger.warning("No valid Solana pair found for mint %s", mint)
            return None

        # Pick pair with highest liquidity.usd (treat missing as 0).
        best = max(valid, key=_liq_usd)

        pair_address: Optional[str] = best.get("pairAddress")
        if not pair_address:  # redundant but defensive
            logger.warning("Best pair for %s has no pairAddress", mint)
            return None

        liquidity_usd = _safe_float(best, "liquidity", "usd")
        if liquidity_usd is None:
            logger.warning("Missing liquidity.usd for pair %s (mint %s)", pair_address, mint)

        mcap_usd = _safe_top_float(best, "marketCap")
        # fdv is a fallback when marketCap is absent (common for brand-new tokens)
        if mcap_usd is None:
            mcap_usd = _safe_top_float(best, "fdv")
            if mcap_usd is not None:
                logger.debug("Using fdv as mcap fallback for mint %s", mint)

        return RawToken(
            mint=mint,
            pair_address=pair_address,
            liquidity_usd=liquidity_usd,
            mcap_usd=mcap_usd,
        )


# ------------------------------------------------------------------
# Pure helper functions (easy to unit-test without the class)
# ------------------------------------------------------------------

def _extract_solana_mints(profiles: list[Any]) -> list[str]:
    """Return unique Solana tokenAddress values from a profiles response."""
    seen: set[str] = set()
    out: list[str] = []
    for item in profiles:
        if not isinstance(item, dict):
            continue
        if item.get("chainId") != "solana":
            continue
        mint = item.get("tokenAddress")
        if mint and isinstance(mint, str) and mint not in seen:
            seen.add(mint)
            out.append(mint)
    return out


def _liq_usd(pair: dict) -> float:
    """Comparable liquidity value for sorting. Missing → 0.0."""
    try:
        v = pair.get("liquidity", {})
        if isinstance(v, dict):
            return float(v.get("usd") or 0)
    except (TypeError, ValueError):
        pass
    return 0.0


def _safe_float(obj: dict, *keys: str) -> Optional[float]:
    """Drill into nested dict by keys and return float, or None on any failure."""
    cur: Any = obj
    for k in keys:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(k)
    if cur is None:
        return None
    try:
        return float(cur)
    except (TypeError, ValueError):
        return None


def _safe_top_float(obj: dict, key: str) -> Optional[float]:
    """Return float value of a top-level key, or None if absent/unparseable."""
    val = obj.get(key)
    if val is None:
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None
