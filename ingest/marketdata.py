"""Multi-source market-data resolver.

A single mint's price / liquidity / market-cap is resolved by trying several
providers in order and returning the first usable answer. This is what keeps
the scanner from recording false "delisted" rows: if a token trades *anywhere*
that any provider indexes, we get real numbers instead of None.

Providers (in priority order):

  1. DexScreener  /token-pairs/v1/solana/{mint}   — primary, 250/min budget.
  2. GeckoTerminal /networks/solana/tokens/{mint} — free, no key, ~30/min.
     Only queried when DexScreener returns nothing, so its tight rate limit
     is rarely approached.

Returns ``None`` only when EVERY provider lacks the token — that is the real
"not tradeable anywhere" signal (genuine delisting / pre-DEX bonding curve).

Adding another source (Birdeye, Helius, Jupiter) is a single entry in
``_PROVIDERS`` plus one async fn returning a ``MarketData`` or ``None``.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Optional

from core.http import APIError, HTTPClient
from core.ratelimit import RateLimiter
from ingest.poller import (
    _DEFAULT_PAIRS_LIMITER,
    _PAIRS_URL_TMPL,
    _liq_usd,
    _safe_float,
    _safe_top_float,
)

logger = logging.getLogger(__name__)


class MarketUnavailable(Exception):
    """Raised when NO provider could be reached (all hit 429/5xx/timeout) and
    none returned usable data — i.e. we genuinely *couldn't judge* the market.

    This is distinct from ``resolve_market`` returning ``None``, which means a
    provider was reached and authoritatively reported the token absent (real
    delisting / pre-DEX). Callers MUST NOT treat this as a delisting — doing so
    fabricates price=0 "deaths" out of transient API failures (the false-delist
    bug). The forward tracker skips the snapshot; gating phases record
    ``passed=None`` (couldn't judge), consistent with the tri-state philosophy.
    """


def _is_transient(exc: APIError) -> bool:
    """A provider failure we could not get past — NOT an authoritative 'absent'.

    429 / any 5xx / timeout / connection error are transient (couldn't judge).
    Other 4xx (e.g. 404 not-found, 400 bad mint) are authoritative absent votes.
    """
    return exc.status is None or exc.status == 429 or exc.status >= 500


_GECKO_URL_TMPL = "https://api.geckoterminal.com/api/v2/networks/solana/tokens/{mint}"
_GECKO_POOLS_URL_TMPL = "https://api.geckoterminal.com/api/v2/networks/solana/tokens/{mint}/pools"
# GeckoTerminal free tier is ~30 req/min. We pace at ~24/min with a SMALL burst
# (rate=2 per 5s) rather than one 25-token bucket: the big bucket let 25 requests
# fire instantly on startup / after any idle gap, and Gecko 429s bursts even when
# the per-minute average is legal (this was the real cause of the 429 storms,
# worsened by recover() reloading thousands of due checks at once). Shared by every
# Gecko consumer (resolver fallback, discovery poller, pools lookup).
_GECKO_LIMITER = RateLimiter(rate=2, per_seconds=5.0, start_full=False)


@dataclass
class MarketData:
    """Resolved market snapshot for one mint.

    ``extra`` carries recorded-only signal fields each provider can fill —
    volume, buy/sell counts, price momentum, pair age — used by phase 4 to
    persist candidate-quality signals for later edge analysis.
    """
    price_usd: Optional[float]
    liquidity_usd: Optional[float]
    mcap_usd: Optional[float]
    source: str  # which provider answered
    extra: dict = field(default_factory=dict)

    def is_usable(self) -> bool:
        """A result is usable if it has at least a positive price."""
        return self.price_usd is not None and self.price_usd > 0


# ---------------------------------------------------------------------------
# Provider 1: DexScreener
# ---------------------------------------------------------------------------

async def _from_dexscreener(http: HTTPClient, mint: str) -> Optional[MarketData]:
    url = _PAIRS_URL_TMPL.format(mint=mint)
    try:
        data = await http.get_json(url, limiter=_DEFAULT_PAIRS_LIMITER)
    except APIError as exc:
        if _is_transient(exc):
            raise  # couldn't judge — let resolve_market decide, do NOT vote absent
        logger.debug("DexScreener absent for %s: %s", mint, exc)
        return None
    if not isinstance(data, list) or not data:
        return None
    valid = [
        p for p in data
        if isinstance(p, dict) and p.get("chainId") == "solana" and p.get("pairAddress")
    ]
    if not valid:
        return None
    best = max(valid, key=_liq_usd)
    mcap = _safe_top_float(best, "marketCap") or _safe_top_float(best, "fdv")
    return MarketData(
        price_usd=_safe_top_float(best, "priceUsd"),
        liquidity_usd=_safe_float(best, "liquidity", "usd"),
        mcap_usd=mcap,
        source="dexscreener",
        extra=_dex_signals(best),
    )


# DexScreener's MULTI-token endpoint: up to 30 mints in one call, 250/min budget.
# Distinct from the single ``token-pairs`` URL — this returns a flat list of pairs
# across every requested mint. Batching the forward tracker through this is what
# lets it resolve the DexScreener-indexed majority in a couple of calls instead of
# one-call-per-check, so those checks stop queuing behind the tight Gecko limiter.
_DEX_BATCH_URL = "https://api.dexscreener.com/tokens/v1/solana/{mints}"
_DEX_BATCH_SIZE = 30


async def resolve_markets_batch(
    http: HTTPClient, mints: list[str]
) -> dict[str, MarketData]:
    """Resolve many mints in one shot via DexScreener's batch endpoint.

    Returns ``{mint: MarketData}`` for every mint DexScreener returned usable
    data for (deepest-liquidity pair per mint). Mints absent from the result are
    simply not in the dict — the caller falls back to a full single-mint resolve
    (DexScreener+Gecko) for those, which is the correct path for fresh tokens
    DexScreener hasn't indexed yet (and preserves the no-false-delist semantics).

    A failed chunk (429/5xx) is skipped silently: its mints just become misses
    and take the fallback path. We never raise — partial results are useful.
    """
    out: dict[str, MarketData] = {}
    for i in range(0, len(mints), _DEX_BATCH_SIZE):
        chunk = mints[i:i + _DEX_BATCH_SIZE]
        url = _DEX_BATCH_URL.format(mints=",".join(chunk))
        try:
            data = await http.get_json(url, limiter=_DEFAULT_PAIRS_LIMITER)
        except APIError as exc:
            logger.debug("DexScreener batch miss (%d mints): %s", len(chunk), exc)
            continue
        if not isinstance(data, list):
            continue
        best: dict[str, dict] = {}
        for pair in data:
            if not isinstance(pair, dict):
                continue
            if pair.get("chainId") != "solana" or not pair.get("pairAddress"):
                continue
            bt = pair.get("baseToken")
            mint = bt.get("address") if isinstance(bt, dict) else None
            if not mint:
                continue
            prev = best.get(mint)
            if prev is None or _liq_usd(pair) > _liq_usd(prev):
                best[mint] = pair
        for mint, pair in best.items():
            mcap = _safe_top_float(pair, "marketCap") or _safe_top_float(pair, "fdv")
            md = MarketData(
                price_usd=_safe_top_float(pair, "priceUsd"),
                liquidity_usd=_safe_float(pair, "liquidity", "usd"),
                mcap_usd=mcap,
                source="dexscreener",
                extra=_dex_signals(pair),
            )
            if md.is_usable():
                out[mint] = md
    return out


def _dex_signals(pair: dict) -> dict:
    """Recorded-only signals from a DexScreener pair (no extra API call)."""
    import time as _t
    vol = pair.get("volume") if isinstance(pair.get("volume"), dict) else {}
    txns = pair.get("txns") if isinstance(pair.get("txns"), dict) else {}
    chg = pair.get("priceChange") if isinstance(pair.get("priceChange"), dict) else {}

    def _txn(window: str, side: str) -> Optional[float]:
        w = txns.get(window) if isinstance(txns.get(window), dict) else {}
        return _coerce_float(w.get(side))

    created_ms = _coerce_float(pair.get("pairCreatedAt"))
    age_min = (_t.time() - created_ms / 1000.0) / 60.0 if created_ms else None
    return {
        "volume_m5": _coerce_float(vol.get("m5")),
        "volume_h1": _coerce_float(vol.get("h1")),
        "volume_h24": _coerce_float(vol.get("h24")),
        "buys_h1": _txn("h1", "buys"),
        "sells_h1": _txn("h1", "sells"),
        "buys_m5": _txn("m5", "buys"),
        "sells_m5": _txn("m5", "sells"),
        "price_change_m5": _coerce_float(chg.get("m5")),
        "price_change_h1": _coerce_float(chg.get("h1")),
        "price_change_h24": _coerce_float(chg.get("h24")),
        "pair_age_min": age_min,
    }


# ---------------------------------------------------------------------------
# Provider 2: GeckoTerminal (free, no key)
# ---------------------------------------------------------------------------

async def _from_geckoterminal(http: HTTPClient, mint: str) -> Optional[MarketData]:
    url = _GECKO_URL_TMPL.format(mint=mint)
    try:
        data = await http.get_json(url, limiter=_GECKO_LIMITER)
    except APIError as exc:
        if _is_transient(exc):
            raise  # couldn't judge — let resolve_market decide, do NOT vote absent
        logger.debug("GeckoTerminal absent for %s: %s", mint, exc)
        return None
    if not isinstance(data, dict):
        return None
    attr = data.get("data", {}).get("attributes", {}) if isinstance(data.get("data"), dict) else {}
    if not attr:
        return None
    price = _coerce_float(attr.get("price_usd"))
    mcap = _coerce_float(attr.get("market_cap_usd")) or _coerce_float(attr.get("fdv_usd"))
    liq = _coerce_float(attr.get("total_reserve_in_usd"))
    if price is None:
        return None
    return MarketData(price_usd=price, liquidity_usd=liq, mcap_usd=mcap, source="geckoterminal")


async def pool_liquidity(http: HTTPClient, mint: str) -> Optional[float]:
    """Deepest pool's reserve (USD) for ``mint`` via GeckoTerminal's pools endpoint.

    This is the ONLY source of liquidity for Meteora dynamic-bonding-curve pairs
    (``dexId=meteoradbc``): DexScreener returns price-but-no-``liquidity`` for them,
    and the token-level ``total_reserve_in_usd`` aggregate is null while a pool is
    fresh. The per-pool ``reserve_in_usd`` is populated though — return the max
    across pools (the deepest pool is where a fill actually lands).

    Costs one Gecko call against the shared budget, so callers gate it to T0 only.
    Returns None when no pool has a positive reserve (genuinely uncapturable).
    """
    url = _GECKO_POOLS_URL_TMPL.format(mint=mint)
    try:
        data = await http.get_json(url, limiter=_GECKO_LIMITER)
    except APIError as exc:
        logger.debug("Gecko pools miss for %s: %s", mint, exc)
        return None
    pools = data.get("data") if isinstance(data, dict) else None
    if not isinstance(pools, list):
        return None
    best: Optional[float] = None
    for pool in pools:
        attr = pool.get("attributes", {}) if isinstance(pool, dict) else {}
        reserve = _coerce_float(attr.get("reserve_in_usd")) if isinstance(attr, dict) else None
        if reserve is not None and reserve > 0 and (best is None or reserve > best):
            best = reserve
    return best


# Ordered provider chain. First usable result wins.
_PROVIDERS: list[Callable[[HTTPClient, str], Awaitable[Optional[MarketData]]]] = [
    _from_dexscreener,
    _from_geckoterminal,
]


async def resolve_market(http: HTTPClient, mint: str) -> Optional[MarketData]:
    """Resolve market data for ``mint`` across all providers.

    Returns the first provider's usable result (positive price). Returns ``None``
    only when a provider was REACHED and authoritatively reported the token
    absent (genuinely not tradeable anywhere — a real delisting signal).

    Raises ``MarketUnavailable`` when no provider returned usable data AND at
    least one provider could not be reached (429/5xx/timeout). This keeps a
    transient API failure from masquerading as a delisting — callers must treat
    it as "couldn't judge", never as a price=0 death.
    """
    first_nonempty: Optional[MarketData] = None
    transient_error = False
    for provider in _PROVIDERS:
        try:
            result = await provider(http, mint)
        except APIError as exc:
            transient_error = True
            logger.debug("Provider transient error for %s: %s", mint, exc)
            continue
        if result is None:
            continue
        if result.is_usable():
            if result.source != "dexscreener":
                logger.info("Resolved %s…%s via %s (DexScreener missed)",
                            mint[:6], mint[-4:], result.source)
            return result
        # Remember a non-usable hit (e.g. price present but 0) as last resort.
        first_nonempty = first_nonempty or result
    if first_nonempty is not None:
        return first_nonempty
    if transient_error:
        # Nothing usable and at least one provider unreachable → couldn't judge.
        raise MarketUnavailable(mint)
    return None


def _coerce_float(val: object) -> Optional[float]:
    if val is None:
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None
