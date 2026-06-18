"""Jupiter quote client — real routes & price impact, no wallet, no chain.

Shadow trading values every fill with a live Jupiter quote: how many tokens
$X actually buys (entry), and what the held tokens are worth right now if dumped
(marks + exits). This is the highest-fidelity fill model available without
submitting a transaction — it reflects the real aggregated route and price
impact across every AMM Jupiter indexes, not a constant-product approximation.

Keyless via the public ``lite-api.jup.ag`` tier (no API key needed). All amounts
are RAW integer units; we never need a token's decimals because every position
round-trips the same raw amount it bought.

A missing route (the token isn't tradeable through Jupiter) surfaces as ``None``
— itself a useful signal: it tells us which discovered tokens we could actually
trade live, before we ever wire up a wallet.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Optional
from urllib.parse import urlencode

from core.http import APIError, HTTPClient
from core.ratelimit import RateLimiter

logger = logging.getLogger(__name__)

# USDC is the quote asset for sizing trades in dollars (6 decimals).
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDC_DECIMALS = 6
_USDC_UNIT = 10 ** USDC_DECIMALS

# Keyless tier is modestly rate-limited; pace conservatively with no startup
# burst (mirrors the external-API limiter convention elsewhere in the codebase).
_JUP_LIMITER = RateLimiter(rate=2, per_seconds=2.0, start_full=False)
# With an API key the keyed host (api.jup.ag) allows much higher throughput, so
# marks/entries stop starving each other (and free the budget for the exec gate).
_JUP_KEYED_LIMITER = RateLimiter(rate=12, per_seconds=1.0, start_full=False)


def keyed(url: str) -> str:
    """Swap the keyless host for the keyed one (used when an API key is set)."""
    return url.replace("lite-api.jup.ag", "api.jup.ag")


@dataclass
class Quote:
    """A resolved Jupiter quote (one direction)."""
    out_amount: int            # raw units of the output mint
    price_impact_pct: float    # route price impact, percent
    route_label: str           # first AMM label in the route (for display)


class JupiterQuoter:
    """Fetches buy/sell quotes from Jupiter's keyless quote API."""

    def __init__(
        self,
        http: HTTPClient,
        base_url: str = "https://lite-api.jup.ag/swap/v1/quote",
        slippage_bps: int = 100,
        api_key: str = "",
    ) -> None:
        self._http = http
        self._slippage_bps = slippage_bps
        api_key = (api_key or "").strip()
        self._base = keyed(base_url) if api_key else base_url
        self._headers = {"x-api-key": api_key} if api_key else None
        self._limiter = _JUP_KEYED_LIMITER if api_key else _JUP_LIMITER

    async def _quote(self, input_mint: str, output_mint: str, amount_raw: int) -> Optional[Quote]:
        if amount_raw <= 0:
            return None
        url = f"{self._base}?" + urlencode({
            "inputMint": input_mint,
            "outputMint": output_mint,
            "amount": amount_raw,
            "slippageBps": self._slippage_bps,
            "restrictIntermediateTokens": "true",
        })
        try:
            data = await self._http.get_json(url, limiter=self._limiter, headers=self._headers)
        except APIError as exc:
            # 400/404 = genuinely no route for this pair/size → None (caller
            # can start the no-route timeout or retry queue).
            # 429/5xx/timeout = transient: re-raise so callers that need mark-
            # to-market can distinguish "skip this poll" from "token is dead".
            if exc.status in (400, 404):
                logger.debug("Jupiter no route %s→%s: %s", input_mint[:4], output_mint[:4], exc)
                return None
            logger.debug("Jupiter transient error %s→%s: %s", input_mint[:4], output_mint[:4], exc)
            raise
        return _parse_quote(data)

    async def buy(self, mint: str, usd: float) -> Optional[Quote]:
        """How many raw ``mint`` tokens ``usd`` dollars buys right now.

        Transient errors (429/5xx) are caught and collapsed to None — the
        entry retry-queue handles the back-off, same as a genuine no-route.
        """
        try:
            return await self._quote(USDC_MINT, mint, int(round(usd * _USDC_UNIT)))
        except APIError:
            return None

    async def sell_value_usd(self, mint: str, token_amount_raw: int) -> Optional[float]:
        """USD received for selling ``token_amount_raw`` of ``mint`` right now."""
        q = await self._quote(mint, USDC_MINT, int(token_amount_raw))
        return q.out_amount / _USDC_UNIT if q is not None else None


def _parse_quote(data: Any) -> Optional[Quote]:
    """Extract the fields we need from a Jupiter quote payload, defensively."""
    if not isinstance(data, dict):
        return None
    out = data.get("outAmount")
    if out is None:
        return None
    try:
        out_amount = int(out)
    except (TypeError, ValueError):
        return None
    if out_amount <= 0:
        return None
    try:
        impact = abs(float(data.get("priceImpactPct") or 0.0)) * 100.0
    except (TypeError, ValueError):
        impact = 0.0
    label = ""
    plan = data.get("routePlan")
    if isinstance(plan, list) and plan:
        info = plan[0].get("swapInfo") if isinstance(plan[0], dict) else None
        if isinstance(info, dict):
            label = str(info.get("label") or "")
    return Quote(out_amount=out_amount, price_impact_pct=impact, route_label=label)
