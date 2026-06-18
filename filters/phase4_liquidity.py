"""Phase 4 — Liquidity & Velocity.

Fetches current liquidity (USD) and market cap from DexScreener for the
token's pair (reusing the ingestion parser/endpoint), computes the
liq/mcap ratio, and rejects when the ratio falls below
``cfg.min_liq_mcap_ratio``.

Missing or zero liquidity/mcap → ``passed=None`` (we never divide by zero
and never crash).
"""
from __future__ import annotations

import logging
from typing import Any

from core.http import HTTPClient
from filters.types import PhaseResult
# Multi-source resolver (DexScreener → GeckoTerminal → …).
from ingest.marketdata import MarketUnavailable, resolve_market

logger = logging.getLogger(__name__)


async def check(token: Any, http: HTTPClient, cfg: Any) -> PhaseResult:
    try:
        md = await resolve_market(http, token.mint)
    except MarketUnavailable:
        # Providers unreachable (429/timeout) ≠ no market — couldn't judge.
        return PhaseResult(phase=4, passed=None, reason="providers unreachable", data={})
    if md is None:
        return PhaseResult(phase=4, passed=None, reason="no market data (all sources)", data={})

    liquidity_usd = md.liquidity_usd
    mcap_usd = md.mcap_usd

    data_out: dict = {
        "liquidity_usd": liquidity_usd,
        "mcap_usd": mcap_usd,
        "source": md.source,
        "ratio": None,
    }
    # Recorded-only candidate-quality signals (never gate) for edge analysis.
    ex = md.extra or {}
    data_out.update(ex)
    vol_h24 = ex.get("volume_h24")
    if vol_h24 is not None and liquidity_usd:
        data_out["turnover_h24"] = vol_h24 / liquidity_usd       # volume / liquidity
    if vol_h24 is not None and mcap_usd:
        data_out["vol_mcap_h24"] = vol_h24 / mcap_usd
    b1, s1 = ex.get("buys_h1"), ex.get("sells_h1")
    if b1 is not None and s1 is not None:
        data_out["buy_sell_ratio_h1"] = b1 / s1 if s1 else (b1 if b1 else 0.0)
        data_out["txns_h1"] = b1 + s1

    # Guard against missing/zero values → unknown, never a divide-by-zero.
    if not liquidity_usd or not mcap_usd:
        return PhaseResult(
            phase=4,
            passed=None,
            reason="missing/zero liquidity or mcap",
            data=data_out,
        )

    ratio = liquidity_usd / mcap_usd
    data_out["ratio"] = ratio

    if ratio < cfg.min_liq_mcap_ratio:
        return PhaseResult(
            phase=4,
            passed=False,
            reason=f"liq/mcap {ratio:.3f} < {cfg.min_liq_mcap_ratio}",
            data=data_out,
        )
    return PhaseResult(
        phase=4,
        passed=True,
        reason=f"liq/mcap {ratio:.3f} >= {cfg.min_liq_mcap_ratio}",
        data=data_out,
    )
