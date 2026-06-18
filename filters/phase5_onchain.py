"""Phase 5 — On-chain signals. GATES on holder count; records the rest.

Promoted from recorded-only to a gate after edge analysis showed on-chain
holder count is the single strongest winner predictor (winner median ~54
holders vs ~7 for dumpers). The gate passes a token only if it has at least
``cfg.min_onchain_holders`` holders at detection.

ALL on-chain signals (holder count, top-10/top-1 concentration) are still
stored in ``data`` regardless of the pass/fail verdict — so backtest.py /
gateedge.py keep tracking them and we can recalibrate the threshold (or
revert by setting it to 0) without losing any data.

Sources (no API key required):
  Holder count  — Solscan public API
  Concentration — standard Solana mainnet RPC

Tri-state ``passed``:
  None  — no holder data available (token not yet indexed on Solscan)
  False — holders below the floor
  True  — holders at or above the floor
"""
from __future__ import annotations

import logging
from typing import Any

from core.http import HTTPClient
from filters.types import PhaseResult
from ingest.helius import onchain_signals

logger = logging.getLogger(__name__)


async def check(token: Any, http: HTTPClient, cfg: Any) -> PhaseResult:
    if not getattr(cfg, "helius_enabled", True):
        return PhaseResult(phase=5, passed=None, reason="on-chain signals disabled", data={})
    # Budgeted-enrichment mode (default): do NOT call the RPC per-token here —
    # that's what blew the free tier on day 1 (~9k tokens/day × heavy calls). The
    # candidate-gated, daily-capped worker step does one enrichment per candidate.
    # Set ONCHAIN_ENRICH_IN_WATERFALL=true to restore per-token P5 RPC (tests do).
    if not getattr(cfg, "onchain_enrich_in_waterfall", False):
        return PhaseResult(phase=5, passed=None,
                           reason="deferred to budgeted enrichment", data={})
    signals = await onchain_signals(http, token.mint, cfg)
    holders = signals.get("onchain_holder_count")
    if holders is None:
        # No holder data → can't judge; still record whatever signals we got.
        return PhaseResult(phase=5, passed=None, reason="no on-chain holder data", data=signals)

    floor = getattr(cfg, "min_onchain_holders", 0)
    if holders >= floor:
        return PhaseResult(phase=5, passed=True,
                           reason=f"{holders} holders >= {floor}", data=signals)
    return PhaseResult(phase=5, passed=False,
                       reason=f"{holders} holders < {floor}", data=signals)
