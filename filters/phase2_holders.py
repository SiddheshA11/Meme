"""Phase 2 — Distribution / Insider Supply.

Reads the top-10 holder concentration from the SAME RugCheck report fetched
by phase 1 (cached on the token object — we never call Birdeye or any other
API here). Rejects when the combined top-10 holding exceeds
``cfg.top10_max_pct``.

Cofunding-cluster detection is recorded as a SCORE, never a gate — see
``_cluster_score`` for the rationale.
"""
from __future__ import annotations

import logging
from typing import Any, Optional

from core.http import HTTPClient
from filters.phase1_security import fetch_rugcheck_report
from filters.types import PhaseResult

logger = logging.getLogger(__name__)

# Universal burn / null addresses excluded from concentration. RugCheck's
# free holder objects do NOT carry a reliable LP/locked flag (fields are:
# address, amount, decimals, pct, uiAmount, uiAmountString, owner, insider),
# so v1 only strips well-known burn addresses. This biases concentration
# UPWARD (stricter / safer rejection) rather than letting a disguised LP
# vault slip through; v2 should map AMM vault addresses for exact exclusion.
_BURN_ADDRESSES: frozenset[str] = frozenset({
    "1nc1nerator11111111111111111111111111111111",  # SPL incinerator
    "11111111111111111111111111111111",             # system / null
})


async def check(token: Any, http: HTTPClient, cfg: Any) -> PhaseResult:
    # Reuse phase 1's cached report. If the cache is absent (phase 1 failed
    # or timed out), this fetches independently; if still unavailable we
    # return passed=None.
    report = await fetch_rugcheck_report(token, http, cfg)
    if not isinstance(report, dict):
        return PhaseResult(phase=2, passed=None, reason="no rugcheck data", data={})

    holders = report.get("topHolders")
    if not isinstance(holders, list) or not holders:
        return PhaseResult(
            phase=2,
            passed=None,
            reason="no holder data - retry pending",
            data={"needs_retry": True},
        )

    considered: list[dict] = []
    excluded: list[str] = []
    for h in holders:
        if not isinstance(h, dict):
            continue
        addr = h.get("address") or ""
        owner = h.get("owner") or ""
        if addr in _BURN_ADDRESSES or owner in _BURN_ADDRESSES:
            excluded.append(addr)
            continue
        considered.append(h)

    if not considered:
        return PhaseResult(
            phase=2,
            passed=None,
            reason="no non-burn holders found - retry pending",
            data={"needs_retry": True, "excluded_burn": excluded},
        )

    ranked = sorted(considered, key=_pct, reverse=True)
    top10_pct = sum(_pct(h) for h in ranked[:10])
    cluster_score, cluster_method = _cluster_score(considered)

    data: dict = {
        "top10_pct": top10_pct,
        "holder_count": len(holders),
        "excluded_burn": excluded,
        "cluster_score": cluster_score,
        "cluster_method": cluster_method,
        # --- Recorded-only signals (never gate) for edge analysis ----------
        "top1_pct": _pct(ranked[0]) if ranked else None,
        "top5_pct": sum(_pct(h) for h in ranked[:5]),
        "insider_pct": cluster_score * 100.0,
    }

    if top10_pct > cfg.top10_max_pct:
        return PhaseResult(
            phase=2,
            passed=False,
            reason=f"top-10 hold {top10_pct:.1f}% > {cfg.top10_max_pct:.0f}%",
            data=data,
        )
    return PhaseResult(
        phase=2,
        passed=True,
        reason=f"top-10 hold {top10_pct:.1f}% <= {cfg.top10_max_pct:.0f}%",
        data=data,
    )


def _pct(holder: dict) -> float:
    """Percentage of supply held (RugCheck ``pct`` is 0-100). Missing → 0."""
    try:
        return float(holder.get("pct") or 0.0)
    except (TypeError, ValueError):
        return 0.0


def _cluster_score(holders: list[dict]) -> tuple[float, str]:
    """Crude cofunding-cluster proxy in [0, 1] — recorded, NEVER a gate.

    WHY a score and not a hard gate: real cofunding detection means tracing
    the funding graph (who funded each holder, multi-hop) and clustering
    wallets with a common upstream funder. A naive "same funder, same block"
    rule produces massive false positives because CEX hot wallets batch
    thousands of withdrawals per block — every token bought through Binance
    would look like a coordinated cluster. Proper detection needs multi-hop
    funding-graph traversal we are deliberately NOT building in v1.

    v1 proxy: fraction of considered holders RugCheck flags as ``insider``.
    This is the only same-origin signal the free report exposes. It is a
    placeholder for analysis only and never affects ``passed``. If no holder
    carries an ``insider`` field, we report 0.0 / "not_implemented".
    """
    if not holders or not any("insider" in h for h in holders):
        return 0.0, "not_implemented"
    insiders = sum(1 for h in holders if h.get("insider") is True)
    return insiders / len(holders), "insider_ratio_v1"
