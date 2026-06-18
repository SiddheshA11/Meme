"""Phase 3 — Smart Money (v1 STUB — always returns passed=None).

WHY THIS IS A STUB IN v1
------------------------
The smart-money wallet list does not exist yet. It will be mined OFFLINE
from observed winners by a separate script: once tokens have accumulated
forward returns, we identify the wallets that bought eventual winners early
and below a market-cap ceiling, and persist that set. Only then can this
phase evaluate "did >= N smart-money wallets buy below $100k MC?".

We deliberately do NOT attempt this in real time because free-tier APIs
cannot reliably reconstruct the set of "buyers below $100k MC" at T+0:
- DexScreener gives aggregate txn counts, not per-wallet buyer identities.
- Reconstructing early buyers needs full transaction history per pool, which
  is paid/rate-limited and racy at launch.
So smart-money is deferred to offline, outcome-based mining.

In v1 ``check`` ALWAYS returns ``passed=None`` and calls no API. The real
logic lives in ``_check_against_list`` below — fully implemented but
currently unreached. Flipping v1→v2 is a one-line change in ``check``:
load the mined set into ``SMART_MONEY_SET`` and return
``_check_against_list(buyers, SMART_MONEY_SET, cfg.smart_money_mc_ceiling)``.
"""
from __future__ import annotations

from typing import Any

from core.config import settings
from core.http import HTTPClient
from filters.types import PhaseResult

# Populated offline in v2 from outcome-based mining. Empty in v1.
SMART_MONEY_SET: set[str] = set()


async def check(token: Any, http: HTTPClient, cfg: Any) -> PhaseResult:
    # TODO(v2): once SMART_MONEY_SET is mined and a buyers feed exists:
    #   buyers = await _fetch_early_buyers(token, http)
    #   return _check_against_list(buyers, SMART_MONEY_SET, cfg.smart_money_mc_ceiling)
    return PhaseResult(phase=3, passed=None, reason="no smart money list yet", data={})


def _check_against_list(
    buyers: list[dict],
    smart_set: set[str],
    mc_ceiling: float,
) -> PhaseResult:
    """Evaluate how many distinct smart-money wallets bought below ``mc_ceiling``.

    Fully implemented for v2; currently unreached (see module docstring).

    Args:
        buyers:     Early-buyer records, each ``{"address": str,
                    "mcap_at_buy": float | None}``.
        smart_set:  Mined set of smart-money wallet addresses.
        mc_ceiling: Only count buys made while MC was at/below this (USD).

    A buyer counts only if it is in ``smart_set`` AND its buy occurred at or
    below ``mc_ceiling``. The pass threshold is ``settings.min_smart_money``
    (kept off the signature so flipping the stub stays a one-liner).
    """
    qualifying: set[str] = set()
    for b in buyers:
        addr = b.get("address")
        mc = b.get("mcap_at_buy")
        if addr in smart_set and mc is not None and mc <= mc_ceiling:
            qualifying.add(addr)

    count = len(qualifying)
    passed = count >= settings.min_smart_money
    return PhaseResult(
        phase=3,
        passed=passed,
        reason=f"{count} smart-money buyers <= ${mc_ceiling:.0f} MC "
               f"(need {settings.min_smart_money})",
        data={"smart_count": count, "qualifying": sorted(qualifying)},
    )
