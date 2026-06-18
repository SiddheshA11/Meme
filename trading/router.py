"""Execution router — Jupiter when it can route, the native pool when it can't.

The single seam the ShadowTrader trades through. It unifies two quoters with
deliberately different strengths:

  * ``JupiterQuoter`` — real aggregated route + price impact across every AMM
    Jupiter indexes. Highest fidelity, but blind to fresh pools for ~2-10 min.
  * ``PoolQuoter`` — values a fill directly against the native AMM reserves the
    moment we discover the pool. Covers the ~85% "no route" tail that was
    bleeding candidates, at constant-product fidelity.

ENTRY (``buy``): try Jupiter first (best fidelity); on a genuine no-route, fall
back to the pool. The resulting ``Quote.route_label`` records which venue filled
("pool:<dex>" vs an AMM label) — this is the position's permanent venue tag.

MARK/EXIT (``sell_value_usd``): **must** use the SAME venue that opened the
position, because the two quoters speak different raw-unit scales (Jupiter = real
token decimals; pool = a synthetic 1e6 scale). Mixing them would value a fill
against the wrong basis. The router dispatches on the position's ``route_label``
— never silently crosses venues mid-position.
"""
from __future__ import annotations

import logging
from typing import Optional

from core.http import APIError
from trading.jupiter import JupiterQuoter, Quote
from trading.poolquote import PoolQuoter

logger = logging.getLogger(__name__)


def is_pool_route(route_label: Optional[str]) -> bool:
    """Whether a position's route label says it was opened on the native pool."""
    return bool(route_label) and route_label.startswith("pool:")


class RouterQuoter:
    """Jupiter-first quoter with a native-pool fallback for unindexed tokens."""

    def __init__(self, jupiter: JupiterQuoter, pool: PoolQuoter) -> None:
        self._jup = jupiter
        self._pool = pool

    async def buy(self, mint: str, usd: float) -> Optional[Quote]:
        """Quote an entry: Jupiter if it can route, else the native pool.

        ``JupiterQuoter.buy`` already collapses transient errors to None, so a
        None here means "Jupiter can't fill" (no route or transient) — either
        way the pool is the right next try for a fresh token.
        """
        q = await self._jup.buy(mint, usd)
        if q is not None:
            return q
        q = await self._pool.buy(mint, usd)
        if q is not None:
            logger.debug("Router: %s…%s filled via %s (Jupiter no route)",
                         mint[:4], mint[-4:], q.route_label)
        return q

    async def sell_value_usd(
        self, mint: str, token_amount_raw: int, route_label: Optional[str] = None
    ) -> Optional[float]:
        """Mark/exit value — dispatched to the venue that OPENED the position.

        Crossing venues is unsafe (incompatible raw-unit scales), so we never
        fall back across them here. A pool-opened position always marks via the
        pool (which always has a price). A Jupiter-opened position marks via
        Jupiter and may raise ``APIError`` on a transient outage — propagated so
        the caller skips the tick, exactly as before.
        """
        if is_pool_route(route_label):
            return await self._pool.sell_value_usd(mint, token_amount_raw)
        return await self._jup.sell_value_usd(mint, token_amount_raw)
