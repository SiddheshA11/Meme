"""Direct-venue quoter — values fills against the native AMM pool, no Jupiter.

The Jupiter aggregator doesn't index fresh Meteora-DBC / pump.fun pools for the
first ~2-10 minutes of their life — exactly the window we want to trade. Funnel
analysis showed ~85% of P4 candidates die as "no route" purely because Jupiter
hasn't seen the pool yet, even though the token is trading *right now* on its
native venue.

This quoter closes that gap WITHOUT submitting a transaction (still paper): it
values a fill from the pool's price + reserve using the same constant-product
slippage model the offline validator and tradesim already trust
(``validate.slippage_fill``). Pool state is captured for free from the
GeckoTerminal discovery payload (``storage.db.upsert_pool``); the mark path
reads the freshest forward-tracker snapshot so a position tracks price movement
with zero extra quote calls.

Interface mirrors ``JupiterQuoter`` exactly (``buy`` / ``sell_value_usd``
returning a ``Quote`` / float-or-None) so it drops into ``RouterQuoter`` and the
``ShadowTrader`` with no special-casing.

Raw-unit convention: token decimals are irrelevant to a paper round-trip — the
position buys and sells the SAME synthetic raw amount, so the P&L ratio is exact
regardless of scale. ``buy`` mints ``whole_tokens * _RAW_SCALE`` raw units (where
whole_tokens = usd / slipped_buy_price); ``sell_value_usd`` inverts that exactly.
The only invariant that matters is that both legs price off the same basis — they
do, via ``latest_price_liq`` / the captured pool row.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Optional

from storage import db
from ingest.poolstate import PoolStateReader
from trading.jupiter import Quote
from validate import slippage_fill

logger = logging.getLogger(__name__)

# Synthetic raw-unit scale (see module docstring): tokens_bought is stored as an
# integer, so we scale whole-token counts by this constant to keep precision.
# Decimals cancel on the round-trip, so the exact value is immaterial.
_RAW_SCALE = 1_000_000


@dataclass
class _PoolState:
    price: float
    reserve: Optional[float]
    dex: Optional[str]
    live: bool = False   # True when priced from current chain state, not a snapshot


class PoolQuoter:
    """Quotes buys/sells from captured/observed AMM pool state (no aggregator).

    Args:
        db_path: optional DB path override (tests).
        min_reserve_usd: pools shallower than this are treated as unquotable for
            a BUY (None / no route) — a sub-$1 reserve is noise, not tradeable.
        state_reader: optional live-reserve reader (``PoolStateReader``). When set
            and enabled, buys/marks price off CURRENT chain reserves instead of the
            (1–5 min stale) discovery snapshot — the #1 paper→live realism fix. When
            None or disabled, behaviour is exactly the prior snapshot-based pricing.
    """

    def __init__(
        self,
        db_path: Optional[str] = None,
        min_reserve_usd: float = 1.0,
        state_reader: Optional[PoolStateReader] = None,
        min_sell_liq_usd: float = 100.0,
    ) -> None:
        self._db_path = db_path
        self._min_reserve = float(min_reserve_usd)
        self._reader = state_reader
        # Below this KNOWN liquidity a position can't be sold → mark refuses (None)
        # instead of valuing the bag at its frozen last price (the rug phantom).
        self._min_sell_liq = float(min_sell_liq_usd)

    async def buy(self, mint: str, usd: float) -> Optional[Quote]:
        """How many synthetic raw units ``usd`` buys against the native pool.

        Returns None when we have no usable pool price, or the reserve is below
        ``min_reserve`` (can't responsibly value a fill) — the caller treats that
        exactly like a Jupiter no-route (queues a retry / skips).
        """
        if usd <= 0:
            return None
        st = await self._state(mint)
        if st is None or st.reserve is None or st.reserve < self._min_reserve:
            return None
        buy_price = slippage_fill(st.price, st.reserve, usd, "buy")
        if buy_price is None or buy_price <= 0:
            return None
        whole_tokens = usd / buy_price
        out_amount = int(round(whole_tokens * _RAW_SCALE))
        if out_amount <= 0:
            return None
        impact = usd / (st.reserve + usd) * 100.0
        return Quote(out_amount=out_amount, price_impact_pct=impact,
                     route_label=f"pool:{st.dex or '?'}")

    async def sell_value_usd(self, mint: str, token_amount_raw: int) -> Optional[float]:
        """USD value of ``token_amount_raw`` synthetic units at the current mark.

        Uses the freshest known price (forward-tracker snapshot, else the
        captured discovery price) so an open position tracks price movement with
        no extra API call. Returns None only when no price has ever been observed
        (caller skips the tick — never fabricates a fill). When the reserve is
        unknown we mark at mid price (no slip) rather than refuse, so a held
        position is never stranded unmarkable.
        """
        if token_amount_raw <= 0:
            return 0.0
        st = await self._state(mint)
        if st is None:
            return None
        whole_tokens = token_amount_raw / _RAW_SCALE
        gross_usd = whole_tokens * st.price
        # DEAD POOL: liquidity is KNOWN and below the tradeable floor (rugged /
        # liquidity pulled). The bag cannot be sold, so refuse to mark — return
        # None so the position books as a rug via the no_route/stale path. This is
        # the phantom-profit fix: previously a rug with a frozen last price was
        # valued at full price (no liquidity to model slippage), booking a fake
        # win (e.g. a +44,000% "profit" on a token with $0 liquidity).
        if st.reserve is not None and st.reserve < self._min_sell_liq:
            return None
        sell_price = slippage_fill(st.price, st.reserve, gross_usd, "sell")
        if sell_price is None:  # reserve genuinely UNKNOWN (None) — mark at mid
            return gross_usd
        return whole_tokens * sell_price

    async def _state(self, mint: str) -> Optional[_PoolState]:
        """Freshest (price, reserve, dex) for the mint, or None if never priced.

        Prefers LIVE chain reserves (via the state reader) when available — current
        price + current depth — and falls back to the captured snapshot otherwise,
        so a missing RPC or an unsupported DEX never strands pricing.
        """
        pool = await db.get_pool(mint, db_path=self._db_path)
        dex = pool.get("dex") if pool else None
        pool_address = pool.get("pool_address") if pool else None

        if self._reader is not None and pool_address:
            live = await self._reader.reserves(pool_address, mint, dex=dex)
            if live is not None:
                return _PoolState(price=live.price_usd, reserve=live.quote_reserve_usd,
                                  dex=dex, live=True)

        res = await db.latest_price_liq(mint, db_path=self._db_path)
        if res is None:
            return None
        price, reserve = res
        return _PoolState(price=price, reserve=reserve, dex=dex, live=False)
