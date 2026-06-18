"""Trade cost model — what the quoter's price-impact math can't see.

With live-reserve pricing in place, the synthetic fill already captures the
mechanical constant-product price impact of a trade. What it still omits — and
what makes paper rosier than live — is:

  * Per-transaction Solana cost: base fee + the priority fee needed to land + an
    optional Jito tip on the competitive entry.
  * Residual slippage: the bid/ask the aggregator takes, plus MEV/sandwich loss
    on the entry. Modelled as a flat per-leg haircut (tunable; scale it up as
    trade size grows, since bigger orders are more sandwichable).

Applying these makes the shadow P&L a CONSERVATIVE lower bound on live — the goal
is a number you can trust as a benchmark, biased pessimistic in a known way.

Pure and deterministic (no I/O) so it is exhaustively unit-testable and shared by
the live shadow trader and any offline replay.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class TradeCostModel:
    """Per-leg trade costs in USD. A laddered position pays an entry leg plus one
    exit leg per scale-out / terminal sell."""

    enabled: bool = True
    base_fee_sol: float = 0.000005
    priority_fee_sol: float = 0.0003
    jito_tip_sol: float = 0.0001
    sol_price_usd: float = 71.0
    slippage_haircut_pct: float = 0.5

    def per_tx_fee_usd(self, *, include_tip: bool) -> float:
        """Fixed Solana transaction cost in USD. The Jito tip is paid only on the
        competitive entry (you're racing to land); exits use normal priority."""
        sol = self.base_fee_sol + self.priority_fee_sol
        if include_tip:
            sol += self.jito_tip_sol
        return sol * self.sol_price_usd

    def entry_cost_usd(self, trade_usd: float) -> float:
        """Total cost charged at entry: fixed fee+tip + a haircut on the size in."""
        if not self.enabled:
            return 0.0
        return self.per_tx_fee_usd(include_tip=True) + max(trade_usd, 0.0) * self.slippage_haircut_pct / 100.0

    def exit_cost_usd(self, proceeds_usd: float) -> float:
        """Total cost charged on an exit leg: fixed fee + a haircut on proceeds."""
        if not self.enabled:
            return 0.0
        return self.per_tx_fee_usd(include_tip=False) + max(proceeds_usd, 0.0) * self.slippage_haircut_pct / 100.0

    @classmethod
    def from_cfg(cls, cfg: Any) -> "TradeCostModel":
        return cls(
            enabled=bool(getattr(cfg, "shadow_cost_model_enabled", True)),
            base_fee_sol=float(getattr(cfg, "shadow_base_fee_sol", 0.000005)),
            priority_fee_sol=float(getattr(cfg, "shadow_priority_fee_sol", 0.0003)),
            jito_tip_sol=float(getattr(cfg, "shadow_jito_tip_sol", 0.0001)),
            sol_price_usd=float(getattr(cfg, "shadow_sol_price_usd", 71.0)),
            slippage_haircut_pct=float(getattr(cfg, "shadow_slippage_haircut_pct", 0.5)),
        )
