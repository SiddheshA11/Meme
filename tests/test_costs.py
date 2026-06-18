"""Trade cost model — pure, deterministic unit tests."""
from types import SimpleNamespace

from trading.costs import TradeCostModel


def test_disabled_is_free():
    c = TradeCostModel(enabled=False, slippage_haircut_pct=5.0, priority_fee_sol=1.0)
    assert c.entry_cost_usd(100.0) == 0.0
    assert c.exit_cost_usd(100.0) == 0.0


def test_fixed_fee_usd():
    # 0.000005 base + 0.0003 priority + 0.0001 tip = 0.000405 SOL on entry
    c = TradeCostModel(sol_price_usd=100.0, slippage_haircut_pct=0.0)
    assert round(c.per_tx_fee_usd(include_tip=True), 6) == round(0.000405 * 100, 6)
    # exits pay no tip → 0.000305 SOL
    assert round(c.per_tx_fee_usd(include_tip=False), 6) == round(0.000305 * 100, 6)


def test_entry_cost_combines_fee_and_haircut():
    c = TradeCostModel(sol_price_usd=100.0, slippage_haircut_pct=0.5,
                       base_fee_sol=0.0, priority_fee_sol=0.0, jito_tip_sol=0.0)
    # no fixed fee → just the 0.5% haircut on $20 = $0.10
    assert round(c.entry_cost_usd(20.0), 6) == 0.10


def test_exit_cost_haircut_on_proceeds():
    c = TradeCostModel(sol_price_usd=100.0, slippage_haircut_pct=1.0,
                       base_fee_sol=0.0, priority_fee_sol=0.0, jito_tip_sol=0.0)
    assert round(c.exit_cost_usd(50.0), 6) == 0.50          # 1% of 50
    assert c.exit_cost_usd(-5.0) == 0.0                     # no haircut on a loss/zero


def test_round_trip_is_pessimistic():
    """A break-even round trip must show a small LOSS after costs (conservative)."""
    c = TradeCostModel(sol_price_usd=71.0, slippage_haircut_pct=0.5)
    trade = 15.0
    entry = c.entry_cost_usd(trade)
    exit_ = c.exit_cost_usd(trade)        # sold back for what we paid
    pnl = trade - exit_ - trade - entry   # proceeds-cost - usd_in - entry_cost
    assert pnl < 0


def test_from_cfg_reads_aliases():
    cfg = SimpleNamespace(
        shadow_cost_model_enabled=True, shadow_base_fee_sol=0.000005,
        shadow_priority_fee_sol=0.0003, shadow_jito_tip_sol=0.0001,
        shadow_sol_price_usd=71.0, shadow_slippage_haircut_pct=0.5,
    )
    c = TradeCostModel.from_cfg(cfg)
    assert c.enabled and c.sol_price_usd == 71.0 and c.slippage_haircut_pct == 0.5


def test_from_cfg_defaults_when_missing():
    c = TradeCostModel.from_cfg(SimpleNamespace())
    assert c.enabled is True
    assert c.slippage_haircut_pct == 0.5
