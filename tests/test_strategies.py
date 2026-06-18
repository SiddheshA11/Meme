"""Strategy predicates + the checkpoint entry hook."""
import tempfile
from pathlib import Path
from types import SimpleNamespace

from storage import db
from trading.jupiter import Quote
from trading.plan import ScaleOutPlan
from trading.shadow import ShadowTrader
from trading.strategies import build_strategies, _REGISTRY

_MINT = "So11111111111111111111111111111111111111112"
_PLAN = ScaleOutPlan(stop_loss_pct=20.0, ladder=[(50.0, 0.5)], moonbag=True)


def _eligible(name, ctx):
    kind, pred, _intervals, _plan = _REGISTRY[name]
    return pred({**ctx, "gates": [4]})


# --- predicate unit tests (pure) -------------------------------------------
def test_deep_liquidity():
    assert _eligible("deep_liquidity", {"liquidity": 40_000})
    assert not _eligible("deep_liquidity", {"liquidity": 5_000})


def test_liq_mcap_sweet():
    assert _eligible("liq_mcap_sweet", {"liquidity": 12_000, "mcap": 10_000})      # 120%
    assert not _eligible("liq_mcap_sweet", {"liquidity": 5_000, "mcap": 10_000})   # 50%
    assert not _eligible("liq_mcap_sweet", {"liquidity": 30_000, "mcap": 10_000})  # 300%


def test_age_liquidity_survivor():
    assert _eligible("age_liquidity_survivor", {"liquidity": 8_000, "ret_pct": -10})
    assert not _eligible("age_liquidity_survivor", {"liquidity": 8_000, "ret_pct": -70})  # collapsed
    assert not _eligible("age_liquidity_survivor", {"liquidity": 1_000, "ret_pct": 0})    # thin


def test_dip_buy_survivor():
    # peaked +100% (t0=1, peak=2), now -30% off peak, liquid → buy the dip
    assert _eligible("dip_buy_survivor", {"t0_price": 1.0, "peak_price": 2.0,
                                          "from_peak_pct": -30, "liquidity": 9_000})
    # never proved (peak only +10%) → no
    assert not _eligible("dip_buy_survivor", {"t0_price": 1.0, "peak_price": 1.1,
                                              "from_peak_pct": -30, "liquidity": 9_000})


def test_momentum_strength():
    assert _eligible("momentum_strength", {"ret_pct": 80, "holders": 30, "prev_holders": 20,
                                           "buys": 50, "sells": 10})
    assert not _eligible("momentum_strength", {"ret_pct": 80, "holders": 20, "prev_holders": 25,
                                               "buys": 50, "sells": 10})  # holders falling


def test_volume_surge():
    assert _eligible("volume_surge", {"volume_usd": 9_000, "buys": 40, "sells": 10})
    assert not _eligible("volume_surge", {"volume_usd": 9_000, "buys": 12, "sells": 10})  # not buy-heavy


def test_holder_growth():
    assert _eligible("holder_growth", {"holders": 45, "prev_holders": 20})   # +125%
    assert not _eligible("holder_growth", {"holders": 22, "prev_holders": 20})


def test_source_discovery():
    assert _eligible("migration_survivor",
                     {"results": [SimpleNamespace(phase=4, passed=True)], "source": "pumpfun-migration"})
    assert not _eligible("migration_survivor",
                         {"results": [SimpleNamespace(phase=4, passed=True)], "source": "geckoterminal-newpool"})
    assert _eligible("established_mover",
                     {"results": [SimpleNamespace(phase=4, passed=True)], "source": "geckoterminal-trending"})


# --- checkpoint hook integration -------------------------------------------
class _StubQuoter:
    def __init__(self, q, sv):
        self._q, self.sell_value = q, sv
    async def buy(self, mint, usd):
        return self._q
    async def sell_value_usd(self, mint, raw):
        return self.sell_value


async def test_checkpoint_hook_opens_survivor_position():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = str(Path(tmp) / "t.db")
        await db.init_db(db_path)
        await db.insert_token(_MINT, source="geckoterminal-newpool", db_path=db_path)
        # T0 snapshot establishes the baseline; token survived & is liquid.
        await db.insert_snapshot(_MINT, "T0", price_usd=1.0, liquidity_usd=8_000,
                                 mcap_usd=20_000, db_path=db_path)
        cfg = SimpleNamespace(
            shadow_enabled=True, shadow_trade_usd=10.0, shadow_max_positions=20,
            shadow_poll_secs=5.0, shadow_max_entry_impact_pct=0.0,
            shadow_min_pool_age_secs=0,
            shadow_strategies=["age_liquidity_survivor"],
        )
        trader = ShadowTrader(http=None, cfg=cfg, db_path=db_path,
                              quoter=_StubQuoter(Quote(1_000_000, 1.0, "T"), 10.0), plan=_PLAN)
        # A 1h checkpoint: still liquid, only -5% → age_liquidity_survivor enters.
        market = {"price_usd": 0.95, "liquidity_usd": 8_000, "mcap_usd": 19_000}
        await trader.evaluate_checkpoint(_MINT, "1h", market, holders=None)
        pos = await db.open_shadow_positions(db_path=db_path)
        assert len(pos) == 1
        assert pos[0]["strategy"] == "age_liquidity_survivor"


async def test_checkpoint_hook_skips_irrelevant_interval():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = str(Path(tmp) / "t.db")
        await db.init_db(db_path)
        await db.insert_token(_MINT, source="x", db_path=db_path)
        cfg = SimpleNamespace(
            shadow_enabled=True, shadow_trade_usd=10.0, shadow_max_positions=20,
            shadow_poll_secs=5.0, shadow_max_entry_impact_pct=0.0, shadow_min_pool_age_secs=0,
            shadow_strategies=["age_liquidity_survivor"],  # fires only on 30m/1h
        )
        trader = ShadowTrader(http=None, cfg=cfg, db_path=db_path,
                              quoter=_StubQuoter(Quote(1_000_000, 1.0, "T"), 10.0), plan=_PLAN)
        # "5m" is not in age_liquidity_survivor's intervals → no DB work, no entry.
        await trader.evaluate_checkpoint(_MINT, "5m", {"price_usd": 1.0, "liquidity_usd": 9_000}, None)
        assert await db.open_shadow_positions(db_path=db_path) == []


# --- strategy-signal (counterfactual) logging ------------------------------
async def test_discovery_logs_signal_for_every_eligible_strategy():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = str(Path(tmp) / "t.db")
        await db.init_db(db_path)
        await db.insert_token(_MINT, source="pumpfun-migration", db_path=db_path)
        await db.insert_snapshot(_MINT, "T0", price_usd=0.001, liquidity_usd=9_000,
                                 mcap_usd=20_000, db_path=db_path)
        cfg = SimpleNamespace(
            shadow_enabled=True, shadow_trade_usd=10.0, shadow_max_positions=20,
            shadow_poll_secs=5.0, shadow_max_entry_impact_pct=0.0, shadow_min_pool_age_secs=0,
            shadow_strategies=["fresh_snipe", "migration_survivor"],
        )
        trader = ShadowTrader(http=None, cfg=cfg, db_path=db_path,
                              quoter=_StubQuoter(Quote(1_000_000, 1.0, "T"), 10.0), plan=_PLAN)
        await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)],
                                    source="pumpfun-migration")
        c = __import__("sqlite3").connect(db_path)
        rows = c.execute("SELECT strategy, entry_price FROM strategy_signals ORDER BY strategy").fetchall()
        c.close()
        # both strategies eligible (migration source) → both logged, regardless of slots
        assert {r[0] for r in rows} == {"fresh_snipe", "migration_survivor"}
        assert all(abs(r[1] - 0.001) < 1e-9 for r in rows)  # T0 entry price recorded


async def test_signal_logged_once_per_mint_strategy():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = str(Path(tmp) / "t.db")
        await db.init_db(db_path)
        await db.insert_token(_MINT, db_path=db_path)
        await db.record_strategy_signal(_MINT, "fresh_snipe", "discovery", "T0", 1.0, 9_000, 20_000, db_path=db_path)
        await db.record_strategy_signal(_MINT, "fresh_snipe", "discovery", "T0", 5.0, 9_000, 20_000, db_path=db_path)
        c = __import__("sqlite3").connect(db_path)
        rows = c.execute("SELECT entry_price FROM strategy_signals WHERE mint=? AND strategy=?",
                         (_MINT, "fresh_snipe")).fetchall()
        c.close()
        assert len(rows) == 1 and rows[0][0] == 1.0  # first wins, INSERT OR IGNORE
