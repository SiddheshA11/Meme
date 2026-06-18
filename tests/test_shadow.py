"""Tests for the shadow trader: the pure exit logic, quote parsing, and an
end-to-end open→scale-out→exit lifecycle against a stub quoter on a temp DB."""
from __future__ import annotations

import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest

from core.http import APIError
from storage import db
from trading.jupiter import Quote, _parse_quote
from trading.plan import ScaleOutPlan, evaluate_exit, ladder_fraction
from trading.shadow import ShadowTrader

_MINT = "So11111111111111111111111111111111111111112"
_PLAN = ScaleOutPlan(stop_loss_pct=30.0, ladder=[(50.0, 0.5), (100.0, 0.25)],
                     moonbag=True, moonbag_trail_pct=40.0, moonbag_max_secs=3600)


# ---------------------------------------------------------------------------
# Pure exit logic
# ---------------------------------------------------------------------------

class TestEvaluateExit:
    def test_stop_overrides_everything(self) -> None:
        assert evaluate_exit(_PLAN, -40.0, 0.0, 10, 10, set()) == ([], "stop")

    def test_partial_ladder_not_complete(self) -> None:
        # +60% trips only the first rung; no terminal exit yet.
        assert evaluate_exit(_PLAN, 60.0, 60.0, 10, 10, set()) == ([0], None)

    def test_both_rungs_then_hold_moonbag(self) -> None:
        new, term = evaluate_exit(_PLAN, 120.0, 120.0, 10, 10, set())
        assert new == [0, 1] and term is None      # ladder done, moonbag rides

    def test_trailing_stop_fires(self) -> None:
        # Ladder already taken; price fell 60pt off the +120% peak (> 40 trail).
        assert evaluate_exit(_PLAN, 60.0, 120.0, 10, 10, {0, 1}) == ([], "trail")

    def test_time_cap_fires(self) -> None:
        # Still near the peak (no trail) but held past the 1h cap.
        assert evaluate_exit(_PLAN, 120.0, 120.0, 4000, 4000, {0, 1}) == ([], "timecap")

    def test_no_moonbag_exits_remainder(self) -> None:
        plan = ScaleOutPlan(stop_loss_pct=30.0, ladder=[(50.0, 0.5)], moonbag=False)
        assert evaluate_exit(plan, 60.0, 60.0, 10, 10, set()) == ([0], "exit_remainder")

    def test_empty_ladder_all_moonbag_holds(self) -> None:
        plan = ScaleOutPlan(stop_loss_pct=30.0, ladder=[], moonbag=True,
                            moonbag_trail_pct=40.0, moonbag_max_secs=3600)
        assert evaluate_exit(plan, 10.0, 10.0, 10, 10, set()) == ([], None)

    def test_ladder_fraction_lookup(self) -> None:
        assert ladder_fraction(_PLAN, 0) == 0.5
        assert ladder_fraction(_PLAN, 1) == 0.25


# ---------------------------------------------------------------------------
# Quote parsing
# ---------------------------------------------------------------------------

class TestParseQuote:
    def test_valid(self) -> None:
        q = _parse_quote({"outAmount": "211674457598", "priceImpactPct": "0.01",
                          "routePlan": [{"swapInfo": {"label": "Whirlpool"}}]})
        assert q == Quote(out_amount=211674457598, price_impact_pct=1.0, route_label="Whirlpool")

    def test_missing_out_amount_is_none(self) -> None:
        assert _parse_quote({"priceImpactPct": "0"}) is None

    def test_non_dict_is_none(self) -> None:
        assert _parse_quote("nope") is None
        assert _parse_quote(None) is None

    def test_zero_out_amount_is_none(self) -> None:
        assert _parse_quote({"outAmount": "0"}) is None


# ---------------------------------------------------------------------------
# End-to-end lifecycle with a stub quoter
# ---------------------------------------------------------------------------

class StubQuoter:
    """Programmable quoter: fixed buy quote, mutable sell mark."""

    def __init__(self, buy_quote, sell_value) -> None:
        self._buy = buy_quote
        self.sell_value = sell_value

    async def buy(self, mint, usd):
        return self._buy

    async def sell_value_usd(self, mint, token_amount_raw):
        return self.sell_value


def _trader(db_path, quoter, max_entry_impact: float = 0.0):
    """Create a test ShadowTrader. Impact gate is off (0.0) unless specified."""
    cfg = SimpleNamespace(
        shadow_enabled=True, shadow_trade_usd=10.0, shadow_max_positions=10,
        shadow_poll_secs=20.0, shadow_max_entry_impact_pct=max_entry_impact,
        shadow_jupiter_mark_secs=0,  # mark every tick in tests (throttle off)
        shadow_min_hold_stop_secs=0,  # disable min-hold guard in tests (no real time passage)
        shadow_cost_model_enabled=False,  # exact fill math in tests (no fee/haircut noise)
        shadow_entry_latency_secs=0,      # enter immediately (no deferred queue in tests)
        shadow_entry_max_runup_pct=0,     # miss model off in tests
    )
    return ShadowTrader(http=None, cfg=cfg, db_path=db_path, quoter=quoter, plan=_PLAN)


async def _open_positions(db_path):
    return await db.open_shadow_positions(db_path=db_path)


async def _position(db_path, pid):
    async with __import__("aiosqlite").connect(db_path) as conn:
        conn.row_factory = __import__("aiosqlite").Row
        cur = await conn.execute("SELECT * FROM shadow_positions WHERE id=?", (pid,))
        row = await cur.fetchone()
        return dict(row) if row else None


class TestLifecycle:
    async def test_enter_requires_p4_pass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            quoter = StubQuoter(Quote(1_000_000, 1.0, "Test"), 10.0)
            trader = _trader(db_path, quoter)

            # P4 reject → no entry.
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=False)])
            assert pid is None
            assert await _open_positions(db_path) == []

            # P4 pass → entry.
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])
            assert pid and pid > 0
            assert len(await _open_positions(db_path)) == 1

    async def test_no_route_queues_retry_then_enters(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)

            class FlakyQuoter:
                """No route on first sight, routable once the pool indexes."""
                def __init__(self):
                    self.buy_calls = 0
                    self.sell_value = 10.0
                async def buy(self, mint, usd):
                    self.buy_calls += 1
                    return None if self.buy_calls == 1 else Quote(1_000_000, 1.0, "Late")
                async def sell_value_usd(self, mint, raw):
                    return self.sell_value

            quoter = FlakyQuoter()
            trader = _trader(db_path, quoter)
            # First sight: no route → no position, but queued for retry.
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])
            assert pid is None
            assert await _open_positions(db_path) == []
            assert (_MINT, "fresh_snipe") in trader._pending

            # Backoff elapsed → retry succeeds and opens the position.
            trader._pending[(_MINT, "fresh_snipe")]["next_ts"] = 0
            await trader._process_pending_entries()
            assert len(await _open_positions(db_path)) == 1
            assert (_MINT, "fresh_snipe") not in trader._pending

    async def test_gives_up_after_retry_budget(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            trader = _trader(db_path, StubQuoter(None, None))  # never routable
            trader._route_retries = 2
            await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])
            assert (_MINT, "fresh_snipe") in trader._pending
            # Exhaust the retry budget; eventually dropped, never opens.
            for _ in range(5):
                trader._pending.get((_MINT, "fresh_snipe"), {})["next_ts"] = 0
                await trader._process_pending_entries()
            assert (_MINT, "fresh_snipe") not in trader._pending
            assert await _open_positions(db_path) == []

    async def test_scale_out_then_trailing_exit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            # Buy $10 → 1,000,000 raw tokens (cost basis 0.00001/token).
            quoter = StubQuoter(Quote(1_000_000, 1.0, "Test"), 10.0)
            trader = _trader(db_path, quoter)
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])

            # Mark at +100% (bag worth $20) → both ladder rungs fire, moonbag holds.
            quoter.sell_value = 20.0
            await trader._manage(await _position(db_path, pid))
            pos = await _position(db_path, pid)
            assert pos["state"] == "open"
            assert pos["tokens_remaining"] == 250_000          # 0.25 moonbag left
            assert pos["realized_usd"] == pytest.approx(15.0, abs=0.1)  # sold 0.75 @ $20-bag
            assert pos["peak_ret_pct"] == pytest.approx(100.0, abs=0.5)

            # Bag falls to $3 (remaining cost basis $2.50 → +20%, 80pt off peak) → trail.
            quoter.sell_value = 3.0
            await trader._manage(await _position(db_path, pid))
            pos = await _position(db_path, pid)
            assert pos["state"] == "closed"
            assert pos["close_reason"] == "trail"
            # realized = 15.0 (ladder) + 3.0 (moonbag) = 18.0 → +$8 on $10 in.
            assert pos["realized_usd"] == pytest.approx(18.0, abs=0.1)

    async def test_stop_loss_cuts_whole_position(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            quoter = StubQuoter(Quote(1_000_000, 1.0, "Test"), 10.0)
            trader = _trader(db_path, quoter)
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])

            # Bag worth $6 → -40% ≤ -30% stop → dump everything.
            quoter.sell_value = 6.0
            await trader._manage(await _position(db_path, pid))
            pos = await _position(db_path, pid)
            assert pos["state"] == "closed"
            assert pos["close_reason"] == "stop"
            assert pos["realized_usd"] == pytest.approx(6.0, abs=0.1)  # ~-$4 loss

    async def test_no_route_mark_skips_without_fabricating(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            quoter = StubQuoter(Quote(1_000_000, 1.0, "Test"), 10.0)  # Must be valid for honeypot check
            trader = _trader(db_path, quoter)
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])
            quoter.sell_value = None  # Now sell -> None during manage()
            await trader._manage(await _position(db_path, pid))
            pos = await _position(db_path, pid)
            assert pos["state"] == "open"                # untouched — no mark fabricated
            assert pos["realized_usd"] == 0.0

    async def test_transient_error_skips_while_recent_but_closes_when_stale(self) -> None:
        """A 429/5xx on the sell quote skips the tick while the mark is recent,
        but a position that stays UNMARKABLE past skip_max_secs is closed — it
        must never hang open with its stop/stagnation exits unevaluated (the bug
        that left Jupiter positions stuck for 60+ min during a 429 storm)."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)

            trader = _trader(db_path, StubQuoter(Quote(1_000_000, 1.0, "Test"), 10.0))
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])

            async def _fail_sell(mint, raw):
                raise APIError("https://jup.ag", 429, "rate limited")
            trader._quoter.sell_value_usd = _fail_sell

            # Recent: high cap → transient error just skips, position stays open.
            trader._skip_max_secs = 9999
            await trader._manage(await _position(db_path, pid))
            assert (await _position(db_path, pid))["state"] == "open"

            # Stale: unmarkable past the cap → closed (no infinite hang).
            trader._skip_max_secs = 0
            await trader._manage(await _position(db_path, pid))
            pos = await _position(db_path, pid)
            assert pos["state"] == "closed"
            assert pos["close_reason"] == "no_route"

    async def test_high_impact_entry_rejected(self) -> None:
        """Entry is rejected when the buy quote's price impact exceeds the threshold."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            high_impact = Quote(1_000_000, 8.5, "Test")   # 8.5% impact
            low_impact  = Quote(1_000_000, 1.5, "Test")   # 1.5% impact
            quoter = StubQuoter(high_impact, 10.0)
            trader = _trader(db_path, quoter, max_entry_impact=3.0)

            # High impact → no entry (not queued for retry either).
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])
            assert pid is None
            assert (_MINT, "fresh_snipe") not in trader._pending
            assert await _open_positions(db_path) == []

            # Low impact → entry opens.
            quoter._buy = low_impact
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])
            assert pid and pid > 0

    async def test_spread_gate_rejects_severe_round_trip(self) -> None:
        """Buy ok + sell ok, but the instant round-trip loses too much → reject.
        Catches the flash-rug spread the binary honeypot check (sell==None) misses."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            # trade_usd=10; sell back only $6 → 40% instant loss > 15% gate.
            quoter = StubQuoter(Quote(1_000_000, 1.0, "Test"), 6.0)
            trader = _trader(db_path, quoter)
            trader._max_entry_spread = 15.0

            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])
            assert pid is None
            assert await _open_positions(db_path) == []
            assert (_MINT, "fresh_snipe") not in trader._pending  # not a retryable no-route

            # Tight spread (sell back $9.50 → 5% loss) → entry opens.
            quoter.sell_value = 9.5
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])
            assert pid and pid > 0

    async def test_spread_gate_disabled_by_default(self) -> None:
        """With the gate at 0, even a wide spread enters (back-compat / opt-in)."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            quoter = StubQuoter(Quote(1_000_000, 1.0, "Test"), 6.0)  # 40% spread
            trader = _trader(db_path, quoter)  # _max_entry_spread defaults to 0.0
            assert trader._max_entry_spread == 0.0
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])
            assert pid and pid > 0

    async def test_unmarkable_but_alive_exits_at_last_known_good(self) -> None:
        """A position the quoter can't price, but the tracker still sees alive and
        liquid, exits at the snapshot mark — NOT booked as a -100% total loss."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            quoter = StubQuoter(Quote(1_000_000, 1.0, "Test"), 10.0)
            trader = _trader(db_path, quoter)
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])
            opened = (await _position(db_path, pid))["opened_ts"]

            # Forward tracker: entry price 1.0 (at open), now 1.5 (+50%), deep+fresh.
            await db.insert_snapshot(_MINT, "T0", price_usd=1.0, liquidity_usd=50_000,
                                     snapshot_ts=opened - 10, db_path=db_path)
            await db.insert_snapshot(_MINT, "5m", price_usd=1.5, liquidity_usd=50_000,
                                     snapshot_ts=opened + 100, db_path=db_path)

            # Quoter goes dark; position is past the staleness cap.
            quoter.sell_value = None
            trader._skip_max_secs = 0
            await trader._manage(await _position(db_path, pid))
            pos = await _position(db_path, pid)
            assert pos["state"] == "closed"
            assert pos["close_reason"] == "stale_exit"      # NOT "no_route"
            # $10 in, +50% mark → ~$15 realized (a gain), never a -$10 total loss.
            assert pos["realized_usd"] == pytest.approx(15.0, abs=0.5)

    async def test_unmarkable_and_dead_books_total_loss(self) -> None:
        """No fresh/liquid snapshot → genuinely rugged → still booked no_route."""
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            quoter = StubQuoter(Quote(1_000_000, 1.0, "Test"), 10.0)
            trader = _trader(db_path, quoter)
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])
            opened = (await _position(db_path, pid))["opened_ts"]

            # Liquidity collapsed (below the min-liq floor) → treated as a real rug.
            await db.insert_snapshot(_MINT, "T0", price_usd=1.0, liquidity_usd=50_000,
                                     snapshot_ts=opened - 10, db_path=db_path)
            await db.insert_snapshot(_MINT, "5m", price_usd=0.01, liquidity_usd=50,
                                     snapshot_ts=opened + 100, db_path=db_path)
            quoter.sell_value = None
            trader._skip_max_secs = 0
            await trader._manage(await _position(db_path, pid))
            pos = await _position(db_path, pid)
            assert pos["state"] == "closed"
            assert pos["close_reason"] == "no_route"
            assert pos["realized_usd"] == 0.0               # total loss, as before


class TestMinPoolAge:
    """Entry is deferred until the pool ages past the instant-rug window."""

    def _aged_trader(self, db_path, quoter):
        cfg = SimpleNamespace(
            shadow_enabled=True, shadow_trade_usd=10.0, shadow_max_positions=10,
            shadow_poll_secs=20.0, shadow_max_entry_impact_pct=0.0,
            shadow_min_pool_age_secs=90,
        )
        return ShadowTrader(http=None, cfg=cfg, db_path=db_path, quoter=quoter, plan=_PLAN)

    async def test_fresh_pool_is_deferred_not_entered(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)  # first_seen = now → age ~0
            quoter = StubQuoter(Quote(1_000_000, 1.0, "Test"), 10.0)
            trader = self._aged_trader(db_path, quoter)
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])
            assert pid is None
            assert await _open_positions(db_path) == []
            assert (_MINT, "fresh_snipe") in trader._pending  # queued to re-attempt once aged in

    async def test_aged_pool_enters(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, first_seen_ts=1, db_path=db_path)  # ancient → aged in
            quoter = StubQuoter(Quote(1_000_000, 1.0, "Test"), 10.0)
            trader = self._aged_trader(db_path, quoter)
            pid = await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)])
            assert pid and pid > 0
            assert len(await _open_positions(db_path)) == 1


class TestStrategyAttribution:
    def _multi_trader(self, db_path, quoter):
        cfg = SimpleNamespace(
            shadow_enabled=True, shadow_trade_usd=10.0, shadow_max_positions=10,
            shadow_poll_secs=20.0, shadow_max_entry_impact_pct=0.0,
            shadow_strategies=["fresh_snipe", "migration_survivor"],
        )
        return ShadowTrader(http=None, cfg=cfg, db_path=db_path, quoter=quoter, plan=_PLAN)

    async def test_fresh_snipe_tags_position(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            trader = self._multi_trader(db_path, StubQuoter(Quote(1_000_000, 1.0, "T"), 10.0))
            # non-migration source → only fresh_snipe (control) enters
            await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)], source="geckoterminal-newpool")
            pos = await _open_positions(db_path)
            assert len(pos) == 1
            assert pos[0]["strategy"] == "fresh_snipe"

    async def test_migration_token_enters_both_strategies(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            trader = self._multi_trader(db_path, StubQuoter(Quote(1_000_000, 1.0, "T"), 10.0))
            # migration source → BOTH fresh_snipe AND migration_survivor enter (same mint, distinct rows)
            await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=True)], source="pumpfun-migration")
            strTo = {p["strategy"] for p in await _open_positions(db_path)}
            assert strTo == {"fresh_snipe", "migration_survivor"}

    async def test_non_candidate_enters_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "t.db")
            await db.init_db(db_path)
            await db.insert_token(_MINT, db_path=db_path)
            trader = self._multi_trader(db_path, StubQuoter(Quote(1_000_000, 1.0, "T"), 10.0))
            await trader.consider_entry(_MINT, [SimpleNamespace(phase=4, passed=False)], source="pumpfun-migration")
            assert await _open_positions(db_path) == []
