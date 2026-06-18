"""RouterQuoter — Jupiter-first with native-pool fallback, venue-consistent sells.

The invariants under test:
  * buy: Jupiter wins when it routes; the pool fills only when Jupiter returns
    None (no route / transient).
  * sell: dispatched by the position's route_label — a pool-opened position is
    NEVER marked via Jupiter (incompatible raw-unit scales), and vice versa.
"""
from trading.jupiter import Quote
from trading.router import RouterQuoter, is_pool_route


class _FakeJup:
    def __init__(self, buy_q=None, sell_v=None):
        self.buy_q, self.sell_v = buy_q, sell_v
        self.buy_calls, self.sell_calls = 0, 0

    async def buy(self, mint, usd):
        self.buy_calls += 1
        return self.buy_q

    async def sell_value_usd(self, mint, raw):
        self.sell_calls += 1
        return self.sell_v


class _FakePool:
    def __init__(self, buy_q=None, sell_v=None):
        self.buy_q, self.sell_v = buy_q, sell_v
        self.buy_calls, self.sell_calls = 0, 0

    async def buy(self, mint, usd):
        self.buy_calls += 1
        return self.buy_q

    async def sell_value_usd(self, mint, raw):
        self.sell_calls += 1
        return self.sell_v


async def test_buy_prefers_jupiter():
    jq = Quote(100, 1.0, "Whirlpool")
    jup, pool = _FakeJup(buy_q=jq), _FakePool(buy_q=Quote(5, 9.0, "pool:meteora"))
    out = await RouterQuoter(jup, pool).buy("M", 10.0)
    assert out is jq
    assert pool.buy_calls == 0  # never reached the fallback


async def test_buy_falls_back_to_pool_on_no_route():
    pq = Quote(5, 9.0, "pool:meteora")
    jup, pool = _FakeJup(buy_q=None), _FakePool(buy_q=pq)
    out = await RouterQuoter(jup, pool).buy("M", 10.0)
    assert out is pq
    assert jup.buy_calls == 1 and pool.buy_calls == 1


async def test_sell_pool_route_goes_to_pool_only():
    jup, pool = _FakeJup(sell_v=999.0), _FakePool(sell_v=12.0)
    out = await RouterQuoter(jup, pool).sell_value_usd("M", 1000, route_label="pool:meteora")
    assert out == 12.0
    assert jup.sell_calls == 0  # Jupiter never touched for a pool position


async def test_sell_jupiter_route_goes_to_jupiter_only():
    jup, pool = _FakeJup(sell_v=12.0), _FakePool(sell_v=999.0)
    out = await RouterQuoter(jup, pool).sell_value_usd("M", 1000, route_label="Whirlpool")
    assert out == 12.0
    assert pool.sell_calls == 0  # pool never touched for a Jupiter position


def test_is_pool_route():
    assert is_pool_route("pool:meteora")
    assert not is_pool_route("Whirlpool")
    assert not is_pool_route(None)
    assert not is_pool_route("")
