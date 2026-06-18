import asyncio
import logging
from core.http import HTTPClient, APIError
from trading.shadow import ShadowTrader
from trading.jupiter import JupiterQuoter
from storage import db

logging.basicConfig(level=logging.DEBUG)

class MockQuoter(JupiterQuoter):
    async def sell_value_usd(self, mint: str, remaining: int):
        print(f"Fetching sell quote for {mint}...")
        await asyncio.sleep(1.0) # simulate network delay
        if mint == "TEST_TRANSIENT":
            print(f"Simulating API Error for {mint}")
            raise APIError("http://lite-api", 429, "Rate limit")
        if mint == "TEST_NO_ROUTE":
            print(f"Simulating No Route for {mint}")
            return None
        return 15.0 # all others gain

class MockConfig:
    shadow_enabled = True
    shadow_trade_usd = 10.0
    shadow_max_positions = 5
    shadow_poll_secs = 2.0
    candidate_gates = [4]
    shadow_max_entry_impact_pct = 3.0
    shadow_skip_max_secs = 10

async def main():
    await db.init_db("test_scanner.db")
    
    # insert dummy tokens
    await db.insert_token("TEST_TRANSIENT", db_path="test_scanner.db")
    await db.insert_token("TEST_NO_ROUTE", db_path="test_scanner.db")
    await db.insert_token("TEST_GOOD", db_path="test_scanner.db")

    # open positions
    await db.open_shadow_position("TEST_TRANSIENT", 10.0, 1000, 1.0, "Raydium", db_path="test_scanner.db")
    await db.open_shadow_position("TEST_NO_ROUTE", 10.0, 1000, 1.0, "Raydium", db_path="test_scanner.db")
    await db.open_shadow_position("TEST_GOOD", 10.0, 1000, 1.0, "Raydium", db_path="test_scanner.db")

    http = HTTPClient()
    quoter = MockQuoter(http)
    
    trader = ShadowTrader(http, MockConfig(), db_path="test_scanner.db", quoter=quoter)
    stop = asyncio.Event()
    
    task = asyncio.create_task(trader.run(stop))
    await asyncio.sleep(5)
    stop.set()
    await task
    await http.close()
    await db.close_db("test_scanner.db")

if __name__ == "__main__":
    asyncio.run(main())
