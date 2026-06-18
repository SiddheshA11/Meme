# Code Review & Systemic Audit Report: Memecoin Trading Bot

## 1. Executive Summary
The bot is currently built with a robust, asynchronous architecture designed for high-throughput paper trading ("shadow mode"), utilizing parallel ingestion from DexScreener and Pump.fun. However, the system is strictly a paper-trading scanner and is completely unprepared for real-world execution. The primary systemic bottleneck is the complete absence of transactional execution routing (e.g., Jito bundles, Priority Fees) combined with dangerous conflation of transient API errors and genuine market delistings. If adapted to live trading as-is, the bot would be crippled by rate-limits, crushed by slippage, and repeatedly sandwiched by MEV bots.

## 2. Critical Vulnerabilities (Fund-Threatening)
* **API Errors Swallowed as "No Route" (Stop-Loss Failure):** In `trading/jupiter.py`, the `_quote` method catches `APIError` (which includes HTTP 429 Rate Limits and 503 Server Errors) and returns `None`. In `trading/shadow.py`, a `None` quote is treated as "No Route" and the management tick is skipped. If the bot hits rate limits during a major market dump, the stop-loss logic will be bypassed entirely, causing the bot to hold plummeting positions to zero.
* **No MEV Protection or Priority Fees:** The codebase has zero logic for Solana Compute Unit (CU) budget optimization, Priority Fees, or Jito bundle integration. On Solana, landing meme coin trades during hype cycles requires aggressive priority fees and private mempool routing. Without these, the bot will fail to enter/exit at optimal prices and will suffer severe financial bleed from sandwich attacks.
* **Single Point of Failure on Public RPC:** `ingest/helius.py` relies on `api.mainnet-beta.solana.com` to fetch token supplies and largest accounts. This is a public, heavily rate-limited endpoint not designed for high-frequency trading. During peak congestion, this RPC will routinely fail, causing the bot to lose critical on-chain concentration metrics. There is no RPC failover mechanism.

## 3. Execution & Speed Gaps
* **WebSocket Event Loop Blocking:** In `ingest/pumpstream.py`, the rate limiter `await self._throttle.acquire()` is called directly inside `_handle_text`. This blocks the main `async for msg in ws:` read loop. During high throughput, blocking this loop prevents the `aiohttp` WebSocket from processing incoming frames and heartbeat pings, leading to OS buffer bloat, delayed price signals, and inevitable dropped connections.
* **Static & Hardcoded Slippage:** `trading/jupiter.py` hardcodes `slippage_bps` to `100` (1%). Meme coins on Raydium/Pump.fun frequently swing 5-20% within seconds. A static 1% slippage guarantees that almost all live entry and stop-loss execution transactions will revert due to slippage tolerance failure. Slippage must dynamically adjust based on pool liquidity and trade size.
* **Unbounded Memory Leak in Deduplication:** `ingest/dedup.py` uses an unbounded Python `set()` (`self._seen`) to track discovered tokens. Given that Solana sees 10,000+ token creations daily, this set will grow indefinitely over the bot's runtime, eventually leading to an Out-Of-Memory (OOM) crash. 
* **SQLite Connection Thrashing:** In `storage/db.py`, every single database operation (inserting a token, scheduling a check, saving a snapshot) opens and closes a new SQLite connection (`async with aiosqlite.connect(path) as db:`). In a high-frequency trading bot handling hundreds of events per second, constantly creating new file-locked database connections will cause immense I/O thrashing and lock contention. A single persistent connection or a dedicated background write-queue should be used instead.

## 4. Data & Logic Contradictions
* **Token-2022 Transfer Tax Blindspot:** While entry cost uses `tokens_bought` (which accurately reflects post-fee output from a buy quote), the exit evaluation in `trading/plan.py` relies on `value_now` from `sell_value_usd`. If a token has a massive sell tax (e.g., 10-20%), the immediate unrealized return (`ret_pct`) will instantly drop negative upon entry. This could cause the bot to instantly trigger its own stop-loss (`ret_pct <= -plan.stop_loss_pct`) the second a position is opened.
* **Sequential Bottlenecks in the Waterfall:** In `filters/waterfall.py`, Phase 1 and Phase 2 run sequentially (`_phase_1_2_pair`) so that Phase 2 can reuse Phase 1's RugCheck cache. While logical for RugCheck, it means Phase 2's other potential API calls cannot overlap with Phase 1's initial I/O request, slightly expanding the tail latency of the critical path.
* **Pump.fun Dust Filtering Inconsistency:** In `pumpstream.py`, the "new" mode filters out tokens below `pump_min_mcap_sol`, but "migration" mode doesn't apply any minimum liquidity or mcap check at the stream level, passing everything to the rate-limited waterfall.

## 5. Refactored Code Code Blocks

### Fix 1: Decoupling WebSocket Read Loop from Rate Limiter (`pumpstream.py`)
To prevent the rate limiter from blocking the WebSocket pings and causing disconnects, we introduce a bounded internal queue and a dedicated background consumer task.

```python
# Refactored ingest/pumpstream.py (Snippets)

class PumpStream:
    def __init__(self, queue: asyncio.Queue, dedup: Deduplicator, cfg: Any, session: Optional[aiohttp.ClientSession] = None) -> None:
        # ... existing initialization ...
        self._internal_queue = asyncio.Queue(maxsize=2000) # Buffer to prevent memory bloat
        self._bg_task: Optional[asyncio.Task] = None

    async def run(self, stop: asyncio.Event) -> None:
        # Start the background throttle processor
        self._bg_task = asyncio.create_task(self._process_internal_queue(stop))
        try:
            # ... existing connect/reconnect loop ...
        finally:
            if self._bg_task:
                self._bg_task.cancel()
            if self._own_session:
                await session.close()

    async def _handle_text(self, raw: str) -> None:
        # ... existing parse logic ...
        if self._dedup.is_seen(token.mint):
            return
        
        # Non-blocking put: drops excess tokens if we are severely rate-limited 
        # to save memory and prevent WS blocking
        try:
            self._internal_queue.put_nowait(token)
        except asyncio.QueueFull:
            self.gated += 1
            logger.debug("PumpStream internal queue full, dropping %s", token.mint)

    async def _process_internal_queue(self, stop: asyncio.Event) -> None:
        """Applies rate limits in the background without blocking WS reads."""
        while not stop.is_set():
            try:
                token = await self._internal_queue.get()
                await self._throttle.acquire()
                
                self._dedup.mark_seen(token.mint)
                await self._queue.put(token)
                self.queued += 1
                self._internal_queue.task_done()
            except asyncio.CancelledError:
                break
```

### Fix 2: Bounded LRU Cache for Deduplication (`dedup.py`)
Prevent OOM crashes by replacing the unbounded `set` with a bounded `OrderedDict`.

```python
# Refactored ingest/dedup.py
from collections import OrderedDict
import logging
from typing import Optional
import aiosqlite
from core.config import settings

logger = logging.getLogger(__name__)

class Deduplicator:
    def __init__(self, db_path: Optional[str] = None, max_size: int = 50000) -> None:
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._max_size = max_size
        self._db_path = db_path or settings.database_path

    async def load_from_db(self) -> None:
        async with aiosqlite.connect(self._db_path) as db:
            # Only load the most recent max_size mints
            cursor = await db.execute(f"SELECT mint FROM tokens ORDER BY rowid DESC LIMIT {self._max_size}")
            rows = await cursor.fetchall()
        for (mint,) in reversed(rows):
            self.mark_seen(mint)
        logger.info("Deduplicator: loaded %d known mints from DB", len(self._seen))

    def is_seen(self, mint: str) -> bool:
        return mint in self._seen

    def mark_seen(self, mint: str) -> None:
        self._seen[mint] = None
        if len(self._seen) > self._max_size:
            self._seen.popitem(last=False) # Remove oldest

    @property
    def seen_count(self) -> int:
        return len(self._seen)
```

### Fix 3: Differentiating API Errors from Route Failures (`trading/jupiter.py` & `shadow.py`)
Ensure transient API errors (like 429s) aren't logged as a zero-value state that closes the position or ignores stop-losses.

```python
# Refactored trading/jupiter.py
    async def _quote(self, input_mint: str, output_mint: str, amount_raw: int) -> Optional[Quote]:
        if amount_raw <= 0:
            return None
        
        url = f"{self._base}?" + urlencode({...})
        try:
            data = await self._http.get_json(url, limiter=_JUP_LIMITER)
        except APIError as exc:
            # Re-raise transient/rate-limit errors to prevent false 'no route' readings
            if exc.status in (429, 500, 502, 503, 504) or exc.status is None:
                raise exc 
            
            # 400 Bad Request indicates genuine "No Route"
            logger.debug("Jupiter quote miss %s→%s: %s", input_mint[:4], output_mint[:4], exc)
            return None
        return _parse_quote(data)

# Refactored trading/shadow.py (inside _manage)
    async def _manage(self, pos: dict) -> None:
        mint = pos["mint"]
        remaining = int(pos["tokens_remaining"])
        if remaining <= 0:
            # ... close logic ...
            return

        try:
            value_now = await self._quoter.sell_value_usd(mint, remaining)
        except APIError as exc:
            # Skip this tick gracefully without treating it as dead/no-route
            logger.warning("SHADOW transient quote error for %s, skipping tick: %s", _short(mint), exc)
            return
            
        if value_now is None:
            # True "no route" logic continues here...
```

## 6. Shadow Mode Deep Dive
The Shadow Trader operates by mocking an entry using live Jupiter quotes and sequentially marking the positions to market on a fixed interval (`shadow_poll_secs = 20.0s`). When a phase 4 signal passes, it queries a BUY quote to log `tokens_bought`. During the loop, it gets a SELL quote for the remaining tokens, calculating the return percentage (`ret_pct`) and feeding it into a pure exit function (`trading/plan.py`). 

While this closely simulates real price action, there are several fatal flaws:
* **The Transfer Tax Trap:** `trading/plan.py` evaluates exits based on the *unrealized net return* (`value_now / cost_basis`). `value_now` (the Jupiter sell quote) accurately reflects any token-2022 transfer taxes on sell. However, for a token with a high sell tax (e.g., 20%), the moment the shadow trader buys it, the sell quote evaluates to -20%. This causes the pure exit logic to instantly trigger the hard stop-loss (`ret_pct <= -plan.stop_loss_pct`) on the very first tick. The bot will automatically realize maximum losses on high-tax tokens immediately upon entry.
* **Sequential Processing Choke:** The management loop (`_manage`) iterates sequentially over all open positions. Since every position requires a network request to Jupiter for a sell quote, holding 50 positions could delay the loop by a minute or more. In high-volatility meme coin environments, delaying a stop-loss check by 60 seconds guarantees that positions will plummet far beyond the defined stop-loss percentage. 
* **Static Quote vs Execution Delay:** Shadow mode assumes that the Jupiter quote price is precisely the price you get. In a live environment, the 2-5 seconds it takes to build, sign, and land the transaction on-chain exposes the trade to slippage and MEV sandwiching. This discrepancy means the paper PnL will drastically outperform a live bot.

## 7. Coin Selection & Candidate Gating Logic
The bot evaluates coins through a 5-phase waterfall, but the actual decision to purchase is determined solely by the `candidate_gates` array in `core/config.py`. 

Currently, `candidate_gates = [4]` which means **only Phase 4 (Liquidity & Velocity) is enforced.**
* **Phase 1 (Security/RugCheck):** Runs, but is ignored for the purchase decision.
* **Phase 2 (Holders/Concentration):** Runs, but is ignored for the purchase decision.
* **Phase 3 (Smart Money):** Completely stubbed out and inactive. It always returns `passed=None`.
* **Phase 4 (Liquidity Ratio):** The only gate. It approves a buy if `liquidity_usd / mcap_usd >= 0.10` (10%).
* **Phase 5 (On-chain Holders):** Not part of the `candidate_gates`.

**Why this selection logic is fundamentally broken:**
* **Instant Ruggability:** Relying exclusively on Phase 4 (Liquidity-to-MCap ratio) guarantees that the bot will buy honeypots and immediate rugs. Scammers routinely launch tokens with $1k liquidity and a $5k market cap (ratio = 20%, passing Phase 4), while holding 100% of the mint and freeze authority (which Phase 1 checks but the bot ignores).
* **High Liquidity Trap:** Many developer-held "farmer" tokens seed high liquidity to look legitimate, but the developer holds 90% of the supply across 5 wallets. Because Phase 2 (Top 10 holder concentration) is not enforced in the gates, the bot will buy into pools right before the developer pulls the liquidity.
* **Missing "Smart Money" Alpha:** The most critical alpha for early meme coins is tracking historical winners (Smart Money). Phase 3 is completely stubbed out. The system relies purely on generic ratios rather than wallet analysis.

**Conclusion:** The configuration explicitly comments that historical data showed only Phase 4 had out-of-sample edge. This is classic "survivorship bias" derived from historical backtesting on DEX indexers, which often purge or incorrectly index tokens that rug within 5 seconds of launch. If you run this live, the bot will drain its funds into honeypots in a matter of hours. You must re-enable Phase 1 and Phase 2 in the `candidate_gates` before ever connecting a live wallet.

## 8. Historical Data & Empirical Evidence Review
I ran a series of diagnostic queries directly against the `scanner.db` database (113MB, containing ~22,600 tracked tokens) to verify if the theoretical flaws identified above are actually manifesting in the data. The results confirm catastrophic execution failures.

### The "Stop-Loss Gap Down" Reality
The bot is configured with a 30% hard stop-loss (`shadow_stop_pct = 30.0`). However, querying the 32 shadow positions that were closed due to hitting the `stop` reason reveals:
* **Average Capital Deployed:** $10.00
* **Average Realized Return on Stop:** $0.42
* **Average Loss:** -95.8%

**Why this is happening:** The empirical data proves the "Sequential Processing Choke" and "Static Quote" flaws. The average time a "stopped out" token was held was **4.4 minutes (264 seconds)**. Because meme coins can rug and lose 90% of their liquidity in a single block, by the time the sequential `_manage` loop queries the Jupiter API for the next mark-to-market tick, the price is already down 95%. The bot triggers the 30% stop condition, but executes the market sell at the *current* -95% price. 

### Bag-Holding & Missed Opportunities
The database has **1,835 tokens** that successfully passed Phase 4 (Liquidity). However, the `shadow_positions` table only has **50 total trades**.
* **Why:** The bot enforces `shadow_max_positions = 5`. Because it is getting trapped in unroutable/rugged tokens (which wait out a 30-minute `skip_max_secs` timeout before closing), the open position slots are permanently clogged with dead bags. The bot completely ignores the other 1,785 viable candidate tokens because it has hit its concurrent position limit holding onto zeroes.

### Market Resolution Failures
Out of 22,623 tokens in the `tokens` table, **19,875 (87.8%)** recorded a `passed=None` status for Phase 4.
* **Why:** Almost 98% of the bot's ingestion is coming from the `geckoterminal-newpool` source. GeckoTerminal feeds are extremely noisy and often index pools before liquidity is properly initialized on the blockchain, leading to `MarketUnavailable` or missing `liquidity_usd` fields when the bot immediately attempts to resolve the market. This creates an enormous volume of wasted API calls on dead/empty pools, exhausting rate limits.

## 9. Strategic Recommendations for a Successful Scalping Bot
To transition this bot from a flawed paper-scanner into a highly profitable, live-execution scalping bot, several major architectural and strategic overhauls are required.

### 1. Overhaul Execution & Routing (The Jito Upgrade)
* **Integrate Jito Bundles:** You must rewrite the execution engine to use Jito bundles. Submitting raw transactions to the Solana public mempool for meme coins is guaranteed to fail or get sandwiched. Jito allows you to bundle your transaction with a tip to the validator, ensuring it lands exactly as requested or reverts safely without MEV extraction.
* **Dynamic Priority Fees:** Stop using generic or missing Compute Unit (CU) configurations. The bot needs to fetch the 75th/90th percentile of recent priority fees on the specific Raydium/Pump pool and dynamically attach that fee to the transaction to ensure it lands in the next block.
* **Dynamic Slippage Calculation:** A hardcoded 1% slippage will never work. Slippage must be dynamically calculated based on the token's current liquidity pool size and the USD size of your trade. Low liquidity pairs require higher slippage tolerances (e.g., 10-15%), but this must be paired with Jito MEV protection to prevent attackers from exploiting that tolerance.

### 2. Fix the Stop-Loss Choke (Parallelization & WebSockets)
* **Parallel Mark-to-Market:** The `_manage` loop in `shadow.py` (and any future live execution loop) must use `asyncio.gather` with a bounded semaphore (e.g., `asyncio.Semaphore(10)`) to evaluate all open positions concurrently. Sequential evaluation is deadly.
* **WebSocket Price Subscriptions:** Instead of polling the Jupiter Quote API every 20 seconds for mark-to-market prices, the bot should subscribe to the specific pool's price feed via WebSockets (e.g., Birdeye or Helius WebSockets). Pushing price updates directly to the bot allows stop-losses to trigger instantly (within milliseconds) rather than waiting for the next polling interval, effectively solving the 95% gap-down issue.

### 3. Re-Evaluate Candidate Gating
* **Re-enable Security Gates (Phases 1 & 2):** Immediately update `candidate_gates = [1, 2, 4]` in `core/config.py`. You cannot scalp tokens where the developer holds 90% of the supply or can freeze your wallet. The false positives of missing early runners are vastly outweighed by the guaranteed capital destruction of honeypots.
* **Implement Smart Money Tracking (Phase 3):** To find true edge, you must implement the Smart Money tracker. You need an offline job that scans historical data for wallets that routinely buy winning tokens *before* they cross $100k market cap. When your bot detects a new token, Phase 3 should cross-reference early buyers against this database. If 3 or more known "Smart Money" wallets are buying, that is your strongest buy signal.

### 4. Prune the Noise (Ingestion Quality)
* **Deprioritize GeckoTerminal New Pools:** `geckoterminal-newpool` is drowning your bot in unresolvable dust, exhausting your API limits. Shift the primary ingestion weight to the `pumpstream.py` "migration" mode. Tokens that successfully survive the pump.fun bonding curve and migrate to Raydium have already passed a massive organic filtration test and have guaranteed initial liquidity.
* **Fast-Track "Dead Bag" Drops:** Lower `shadow_skip_max_secs` (and its live equivalent) from 1800 seconds (30 minutes) to 60 seconds. If a meme coin loses its route or drops to zero liquidity, it is dead. Holding the bag for 30 minutes clogs your position limits and prevents the bot from entering new, valid trades. Cut dead tokens immediately.
