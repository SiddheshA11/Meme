# Solana Token Paper-Trading Scanner — Session Handover

_Last updated: 2026-06-18 (session 8). Python 3.11 async._

> **Session 8 — Concentrate the Edge (in progress).** Active plan: `PLAN_SESSION8.md`.
> Thesis: `fresh_snipe` (+$654 corrected, 65% win) is the only profitable strategy;
> 4 checkpoint strategies are structurally broken (enter 25–60m late, zero timecap exits).
> The edge is the EXIT not entry selection. Session ships: (1) `fresh_snipe_pro` — new
> strategy with entry-liq $5–150k AND buys≥sells gate + config-driven route deny-list
> (Whirlpool/pool:orca/pool:?), runs A/B alongside `fresh_snipe`; (2) defund 6 losing
> checkpoint strategies (keep registered for counterfactual logging); (3) fix dark on-chain
> parse (`_concentration(corrected=True)` not excluding pool vault); (4) faster rug-exit
> (liquidity-pull trigger). **Phase 0 (baseline + tests) is complete.** Phase 2+3 is next.

> **Session 7 — paper→live realism (Tier 1).** Goal: make shadow P&L a CONSERVATIVE,
> trustworthy benchmark for live trading. Shipped: (1) **live pool reserves** — pool
> fills now price off CURRENT on-chain vault balances via Alchemy RPC instead of the
> 1–5 min stale discovery snapshot (validated: pumpswap matches DexScreener within
> ~1–5%); (2) **cost model** — per-tx fee + Jito tip + residual slippage haircut
> subtracted from every fill (`trading/costs.py`); (3) **latency + miss model** —
> entry deferred ~3 s (detection→land), and a run-up past the slippage cap in that
> window books the trade as a MISS. All three default ON, gated on `SOLANA_RPC_URL`
> for the live-reserve piece (graceful fallback to snapshot pricing without it).
> See §9 for the full realism design + the remaining Tier 2 options.

---

## 1. Session Summary

A **Solana memecoin paper-trading scanner + multi-strategy backtesting lab**. It
discovers new tokens from multiple sources, runs a 5-phase filter waterfall (paper
mode: every phase always runs + persists, even rejects = the control group),
forward-tracks price + liquidity + trading-flow of **every** token at 10 horizons,
and now runs **10 trading strategies in parallel** in shadow (paper, real Jupiter/
pool quotes, no money), each tagged for head-to-head comparison.

**The current focus (session 3): make the bot highly profitable in shadow, by
testing many hypotheses on high-quality data, so a winning approach can be chosen
this weekend → tiny live money Monday.**

The big shifts this session:
- **Exit redesign → runner profile** (catch the explosions, the validated meta).
- **Direct-venue execution** (pool quoter) → unblocked ~85% of "no route" tokens.
- **High-speed scalp config** (90 slots, 5s poll) — but execution layer is paper.
- **Multi-strategy framework** — 10 parallel hypotheses + per-strategy attribution.
- **Counterfactual eligibility logging** — every token each strategy *would* enter,
  so analysis isn't limited to the 9 paper slots (thousands of virtual trades).
- **Data-quality overhaul** — DexScreener batch resolver (miss rate ~0), trading-
  flow capture, glitch cleanup, fixed hang/429 bugs.
- **On-chain enrichment found DARK + being fixed** (see §6 — current blocker).

**Session 4 (2026-06-17) — data-driven PnL fixes (see `PLAN.md` for the full plan):**
- **Honest read of `strategy_insights.md`:** the realized book was **−$141.56/200 trades**,
  net negative; +$222 of it was ONE moonshot (AlphaQ #163). The business is fat-tailed
  (~78% rug, 2.5% 10x), NOT a scalping business — so the verdict was *fix per-trade
  expectancy first, scale frequency second, go live third* (NOT insights §3's "scale to
  300 slots now", which multiplies a negative number). HumidiFi is the worst bleeder
  (−$106/45) — insights §4 wrongly KEPT it; we chose not to ban anything yet to preserve
  counterfactual tracking.
- **A1 — real instant-spread gate** (`SHADOW_MAX_ENTRY_SPREAD_PCT`, default 15%): the
  spread check insights §2 *described* didn't exist — only a binary honeypot (sell==None).
  Now rejects severe round-trip taxes at entry.
- **A2 — last-known-good exit** (`SHADOW_STALE_MARK_*`): unquotable-but-alive positions
  (Jupiter 429'd while the tracker still sees deep liquidity) close as `stale_exit` at the
  snapshot mark instead of a fake −100% `no_route` total loss.
- **A4 — budgeted on-chain pipeline BUILT (dormant)** — see §6.
- New close reason `stale_exit`; in analysis treat it as a real (often non-total-loss)
  outcome and `no_route` as a confirmed rug.

**Session 5 (2026-06-17) — trade analysis + data hygiene (no gates added):**
- **Full trade analysis run** (310 closed positions, 7 strategies). Key findings:
  - `fresh_snipe` is the clear winner: 67% win rate, +$1,607 PnL distributed across 90
    trades (top 1 trade = 14% — real signal, not luck).
  - **Entry timing is the #1 differentiator**: winners enter at ~1.7m median token age,
    losers at ~43m. Checkpoint strategies enter 25× later and arrive after the move.
  - **Liq/MC 100–200% = 68% win rate** vs 0% at 50–100% (the death zone).
  - **Liq $5–50k sweet spot** (62–69% win rate). Below $5k: 0–12%.
  - **B/S ratio at entry**: winners 4.8× vs losers 1.7× — strong signal.
  - **16 phantom -100% stops** across 4 mints (HumidiFi/GoonFi/AlphaQ/Quantum DEXes):
    tokens that pumped 5–6× in 1 min but triggered stop at 4–19s from a bad first mark.
- **B1 — min-hold stop guard** (`SHADOW_MIN_HOLD_STOP_SECS=30`, default 30s): hard stop
  cannot fire during the first 30s of a position. If the mark would trigger it, the tick
  is skipped and the next poll is used. Eliminates first-tick mark collapses on exotic
  DEX routes from corrupting the stop signal. NOT a gate — every token is still entered.
- **B2 — entry snapshot columns** on `shadow_positions`: `entry_liq_usd`, `entry_mcap_usd`,
  `entry_buys`, `entry_sells` captured at position open (from T0 snapshot). Allows clean
  analysis of entry conditions without imprecise joins back to `price_snapshots`. Existing
  closed positions have NULLs; new positions from this session forward have values.
  `t0_snapshot()` now also returns `buys`/`sells` fields.
- **B3 — clean rug definition in `scripts/strategy_compare.py`**: rug count now requires
  `close_reason IN ('stop', 'no_route')` — the 12 `no_route` positions that closed with
  positive returns (up to +274%) no longer inflate the rug rate.

---

## 2. Architecture & Key Decisions

| Decision | Why |
|---|---|
| **Paper mode: all phases always run + persist** | Forward returns of *rejected* tokens = the control group for measuring edge. |
| **Multi-strategy parallel testing** | Run competing entry hypotheses on the same feed, tag each position, let the DATA pick the winner — not a hunch. |
| **Counterfactual eligibility log** | Each strategy's 9 paper slots are too thin to decide. Recording every eligible token (slot-independent) + forward tracking = full-population backtest per hypothesis. |
| **Runner exit (moonbag ON)** | Research + our data: profitability = make winners HUGE to pay for 70-80% losers. The earlier "moonbag off" capped winners at +25% and was net-fatal. |
| **Direct-venue PoolQuoter** | ~85% of fresh candidates have no Jupiter route at entry (pool not indexed yet). Quote against the native AMM reserves instead (constant-product). |
| **Per-position venue lock** | Pool quotes use synthetic raw units; Jupiter uses real decimals — a position MUST mark/exit via the venue that opened it (route_label dispatch). |
| **DexScreener batch resolve** | Forward tracker was Gecko-rate-limited (30% miss). Batch endpoint (30 mints/call, 250/min) resolves the indexed bulk cheaply; only fresh misses fall to Gecko. |
| **Budgeted on-chain enrichment** | Calling RPC per-token blew the free tier on day 1. Cap to a daily budget, spent only on candidates. (IN PROGRESS — §6.) |
| **Survival > market cap** | Migrated/survived tokens 2x at ~27% vs 3.4% for raw new pools. mcap-at-discovery rugged MORE (those are pumps caught at the top). |

---

## 3. Current State

### Running now
- **Daemon up** (`make daemon` / `make daemon-status`): supervised scanner +
  dashboard + caffeinate. Dashboard http://localhost:8080.
- **10 strategies live in shadow** (paper), 90 slots even-split (9 each), poll 5s.
- **~30k tokens** forward-tracked; data cleaned (glitches purged, false-delists fixed).
- **262 tests pass** (`make test` — session 8 baseline; see §8 for the shutdown-hang fix needed to get clean exits).

### The 10-strategy roster (`SHADOW_STRATEGIES`, `trading/strategies.py`)
**Discovery-time** (evaluated at T0 in the worker):
- `fresh_snipe` — control: every P4 candidate.
- `migration_survivor` — only pumpfun-migration source (survival; 27% vs 3.4%).
- `established_mover` — only geckoterminal-trending source.

**Checkpoint-time** (evaluated by the forward tracker at 5m/15m/30m/1h via
`ShadowTrader.evaluate_checkpoint`; gated by each strategy's `intervals`):
- `deep_liquidity` (≥$30k) · `liq_mcap_sweet` (90-150%) ·
  `age_liquidity_survivor` (30m/1h alive+liquid+>-50%) ·
  `dip_buy_survivor` (peaked ≥30%, now -20..-40% off peak) ·
  `momentum_strength` (up≥50% + holders rising + buys>sells) ·
  `volume_surge` (vol≥$5k + buys≥2×sells) · `holder_growth` (holders +50%).

Thresholds are first-guess hypotheses — tune from the leaderboard.

### Exit = PRINCIPAL-BACK RUNNER (`core/config.py` shadow_*)
stop -20% · min hold 30s before stop fires (bad-first-mark guard) ·
ladder `50:0.5` (sell 50% at +50%, recover ~75% principal) ·
moonbag ON, trail 50% (wide — survive memecoin pullbacks), cap 2h ·
stagnation 8min · min pool age 90s (instant-rug filter) ·
impact gate 8% · Jupiter marks throttled to 20s (pool marks free).

### Data-collection stack (today's deliverable = robust data)
- **Discovery**: DexScreener poller, GeckoTerminal new_pools+trending (carries
  pool address/dex/price/reserve), pump.fun migration WS.
- **Forward tracking**: price/liq/mcap + **trading flow (buys/sells/volume)** +
  holder_count, at 10 horizons. DexScreener batch resolver (miss rate ~0).
- **Pool capture** (`pools` table): venue state for the PoolQuoter.
- **Counterfactual log** (`strategy_signals`): every strategy's eligible tokens.
- **On-chain enrichment** (`onchain_signals` table): budgeted concentration —
  IN PROGRESS (§6).

### Two analysis tools (the weekend decision)
- `scripts/hypothesis_report.py` — **counterfactual** per-strategy edge over the
  FULL eligible population (peak/win/rug/2x). The decision tool.
- `scripts/strategy_compare.py` — **actual** paper trades w/ real fill model.
  (Early read: fresh_snipe on the new runner exit ~+$233/19 trades, 0% rug — the
  exit redesign works; small sample.)

---

## 4. ✅ Done (sessions 3–5 — 2026-06-17)

1. **Jupiter hang bug + 429 throttle.** 30 pos × 5s poll 429-stormed Jupiter →
   marks raised APIError → positions hung open 60+ min (no stop/stagnation ever
   evaluated). Fix: APIError now counts toward staleness (close if unmarkable past
   `skip_max_secs`); Jupiter marks throttled to `shadow_jupiter_mark_secs` (20s);
   pool marks stay free. 429s ~50/min → ~6/min, stale positions 8→0.
2. **Exit redesign → runner profile** (see §3). Reversed the earlier moonbag-off
   (it capped winners at +25% while losses ran to -100% — mathematically fatal;
   tokens peaked +296%/+375%, we realized +10%/+25%). Plus 90s min-pool-age gate.
3. **Direct-venue execution.** `trading/poolquote.py` (PoolQuoter — constant-product
   fills from captured pool reserves, reuses `validate.slippage_fill`),
   `trading/router.py` (RouterQuoter: Jupiter-first, pool fallback; sells dispatch
   by venue). Unblocked the ~85% "no route" tail.
4. **High-speed config**: max_positions 5→90, poll 20s→5s.
5. **DexScreener batch resolver** (`ingest.marketdata.resolve_markets_batch`):
   forward `_tick` batch-resolves due mints (≤30/call), prefetched into `_snapshot`;
   miss rate ~0 (was 30%, Gecko-bound). `_TICK_BATCH=150`.
6. **Replacement-race fix**: worker no longer closes positions (was a two-writer
   race vs the manage loop). At capacity → skip cleanly.
7. **Data cleanup** (backup `backups/scanner-precleanup-*.db`): wiped all shadow
   trade history (broken-config), deleted 493 glitch snapshots (>50× T0 w/ <$500
   liq, + impossible millions-×). Preserved 10 high-mult-with-real-liquidity rows
   (likely real moonshots).
8. **Trading flow capture**: `buys`/`sells`/`volume_usd` on `price_snapshots`
   (free from the DexScreener payload, was discarded). Feeds momentum strategies.
9. **Multi-strategy framework** (`trading/strategies.py`): 10 strategies, `strategy`
   column + per-(mint,strategy) unique index, even-split budgets, discovery +
   checkpoint kinds, checkpoint hook in the forward tracker. `scripts/strategy_compare.py`.
10. **Counterfactual eligibility log** (`strategy_signals` table + `record_strategy_signal`,
    logged for every eligible strategy in consider_entry/evaluate_checkpoint,
    decoupled from slots). `scripts/hypothesis_report.py`.
11. **Corrected concentration** (`ingest/helius.py` `_concentration(corrected=True)`):
    excludes pool vaults (authority program-owned vs system wallet) → real holder
    concentration. Fixes WHY "concentration didn't separate rugs" (we measured
    pool-inclusive ~99% for all). Tested; can't COLLECT yet (§6).
12. **Found + began fixing the dark on-chain pipeline** (§6).

**Session 4 additions:**
13. **A1 — real instant-spread gate** (`SHADOW_MAX_ENTRY_SPREAD_PCT`=15%).
14. **A2 — last-known-good stale exit** (`SHADOW_STALE_MARK_*`).
15. **A4 — budgeted on-chain pipeline** (dormant until private RPC set, §6).

**Session 5 additions:**
16. **Full trade analysis** (310 closed positions, 7 strategies). Identified top
    entry signals: token age at entry (1.7m winners vs 43m losers), liq/mc 100–200%
    (68% win rate), liq $5–50k sweet spot, B/S ratio >4×.
17. **B1 — min-hold stop guard** (`SHADOW_MIN_HOLD_STOP_SECS`=30s, `core/config.py`,
    `trading/shadow.py`): suppresses hard stop on first-tick bad marks from exotic
    DEX routes. Eliminates 16-position phantom-stop cluster without gating entries.
18. **B2 — entry snapshot on `shadow_positions`** (`entry_liq_usd`, `entry_mcap_usd`,
    `entry_buys`, `entry_sells`): `storage/db.py` migration + `open_shadow_position`
    signature + populate in `trading/shadow.py` `_attempt_entry`. `t0_snapshot()`
    now returns `buys`/`sells`. New positions from session 5 onward have values.
19. **B3 — clean rug definition** in `scripts/strategy_compare.py`: rugs now require
    `close_reason IN ('stop', 'no_route')` — positive-return `no_route` positions
    excluded from rug count.
20. **Dashboard redesign** (`dashboard.py`): strategy leaderboard at top, separate
    open / closed sections with strategy badges + peak return, collapsed funnel/survivors/
    feed, cleaner header with P&L chip, win rate chip, trade count chip.

**Session 8 additions (2026-06-18 — Phase 0 only so far):**
29. **Phase 0 baseline captured.** Liquidity-corrected: `fresh_snipe` +$653.98 / 65% win;
    all checkpoint strategies negative. Backup at `backups/scanner-20260618-143507.db` (245 MB).
    This is the Phase 6 comparison baseline for `PLAN_SESSION8.md`.
30. **`make test` shutdown-hang fixed.** `conftest.py` monkeypatches `aiosqlite.core.Connection.__init__`
    to mark worker threads `daemon=True` before they start. Root cause: `storage/db.py:get_db()`
    caches connections that are never closed; aiosqlite 0.22 worker threads are non-daemon and
    blocked `threading._shutdown` after all 262 tests passed. Production code unchanged; fix is
    test-infrastructure only. Also killed 8 orphaned `pytest` processes (PPID=1, 1–3.5 hrs old)
    left by prior session's background hook runners. `pytest-timeout` installed in `.venv` (dev-only)
    for future hang diagnosis.

**Session 6 additions (overnight 2026-06-18):**
21. **Per-strategy ScaleOutPlan** (`trading/strategies.py`): each strategy gets its
    own tuned plan — discovery stays 30% stop / 30min stagnation / break-even stop
    after rung 0; checkpoint-early (5-15m) gets 40% stop / 15min stagnation; checkpoint-
    mid (15-60m) gets 45% stop / 10min stagnation. Break-even stop (after first rung at
    +50%, stop moves to 0%) added for ALL strategies. Fixes: `age_liquidity_survivor`
    was bleeding $214 from 30% stops on already-volatile tokens; checkpoint stagnations
    were wasting capital for the full 30min.
22. **`entry_token_age_secs` + `entry_source` columns** (`storage/db.py` migration +
    `open_shadow_position` + `_attempt_entry`): how old the token was at entry (key
    signal: winners avg much younger than losers); which poller sourced it. New
    positions from session 6 forward have values.
23. **`skip_max_secs` reduced** 1800→1200s (dead-token close 10 min faster).
24. **Dashboard "Entry insights" panel**: winner vs loser entry conditions (liq, mc,
    age, B/S ratio, avg ret) shown side-by-side per strategy. Collapses open by default.
25. **Dashboard: hold_secs + entry_liq + entry_age** on closed position rows.
26. **Dashboard: win rate + total trade count** chips in header.
27. **`scripts/strategy_compare.py` v2**: adds hold-time breakdown, win-hold vs all-hold,
    entry condition medians per strategy (winner / loser).
28. **`scripts/hypothesis_report.py` v2**: adds exit-reason breakdown, gate-candidate
    suggestions (threshold auto-computed from winner/loser averages), paper trade summary
    section, counterfactual 5x% column.

---

## 5. Next Steps

**The active plan is `PLAN_SESSION8.md` — "Concentrate the Edge".** Phase 0 complete.
Sequence: Phase 2 + Phase 3 ship together (one daemon restart), then Phase 1, 4, 5, 6.

> `PLAN.md` (Phase A→B→C arc) remains valid as the macro roadmap; A1, A2, B1–B3 shipped; A4 built+dormant.

**Immediate next step (Phase 2+3):**
- Add `fresh_snipe_pro` to `trading/strategies.py` (predicate: candidate AND liq $5–150k AND buys≥sells; config-driven route deny-list for Whirlpool/pool:orca/pool:?).
- Reorder `shadow.py:consider_entry` to fetch T0 before eligibility check so the predicate can read entry_liq/buys/sells.
- Remove 6 checkpoint strategies from `SHADOW_STRATEGIES` default in `core/config.py` (keep in `_REGISTRY` for counterfactual logging).
- Run `make test` green → `make daemon`.

**Immediate (user):** set `SOLANA_RPC_URL` to a non-Helius free RPC (Alchemy/QuickNode/
Chainstack — §6) → `make daemon`. That alone lights up on-chain collection.

**The decision (let data accumulate first):** run `python3 scripts/hypothesis_report.py`
(counterfactual) cross-checked with `strategy_compare.py` (real fills) to pick the best
1-2 strategies (or a combo). Measure on `EV_robust` (PnL excluding the top winner).
Key signals to watch once `entry_liq_usd` / `entry_buys` / `entry_sells` accumulate:
- Gate on liq/mc 100–200% (68% win rate) vs 50–100% (0%)
- Gate on entry liq ≥ $5k (0% win rate below $5k)
- Gate on B/S ratio ≥ 2× at entry (winners 4.8×, losers 1.7×)
- NOTE: `stale_exit` is already handled cleanly in analysis. `no_route` with positive
  return no longer inflates rug counts (B3 fix).

**Monday:** tiny live ($5-10) on the chosen strategy. REQUIRES the unbuilt Phase 2
execution+safety layer (wallet, real swap submit, kill switch, daily-loss breaker,
size caps, dry-run→live arming). User said this is "easy to implement" — not yet built.

**Research-backed profitability levers (web-sourced, mapped to our data):** the meta
is avoid-rugs + make-winners-huge (we're aligned on exits). Untapped edges, ranked:
1. **Smart money / copy-trading** — follow proven-profitable wallets. We can
   SELF-DERIVE this: mine the early buyers of our forward-tracked WINNERS → wallets
   that repeatedly buy winners early = our own smart-money list. (Needs §6 RPC.)
2. **Bundle/sniper detection** — first-buyers funded from one source / bundle <5%.
   The first-buyer RPC parse (getSignaturesForAddress + getTransaction). (Needs §6.)
3. **Corrected concentration** — collection pipeline now BUILT (§6); needs a working
   RPC to collect, then validate `real_top10_pct` separates rugs → promote to gate.

The budgeted-enrichment pipeline (§6) is now built, so corrected concentration is
RPC-blocked only (not code-blocked). The first-buyer/bundle parse (levers 1–2, the
**wallet-intelligence module**) is still an unbuilt keystone — but it reuses the same
budget discipline now in place, so it's a smaller build than before.

---

## 6. ⚠️ CURRENT BLOCKER + IN-PROGRESS BUILD: on-chain data is dark

**Discovered:** on-chain enrichment has been collecting NOTHING. Three causes:
1. **`helius_enabled` bug** — property returned `False` despite "Always True"
   docstring → P5 on-chain enrichment silently OFF the whole time. **FIXED**:
   now auto-enables ONLY when a private RPC is set (`SOLANA_RPC_URL` != public
   default), else stays off (won't hammer the dead public endpoint).
2. **Public mainnet RPC 429s** on `getTokenLargestAccounts` / `getMultipleAccounts`
   (the heavy methods concentration + wallet-intelligence need) — even single calls.
3. **Solscan public holder API is dead** (0 reads/hour).

**The real lesson (user):** a free RPC key alone won't fix it — the previous key
**blew its monthly limit on DAY 1** because P5 called per-token (~9k tokens/day ×
multiple heavy calls). The fix is **budgeted enrichment**: cap to a daily budget,
spent only on CANDIDATES, so a free tier lasts the month.

**✅ BUILT + TESTED (session 4 — 2026-06-17). The pipeline is complete and DORMANT
until a private RPC is set:**
- ✅ `onchain_signals` table in `storage/schema.sql` AND guarded in `db._migrate`.
- ✅ `storage/db.py`: `upsert_onchain_signals(mint, signals)` (COALESCE on conflict),
  `get_onchain_signals(mint)`, `count_onchain_enriched_since(ts)`,
  `onchain_already_enriched(mint)`.
- ✅ `core/config.py`: `onchain_daily_budget` (default 300) and
  `onchain_enrich_in_waterfall` (default False).
- ✅ `main.py` worker `_onchain_enrich` (after `run_waterfall`): P4-candidate AND
  `settings.helius_enabled` AND not already enriched AND
  `count_onchain_enriched_since(utc_midnight) < onchain_daily_budget` →
  `onchain_signals(http, mint, settings)` → `upsert_onchain_signals`. Best-effort,
  never raises out.
- ✅ `filters/phase5_onchain.py`: when `onchain_enrich_in_waterfall` is False
  (default) P5 returns `passed=None` "deferred to budgeted enrichment" — NO per-token
  RPC. `tests/test_phase5_gate.py` updated (gate-logic tests set the flag True).
- ✅ `tests/test_onchain_budget.py`: DB helpers + budgeted path (dormant w/o RPC,
  candidate-only, once-per-mint, daily-budget cap, empty-signals-not-stored).

**THE UNBLOCK (only remaining step — user action):** set `SOLANA_RPC_URL` to a private
RPC in `.env`, then `make daemon`. Enrichment then collects ≤`onchain_daily_budget`
candidates/day → validate `real_top10_pct` separates rugs → promote to an entry gate →
build the first-buyer/bundle parse (same budget discipline) → self-derive smart-money.

**RPC provider (user HAS EXHAUSTED Helius — 2026-06-17):** Helius free tier is spent.
But the day-1 blowup was the OLD per-token path; WITH the daily budget now in place the
load is ~300 candidates × ~4 heavy calls ≈ ~1.2k calls/day ≈ ~36k/month — which fits
nearly every free tier. All are drop-in (standard JSON-RPC; only `SOLANA_RPC_URL`
changes, no code). Ranked options:
- **Alchemy** (recommended) — ~300M compute units/mo, full method support, reliable.
- **QuickNode** — ~10M credits/mo. **Chainstack** — 3M req/mo. **dRPC** — multi-backend.
- **PublicNode** — keyless free fallback (try first for zero signup).
- A *fresh* Helius key or next month's reset would now survive too (budget is the fix).
- Non-RPC fallback: `BIRDEYE_API_KEY` (already in config) — Birdeye token-security/holder
  endpoints could replace raw RPC, but that needs a code change in `ingest/helius.py`.

---

## 7. Codebase map (all under `/Users/siddheshagarwal/Meme/`)
```
core/config.py            settings; helius_enabled→private-RPC-gated; shadow_* runner
                          exit + 90 slots + strategies; spread gate + stale-mark guard;
                          onchain_daily_budget + onchain_enrich_in_waterfall
core/http.py              HTTPClient, retry/backoff, 429 cap
core/ratelimit.py         token-bucket limiter (start_full=False on ext APIs)
ingest/poller.py          DexScreener poller; RawToken (+pool fields)
ingest/geckopoller.py     new_pools+trending; PoolRecord (pool addr/dex/price/reserve)
ingest/pumpstream.py      PumpPortal WS (migration mode)
ingest/marketdata.py      resolve_market + resolve_markets_batch (DexScreener batch);
                          MarketUnavailable; pool_liquidity (DBC)
ingest/helius.py          on-chain: corrected concentration (pool-excluded); DORMANT
                          until a private RPC (§6 — Helius exhausted). Solscan API dead.
filters/phase1..5         waterfall phases; phase5 = on-chain — DEFERS (no per-token RPC)
                          to the budgeted worker step by default (§6)
filters/waterfall.py      orchestrates phases, paper-mode persist-all
tracking/forward.py       durable scheduler; DexScreener batch; trading-flow capture;
                          calls shadow.evaluate_checkpoint after each snapshot
storage/db.py             aiosqlite; strategy/onchain/pools/signals helpers + migrations;
                          open_shadow_position: entry_liq/mcap/buys/sells/token_age/source;
                          t0_snapshot() returns buys/sells
storage/schema.sql        tokens, phase_results, price_snapshots(+flow), pools,
                          strategy_signals, onchain_signals,
                          shadow_positions(+strategy +entry_liq/mcap/buys/sells/age/source),
                          shadow_fills, scheduled_checks
trading/plan.py           ScaleOutPlan + pure evaluate_exit (runner profile)
trading/jupiter.py        keyless Jupiter quote client
trading/poolquote.py      PoolQuoter — native-AMM fills (no aggregator)
trading/router.py         RouterQuoter — Jupiter-first, pool fallback, venue-locked sells
trading/strategies.py     10 strategies; per-strategy ScaleOutPlan (stop/stagnation tuned
                          by entry timing); break-even stop after rung 0 on ALL strategies
trading/shadow.py         ShadowTrader: multi-strategy entry/manage; checkpoint hook;
                          eligibility logging; Jupiter-mark throttle; hang fix; spread
                          gate (A1) + last-known-good stale_exit (A2) +
                          min-hold stop guard (B1) + entry snapshot (B2+entry_age+source)
main.py                   wires pollers+workers+tracker+shadow; _onchain_enrich budgeted
                          candidate-gated enrichment step (§6)
analyze/backtest/gateedge/strategy/missed/validate/tradesim   analysis suite
scripts/strategy_compare.py    per-strategy ACTUAL paper-trade leaderboard
scripts/hypothesis_report.py   per-strategy COUNTERFACTUAL edge (full eligible pop)
scripts/supervise.sh           restart-on-crash supervisor
Makefile                  run/daemon/test/analyze/validate/tradesim/backup/...
```
Memory: `~/.claude/projects/-Users-siddheshagarwal-Meme/memory/` —
`live-trading-plan.md` (the running session log — most detailed),
`gecko-liquidity-capture.md`, `holder-growth-exit-signal.md` (rug-tracking + flow).

---

## 8. Gotchas (read before changing things)

- **`make test` hung at exit (FIXED).** `storage/db.py:get_db()` caches `aiosqlite` connections
  that are never closed. aiosqlite 0.22's worker threads are **non-daemon**, so after tests finish
  Python blocks forever in `threading._shutdown` waiting to join them. Tests PASS — the hang is at
  interpreter exit. Fixed by a monkeypatch in `conftest.py` that sets `self._thread.daemon = True`
  inside `Connection.__init__` before the thread starts. If `make test` appears stuck past ~210s,
  check for orphaned `pytest` processes (`pgrep -fl pytest`); prior session background hook runners
  left 8 such processes (PPID=1, running 1–3.5h). Kill them before trusting test timing. Install
  `pytest-timeout` (`pip install pytest-timeout`) and add `--timeout=40 --timeout-method=thread`
  to distinguish a true per-test hang from the suite's normal 3.5 min wall-clock time.
- **PEAK return is look-ahead** (backtest/gateedge). `validate.py` = the truth
  (realized, slippage, out-of-sample, MEDIAN — robust to fat-tail glitches).
- **price_snapshots has GLITCH peaks** (bad ticks: millions-× with ~$0 liq).
  ALWAYS filter peak analysis by `liquidity_usd > 500` (or use median, not mean).
- **~21% of returns are exactly 0.0%** — stale/repeated DexScreener prices. A
  known data-quality caveat; account for it in analysis.
- **Pool vs Jupiter raw-unit scale**: pool quotes use synthetic 1e6 units, Jupiter
  uses real decimals. A position must mark/exit via the venue that opened it
  (route_label dispatch in RouterQuoter). NEVER cross venues mid-position.
- **Jupiter free tier 429s hard** at high volume → marks throttled to 20s for
  Jupiter-routed positions (pool marks are free DB reads). A position unmarkable
  past `skip_max_secs` is force-closed (no infinite hang).
- **On-chain (RPC) data needs a PRIVATE rpc + a daily budget** (§6). The public
  endpoint 429s on getTokenLargestAccounts; per-token calls blow free tiers day 1.
  Helius free tier is EXHAUSTED — use Alchemy/QuickNode/Chainstack (drop-in, §6).
- **Spread gate + stale-mark guard default ON** (session 4). `SHADOW_MAX_ENTRY_SPREAD_PCT`
  (15%) rejects severe round-trip taxes at entry; set 0 to disable. Unquotable-but-alive
  positions now close as `stale_exit` (marked at last-known-good snapshot), NOT `no_route`.
  In PnL analysis treat `stale_exit` as a real outcome, `no_route` as a confirmed rug.
- **Min-hold stop guard** (`SHADOW_MIN_HOLD_STOP_SECS=30`, default on). Hard stop cannot
  fire during the first 30s of a position — if it would, that tick is skipped. Prevents
  first-tick mark collapses on exotic Jupiter DEX routes (HumidiFi, GoonFi, AlphaQ, etc.)
  from booking a -100% stop on a token that was actually pumping. Set to 0 to disable.
- **entry_* columns on shadow_positions** (session 5+): `entry_liq_usd`, `entry_mcap_usd`,
  `entry_buys`, `entry_sells` from T0 snapshot; `entry_token_age_secs` (token age at open,
  session 6+); `entry_source` (poller origin, session 6+). NULL on older positions. For
  `fresh_snipe` these are exact; for checkpoint strategies T0 is from discovery (25-60m
  before entry), not the checkpoint moment — join to `price_snapshots` for precise values.
- **Per-strategy ScaleOutPlan** (session 6+): discovery strategies use 30% stop / 30m
  stagnation; checkpoint-early (5-15m) use 40% stop / 15m stagnation; checkpoint-mid
  (15-60m) use 45% stop / 10m stagnation. ALL strategies now have break-even stop after
  rung 0. This is tuned from data: `age_liquidity_survivor` was losing $214 to stop-outs
  because 30% stop on a volatile late-entry token triggers on noise.
- **Rug definition in strategy_compare.py**: rugs = `last_ret_pct <= -90 AND close_reason
  IN ('stop','no_route')`. Positive-return no_route closes (token alive, just unquotable)
  are NOT counted as rugs.
- **Concentration must EXCLUDE the pool vault** — `getTokenLargestAccounts` includes
  it (~99% for every token = no signal). `_concentration(corrected=True)` fixes this.
- **The (mint,strategy) unique index is created in `db._migrate`, NOT schema.sql** —
  schema.sql's executescript runs before the `strategy` column is added on existing
  DBs (this crash-looped the daemon once). Same pattern applies to additive schema.
- **Survival, not market cap** — higher mcap-at-discovery rugged MORE (pumps caught
  at the top). The signal is survival/traction (migration, age, sustained liquidity).
- **`.env` is permission-blocked from the agent** — user edits it. `SOLANA_RPC_URL`
  is how on-chain collection gets unblocked.
- **Forward miss-rate**: ~0 now (batch resolver). Historical ~97k missed are
  unrecoverable. `grace_secs=900`.
- **Always start via `make daemon`** (stops first; one writer). Logs double-print
  (cosmetic duplicate handler) — verify one process with `pgrep -fl main.py`.
- **Phase 2 (live execution) is UNBUILT** — shadow is paper only. Live needs wallet/
  key handling (never in .env/logs), real swap submit, kill switch, daily-loss
  breaker, size caps. Separate from the strategy-testing layer.

---

## 9. Paper→live realism (Tier 1 — session 7, 2026-06-18)

**Goal:** make the shadow P&L a CONSERVATIVE lower bound on live, so it's a
benchmark you can trust — biased pessimistic in a known direction. If live ≥
shadow, the model was honest; if live < shadow, there's a specific calibration
bug to find.

**RPC:** `SOLANA_RPC_URL` (Alchemy) drives this AND unblocks on-chain enrichment
(§6). Without it, the live-reserve piece is inert and pricing falls back to
snapshots — strictly no worse than before.

### ⚠ THE PHANTOM-PROFIT FIX (most important finding — 2026-06-18)
The booked shadow P&L was **almost entirely fake**. When a token rugged (liquidity
pulled, price frozen), the PoolQuoter marked it at the frozen price with no
slippage — `slippage_fill` returns None for zero liquidity, and the old code then
"marked at mid". A timecap/trail exit then "realised" that fiction. **61% of all
booked profit came from exits into <$1 liquidity**; the single biggest "win" was
+$3,310 at +44,000% on a token with $0 liquidity.

**Corrected benchmark: booked +$4,024 → realistic −$129** (36 phantom wins
re-booked as rugs, $4,153 removed). The current strategy mix is **break-even to
slightly negative**, NOT profitable. `fresh_snipe` alone is still ~+$624 corrected
(the real edge — its deep-liquidity moonbags were genuine); the 6 checkpoint
strategies bleed it back to negative.

**Fix (live, going forward):** `trading/poolquote.py` `sell_value_usd` refuses to
mark when liquidity is KNOWN below `SHADOW_MIN_EXIT_LIQ_USD` (default $100) → the
position books as a rug via the no_route/stale path. Root cause also fixed in
`storage/db.py` `latest_price_liq` (was collapsing known-zero liquidity → None,
hiding rugs from the guard). **Historical correction (analysis):**
`scripts/liq_correction.py` re-books pre-fix phantom exits; `strategy_compare.py`
and `hypothesis_report.py` now print liquidity-corrected numbers. `tests/
test_liq_correction.py` + updated `tests/test_poolquote.py`.

### Shipped (Tier 1)
1. **Live pool reserves** — `ingest/poolstate.py` (`PoolStateReader`). Reads a
   pool's two SPL token-vault balances from CURRENT chain state (getAccountInfo /
   getMultipleAccounts), derives live price + depth. DEX-agnostic vault scan
   (SPL `amount` @ offset 64), vaults cached per pool, ~3 s reserve cache.
   - Wired into `PoolQuoter._state` (live → snapshot fallback). Reader shared with
     `ShadowTrader` for the miss-check price.
   - SOL/USD oracle: Jupiter price v3, 60 s cache, config fallback.
   - **Only constant-product DEXes** (`pumpswap`, `meteora-damm-v2` — empirically
     verified vs DexScreener) use live reserves; CLMM (orca, raydium-clmm) and
     bonding curves fall back to snapshot. Add a DEX to `_CONSTANT_PRODUCT_DEXES`
     only after verifying its vault decode against a live reference.
   - Validated: pumpswap price within ~1–5% of DexScreener; reserve_usd within
     ~4%. Round-trip $15 on a deep pool ≈ −0.2%, on a thin (2.5% impact) pool ≈ −5%.
2. **Cost model** — `trading/costs.py` (`TradeCostModel`, pure/testable). Subtracts
   per-tx fee (base + priority + Jito tip on entry) + a per-leg residual slippage
   haircut from every fill. Entry cost seeds `realized_usd` negative (flows into
   PnL, no new column); each exit leg is haircut. Config: `SHADOW_COST_MODEL_ENABLED`
   (default on), `SHADOW_*_FEE_SOL`, `SHADOW_JITO_TIP_SOL`, `SHADOW_SOL_PRICE_USD`,
   `SHADOW_SLIPPAGE_HAIRCUT_PCT` (default 0.5%/leg — **raise as trade size grows**).
3. **Latency + miss model** — entry deferred `SHADOW_ENTRY_LATENCY_SECS` (default 3 s)
   via the pending queue, so the fill prices off where the market moved. If price
   ran up > `SHADOW_ENTRY_MAX_RUNUP_PCT` (default 15%) in that window, the entry is
   booked as a MISS (a real swap would exceed its slippage cap). Only on attempt 0
   (route retries are a separate path). Latency 0 = immediate (tests).

### Known limitations / calibration TODO
- Cost-model SOL price is a static config default (fees are tiny so immaterial);
  could wire the live oracle if desired.
- Miss model uses the best available entry price (live for pool tokens, else the
  forward snapshot which may lag within the 3 s window → misses slightly
  under-detected on non-pool routes; mildly optimistic there).
- Tier 1 covers pump/meteora constant-product pools + Jupiter (already real-ish).
  meteora-damm-v2 live price carries a small (~5–10%) bias vs DexScreener that
  largely cancels on the round trip.

### Tier 2 — executability gate (BUILT 2026-06-18)
`trading/jupsim.py` (`JupiterSimulator`). For Jupiter-routed entries: build the real
swap (`/swap`) and `simulateTransaction` it against current chain state using a
read-only SOL-rich signer (`SHADOW_SIM_SIGNER_PUBKEY`, default the Binance hot
wallet — never signs/sends, sim only reads). If the swap errors, the entry is
REJECTED instead of booked as a fake fill. **Empirically 22% of recently-traded
Jupiter tokens fail** (quote fine, swap fails — freeze/transfer-hook/slippage), so
this is a real honesty gain on the ~45% of fresh_snipe trades that route through
Jupiter venues. Wired in `shadow._attempt_entry` (pool routes skip it); FAILS OPEN
(None → never drops a trade over our own infra hiccup). `core/config.py`
`SHADOW_SIM_EXECUTABILITY_ENABLED` (default on, gated on a private RPC). Public
`PoolStateReader.sol_price_usd()` shared for $→SOL sizing. `tests/test_jupsim.py`.

**COVERAGE (was a caveat, now resolved):** the gate needs `/quote` + `/swap` per
entry, which on Jupiter's KEYLESS tier the mark loop 429-saturated → it fell open
under load. **FIXED by the Jupiter API key (below)** — keyed `api.jup.ag` lifts the
rate limit so the gate (and marks) no longer starve. Set `JUPITER_API_KEY` in `.env`.

### Jupiter API key + keyed host (2026-06-18)
`JUPITER_API_KEY` (config, `.env`). When set, ALL Jupiter calls switch to the keyed
host `api.jup.ag` with an `x-api-key` header and a 12/s limiter (vs ~1/s keyless):
`JupiterQuoter` (marks+entry quotes), `JupiterSimulator` (the gate), and
`PoolStateReader`'s SOL oracle. Inert when unset (keyless lite-api, unchanged).
`trading/jupiter.py` `keyed()` helper swaps lite-api→api host. Verified: 8 rapid
keyed quotes all 200 (no 429). No key hardcoded — user adds it to `.env`.

### API-call audit / cuts (2026-06-18)
Goal: keep only what's needed for the strategy decision.
- **Forward checks 10 → 6 intervals** (`core/config.py forward_check_intervals` now
  `[60,300,900,1800,3600,7200]` = 1m–2h). The old 3h/5h/10h/24h were ~40% of
  forward-tracking API volume for ZERO decision value — the exit profile caps at 2h
  (timecap), so we never hold past it. `interval_labels` map kept full so historical
  3h–24h data still renders. Re-add seconds only if a strategy holds longer.
- **Dead-token check cancellation** — a token confirmed delisted TWICE CONSECUTIVELY
  has its remaining pending checks cancelled (`db.cancel_pending_checks`), stopping
  wasted calls re-confirming price=0 on the ~70% that rug. SAFETY: requires two
  consecutive confirmed delists (`db.last_snapshot_delisted` guard) so a transient
  indexing blip never cancels a live token; provider-unreachable still skips (never
  delists) per the existing false-delist fix. `tracking/forward.py` `_snapshot`
  delist branch. `tests/test_forward.py` (single-delist-keeps-pending +
  two-consecutive-cancels). New status `'cancelled'` (distinct from done/missed).
- NOT cut: Jupiter calls (key removed the pressure), boosts/profiles discovery
  (tiny), on-chain enrichment (budgeted 300/day, building the wallet-intel edge).

### Still not built
- **Exact simulated fill amount** — currently the gate uses the `/quote` outAmount
  as the fill (routing-accurate) and only gates executability; extracting the true
  post-sim out-amount needs ATA derivation (a crypto lib e.g. `solders`).
- **MEV/sandwich modelling** — simulateTransaction runs against current state, no
  adversarial ordering; the 0.5%/leg haircut is the only proxy.
- **⑤ Mainnet-fork execution** — `solana-test-validator --clone` real execution.
- **Live calibration loop** — once live starts, log live-fill vs shadow-prediction
  per mint and auto-tune the haircuts so the benchmark self-corrects.

### New/changed files (session 7)
```
ingest/poolstate.py       NEW — live reserve reader + SOL oracle (PoolStateReader)
trading/costs.py          NEW — TradeCostModel (per-tx fee + tip + slippage haircut)
trading/poolquote.py      _state() prefers live reserves (state_reader), snapshot fallback
trading/shadow.py         builds reader+cost model; entry latency/miss; exit-leg costs;
                          entry cost seeds realized_usd negative
storage/db.py             open_shadow_position(initial_realized_usd=...)
core/config.py            SHADOW_COST_MODEL_*, SHADOW_*_FEE_SOL, SHADOW_JITO_TIP_SOL,
                          SHADOW_SOL_PRICE_USD, SHADOW_SLIPPAGE_HAIRCUT_PCT,
                          SHADOW_ENTRY_LATENCY_SECS, SHADOW_ENTRY_MAX_RUNUP_PCT
tests/test_costs.py       NEW — cost model unit tests
tests/test_poolstate.py   NEW — reader decode + degradation tests (stubbed RPC)
trading/jupsim.py         NEW — JupiterSimulator executability gate (Tier 2)
trading/jupiter.py        api_key → keyed api.jup.ag host + x-api-key + 12/s limiter
scripts/liq_correction.py NEW — historical dead-pool phantom re-booking (shared)
tests/test_jupsim.py      NEW — executability gate (stubbed quote/swap/sim)
tests/test_liq_correction.py NEW — phantom re-booking unit tests
core/config.py (more)     JUPITER_API_KEY, SHADOW_MIN_EXIT_LIQ_USD,
                          SHADOW_SIM_EXECUTABILITY_ENABLED, SHADOW_SIM_SIGNER_PUBKEY,
                          forward_check_intervals trimmed 10→6
storage/db.py (more)      last_snapshot_delisted(), cancel_pending_checks()
tracking/forward.py       2-consecutive-delist → cancel remaining checks
poolquote.py / db.py      dead-pool phantom-profit fix (sell refuses sub-floor liq;
                          latest_price_liq preserves known-zero)
dashboard.py              liquidity-corrected leaderboard/PnL + phantom banner/badge
scripts/strategy_compare.py, hypothesis_report.py   liquidity-corrected output
```
