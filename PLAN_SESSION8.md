# Session 8 Plan — Concentrate the Edge

_Created 2026-06-18. Sequence: **strategy changes first**, then parse fix, rug-exit, smart-money._
_Supersedes the day-to-day priority order in `PLAN.md` (which stays valid as the Phase A→B→C arc)._

---

## 0. Why this plan (the data verdict)

All numbers are **liquidity-corrected** (`scripts/strategy_compare.py` / `hypothesis_report.py`).
Raw `realized_usd` and `full_analysis.py` are phantom-inflated — do NOT cite them.

**Finding 1 — one strategy carries everything.**

| strategy | trades | win% | net PnL (corrected) | catches the tail? |
|---|---|---|---|---|
| **fresh_snipe** | 639 | **64%** | **+$609** | yes — 17 timecaps avg +362%, 33 trails avg +146% |
| deep_liquidity | 802 | 8% | −$186 | 0 timecaps |
| liq_mcap_sweet | 815 | 9% | −$204 | 0 timecaps |
| age_liquidity_survivor | 867 | 9% | −$298 | 0 timecaps |
| volume_surge | 325 | 12% | −$168 | 0 timecaps |
| holder_growth / momentum_strength | 0 | — | — | never fired |

**Finding 2 — the 4 checkpoint strategies are structurally broken**, not mistuned. Across
2,813 checkpoint trades: **zero timecap exits**, basically no >3x tokens. They enter 25–60m
late, after the explosion — full rug downside, none of the fat tail. Re-tuning stops can't fix
a number whose upside has already been removed by entry timing.

**Finding 3 — entry-liquidity sweet spot is $5k–$150k.**
- `<$5k`: 1/6 win (too thin). `$5–150k`: 47–58% win, all 14 of the >6x peaks.
- `>$150k`: **0-for-17** — high liquidity = you arrived after the move (why `deep_liquidity` loses).

**Finding 4 — winners and rugs look IDENTICAL at entry.** Timecap/trail winners and stop/no_route
rugs both come from the same ~$15.6k median pool, same ~105s age. Entry liquidity cannot
pre-pick the 10x. Weak separators only: entry impact (winner 0.42% vs rug 0.71%), B/S ratio
(7.8 vs 6.0). **→ The edge is the EXIT, not entry selection.** The gate just gets us into the
right pond; the runner exit harvests the survivors.

**Finding 5 — B/S < 1 is dead** (21% win); `buys ≥ sells` → 52–55% win.

**Finding 6 — DEX route matters.** Moonshot machines: pumpswap (50% win, +230% avg),
meteora-damm-v2 (53%, +23%), AlphaQ (62%, +148%), fluxbeam. Dead routes: Whirlpool (17%, −2.6%),
pool:orca (0%), pool:? (0%, −19%) — CLMM/unknown, snapshot-mispriced.

**Finding 7 — on-chain enrichment runs but is DARK.** RPC is live (`SOLANA_RPC_URL` set,
186 mints enriched today), but every row returns `holders=None real_top10=0.0%`.
`raw_top10_pct` populates (~100%, pool-inclusive) while the corrected pool-excluded value is
empty → `_concentration(corrected=True)` isn't excluding the pool vault. Concentration +
smart-money levers are dark at the PARSE level, not the RPC level.

**The combined entry gate, backtested on our own closed `fresh_snipe` trades:**

| | n | win% | avg ret | moonshots (>3x peak) | rugs |
|---|---|---|---|---|---|
| **PASS** (liq $5–150k AND buys≥sells) | 477 | **54%** | **+119%** | **24 (all of them)** | 9 |
| FAIL | 62 | 15% | −1% | 0 | 2 |

Keeps every moonshot, lifts win rate 15%→54%, discards 62 dead trades.

---

## 1. Execution sequence (strategy-first)

```
Phase 0  Baseline & safety            (no logic change)
Phase 2  fresh_snipe_pro              (NEW strategy, ADD don't replace)   ┐ ship
Phase 3  Defund bleeders              (config; counterfactual-only)       ┘ together
Phase 1  Fix dark on-chain parse      (ingest/helius.py)
Phase 4  Faster rug-exit              (liquidity-pull trigger)
Phase 5  Smart-money self-derivation  (depends on Phase 1)
Phase 6  Run & decide
```
Phases 2+3 are the core concentration change and ship in one daemon restart.
Each phase is independently revertible (config-flagged or isolated to one module).

---

## Phase 0 — Baseline & safety ✅ COMPLETE (2026-06-18)
- **Backup:** `backups/scanner-20260618-143507.db` (245 MB, WAL-safe online `.backup`).
- **Baseline recorded (liquidity-corrected):** `fresh_snipe` **+$653.98 / 65% win** (plan cited +$609/64% — more data accumulated since writing; this is the Phase 6 comparison baseline). All checkpoint strategies negative: `volume_surge` −$181, `deep_liquidity` −$183, `liq_mcap_sweet` −$213, `age_liquidity_survivor` −$299. `holder_growth`/`momentum_strength` never fired.
- **Test gate:** `make test` → **262 passed in 205s, exit 0** (plan expected 217 — additional tests were added across sessions 3–7). Clean exit after conftest.py aiosqlite fix (see side-fix below).
- **Daemon restarted:** PID 69969, single `main.py` writer confirmed (`pgrep -fl main.py`).

**Side-fix (test infrastructure only, no production logic changed):** `conftest.py` monkeypatches `aiosqlite.core.Connection.__init__` to set `self._thread.daemon = True` before the thread starts. Root cause: `storage/db.py:get_db()` caches connections that are never closed; aiosqlite 0.22's worker threads are non-daemon and blocked Python's `threading._shutdown` indefinitely after tests passed. Also found and killed 8 orphaned `pytest` processes (PPID=1, running 1–3.5 hrs from prior sessions) that had been contending for CPU and the DB lock. `pytest-timeout` installed into `.venv` (dev-only) for future hang diagnosis.

**→ Next: Phase 2 + Phase 3 (ship together in one daemon restart).**

## Phase 2 — `fresh_snipe_pro` (NEW strategy, runs alongside fresh_snipe)
**Files:** `trading/strategies.py`, `trading/shadow.py`, `core/config.py`, tests.
- New predicate: candidate **AND** `entry_liq ∈ [$5k,$150k]` **AND** `buys ≥ sells`.
  - Enrich the discovery `ctx` in `shadow.py:consider_entry` with T0 `liquidity/buys/sells`
    (currently passes only `results`/`source`; `t0` is fetched right after at ~line 201 — reorder so the gate can read it).
- **Route filter** (post-quote, in `_attempt_entry` after `quote.route_label`): deny
  `Whirlpool`, `pool:orca`, `pool:?` and CLMM/unknown routes. Config allow/deny list, not hardcoded.
- Register in `_REGISTRY` as a discovery strategy with `_PLAN_DISCOVERY`. Add to `SHADOW_STRATEGIES`.
- Runs head-to-head with plain `fresh_snipe` → forward A/B validates the (look-back-derived, mildly over-fit) gate.
- **Tests:** predicate boundaries ($5k, $150k, bsr=1); route-deny logic.
- **Data gate (Phase 6):** `fresh_snipe_pro` win% ≥ `fresh_snipe`, rug% lower, moonshot count preserved.

## Phase 3 — Defund bleeders (counterfactual-only)
**Files:** `core/config.py` (`SHADOW_STRATEGIES`).
- Remove from the **slot budget**: `deep_liquidity`, `liq_mcap_sweet`, `age_liquidity_survivor`,
  `volume_surge`, `holder_growth`, `momentum_strength`. Freed slots → `fresh_snipe` + `fresh_snipe_pro`.
- **Keep them registered** in `_REGISTRY` so `strategy_signals` still logs what they'd have done
  (slot-independent counterfactual) — we never go blind and can re-enable if the data shifts.
- **Test gate:** `build_strategies` constructs cleanly; `make test` green.

## Phase 1 — Fix the dark on-chain parse
**Files:** `ingest/helius.py`, tests.
- Probe script against a known mint (RPC live → testable now): dump raw `getTokenLargestAccounts`
  + owner lookup (`getMultipleAccounts`), find where `_concentration(corrected=True)` drops
  `real_top10_pct`/`holder_count`/`pool_pct` (likely owner-program classification or response-shape mismatch).
- Fix; **unit test** with a captured/stubbed RPC fixture (no live calls in tests — mirror `tests/test_onchain_budget.py`).
- **Data gate:** after a few hours, new rows have `real_top10_pct>0` and `holder_count NOT NULL`;
  THEN validate it separates rugs (rugged vs surviving `real_top10_pct`) before it can become a gate.
  If it doesn't separate → stays observational, no gate.

## Phase 4 — Faster rug-exit (biggest loss lever)
**Files:** `trading/plan.py` (pure eval), `trading/shadow.py`, `core/config.py`, tests.
- 40/48 `fresh_snipe` stops are real rugs cut late at −63%; `no_route` adds −$367. Add a
  **liquidity-pull trigger**: exit immediately when live reserve_usd drops > `SHADOW_RUG_LIQ_DROP_PCT`
  (~40%) tick-over-tick (we already read live reserves in `ingest/poolstate.py`).
- **Tests:** trigger in isolation.
- **Data gate:** stop+no_route avg loss less negative vs baseline **without** reducing timecap/trail
  count (must not cut winners — verify moonshot count unchanged).

## Phase 5 — Smart-money self-derivation (depends on Phase 1)
**Files:** new `smart_money` table + helper, `ingest/helius.py` first-buyer parse, tests.
- We have 24 confirmed moonshots with pool addresses. Parse early buyers
  (`getSignaturesForAddress` + `getTransaction`, same daily-budget discipline as `_onchain_enrich`)
  → wallets appearing early in ≥2 winners = proprietary smart-money list.
- Start **observational** (table + signal); promote to an entry boost only after it shows forward edge.
- **Tests:** stubbed-RPC parse test.

## Phase 6 — Run & decide
- `make daemon` (single writer); accumulate ≥2–3 days.
- Re-run `strategy_compare.py` + `hypothesis_report.py` (liquidity-corrected).
- **Success = `fresh_snipe_pro` beats `fresh_snipe` on forward EV_robust AND the total mix is positive.**
  Then the Monday tiny-live conversation rests on a strategy we trust.

---

## Guardrails (do not violate)
- **ADD, don't replace.** `fresh_snipe_pro` runs next to `fresh_snipe` for a clean forward A/B; the gate is look-back-derived and mildly over-fit by construction.
- **Never go blind.** Defunded strategies stay registered for counterfactual logging.
- **Don't cut winners.** Any exit change must preserve the timecap/trail moonshot count.
- **No live calls in tests.** Stub/fixture the RPC. Keep `make test` green at every phase boundary.
- **One writer.** Always restart via `make daemon`.
- Config-flag every behavioral change so each phase is independently revertible.
