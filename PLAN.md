# PnL Improvement Plan — Tail-Harvesting HFT

*Date: 2026-06-17. Author: handoff session 4. Supersedes the "scale volume now" thrust of `strategy_insights.md` §3.*

## 0. The thesis (what the data forces)

This is **not** a scalping business. The candidate distribution is fat-tailed:
~78% rug, 24.6% hit 2x at peak, 9.2% hit 5x, **2.5% hit 10x**. Of 199 actual closed
trades, **44% went flat** and only **2 were big winners** — they carry the entire book.

Therefore the only profitable model is **high-frequency tail harvesting**: fire many
*cheap* tickets, cut the duds fast, let the rare rocket run. The viability inequality is:

```
   Σ(tail capture)   >   Σ(cost of losing tickets)
```

Today it is NEGATIVE (−$141.56 / 200 trades). The cause is narrow: the **15% of trades
that are near-total-loss rugs cost ~−$390**. Halve them → book flips positive at the SAME
trade frequency. **Fix expectancy first, scale second, go live third.** Scaling a negative
per-trade EV (insights §3: 90→300 slots) just loses money 3× faster.

## 1. Success metric (one number, gated)

**Per-trade expectancy excluding the single largest winner**, measured over a rolling
≥150 closed trades:

- `EV_robust = (total_pnl − max_single_win) / (n_trades − 1)`
- Today: `(−141.56 − 222.63) / 199 = −$1.83`  ← the honest baseline.
- **Gate to scale frequency:** `EV_robust ≥ +$0.10` sustained over 150+ trades.
- **Gate to go live:** `EV_robust ≥ +$0.30` AND rug-rate < 8% over 300+ trades.

We exclude the top winner so we never again mistake one lottery hit for an edge.

## 2. Phase A — Drive per-shot expectancy positive (DO THIS FIRST)

Every item attacks the loss side, ranked by measured $ impact. No frequency changes yet.

### A1. Real instant-spread gate  ✅ IMPLEMENTED (2026-06-17, session 4)
The code only does a binary honeypot check (`sell_value is None`). It does **not** compute
`instant_loss_pct` or reject on a threshold — a "buy $15 / sell $9" token passes today.
- **Build:** in `trading/shadow.py` `_attempt_entry`, after the existing sell-value fetch,
  compute `instant_loss_pct = (1 - sell_value/trade_usd)*100` and reject if it exceeds
  `shadow_max_entry_spread_pct` (start 15%, tune from the rejected-set forward returns).
- **Measure:** log rejected mints + their forward outcomes (counterfactual). Keep the gate
  only if rejects rug materially more than entries. **Kill criterion:** if rejected tokens
  2x as often as entered ones, the gate is filtering winners — loosen or drop it.

### A2. Fix the no_route marking bug  ✅ IMPLEMENTED (2026-06-17, session 4)
Most `no_route` exits are REAL rugs (liq→0, verified). But some are live tokens force-closed
at −100%: e.g. #301 was +54% with $86k liquidity, #176 had $40k after. Booking a quotable,
liquid token as a total loss is pure manufactured loss.
- **Build:** in the exit path (`trading/shadow.py` manage loop), before booking a no_route
  close as total loss, check the latest `price_snapshots` row. If liquidity_usd > entry
  liquidity floor AND a recent price exists, mark at the snapshot price (last-known-good)
  instead of −100%; only book total loss when liquidity has genuinely collapsed.
- **Impact:** recovers ~$40–60 of phantom losses; more importantly stops A3's speedup from
  manufacturing them.

### A3. Re-derive route bans from data  *(insights §4 — partly backwards)*
The current ban list is not data-consistent. Measured PnL by route (closed):

| Route | Trades | PnL | Verdict |
|---|---|---|---|
| **HumidiFi** | 45 | **−$106.60** | insights KEEPS it — it's the WORST bleeder. BAN. |
| GoonFi V2 | 32 | −$90.67 | ban ✓ (agrees) |
| BisonFi | 11 | −$42.01 | ban ✓ (agrees) |
| Quantum | 23 | −$37.60 | not in list — bleeds, ban or restrict |
| Whirlpool | 31 | −$15.20 | insights BANS it — only −$0.49/trade. Marginal; keep & watch. |
| **AlphaQ** | 10 | **+$203.20** | "favored, edge" — but **ex-#163 it's −$19.42/9**. n=1 edge. Do NOT over-weight. |

- **Build:** ban list = `{HumidiFi, GoonFi V2, BisonFi, Quantum}` (the high-volume bleeders).
  Add a `route_label` reject in `_attempt_entry`. Treat AlphaQ as neutral, not favored.
- **Caveat:** these are 10–45 trade samples = noisy. Bans are provisional; re-evaluate every
  +100 trades. The robust signal is "ban the few high-volume, high-bleed routes," not the
  exact list.

### A4. On-chain rug filter  ◐ PIPELINE BUILT, DORMANT (2026-06-17, session 4)
~78% rug rate is the core cost. Corrected concentration + first-buyer/bundle detection is the
highest-ceiling rug filter. The budgeted enrichment pipeline (HANDOFF §6) is now **built and
tested** — but **dormant**: it collects nothing until the user sets `SOLANA_RPC_URL` to a
private endpoint (`helius_enabled` is False on the public default).
- **Shipped:** `onchain_signals` table; `db.upsert/get/already_enriched/count_since` helpers;
  `core.config.onchain_daily_budget` (300) + `onchain_enrich_in_waterfall` (False); P5 now
  defers (no per-token RPC) by default; `main._onchain_enrich` — candidate-gated, once-per-mint,
  daily-budget-capped worker step. Tests in `tests/test_onchain_budget.py`.
- **UNBLOCK (user action):** set `SOLANA_RPC_URL=<private Helius/QuickNode/Triton URL>` in
  `.env`, then `make daemon`. Enrichment starts collecting ≤300 candidates/day. After a day,
  validate that `real_top10_pct` separates rugs from survivors → then promote to an entry gate.
- **Next (after data lands):** first-buyer/bundle parse on the same budget → self-derived
  smart-money list (HANDOFF §5 levers 1–2).

## 3. Phase B — Scale frequency (ONLY after the gate)

Once `EV_robust ≥ +$0.10` over 150+ trades, frequency becomes pure leverage on a positive
number. Then, and only then:
- Raise `shadow_max_positions` gradually (90 → 150 → 300), watching `EV_robust` after each
  step. If it degrades (queue contention, staler marks, worse fills), stop.
- `shadow_skip_max_secs` 120→60 (insights §3) is SAFE only after A2 — otherwise faster
  drops book more phantom total-losses. Do it in Phase B, not now.
- Keep trade size small ($15) — small size IS the right risk control for tail-harvesting;
  it bounds each losing ticket.

## 4. Phase C — Go live (gated, unchanged scope)

Only after the live gate (§1) AND the unbuilt Phase-2 execution/safety layer (wallet, real
swap submit, kill switch, daily-loss breaker, size caps, dry-run→live arming — HANDOFF §5).
Start at $5–10. Tiny.

## 5. What to STOP doing (from strategy_insights.md)

- **Do not scale to 300 slots now** (§3). Negative EV × 3 = worse.
- **Do not keep HumidiFi** (§4). It's the single biggest bleeder.
- **Do not treat AlphaQ as a proven edge** (§4). It's one moonshot; ex-that-trade it loses.
- **Do not cite the $6,239 winner as proof** the low-liq policy works (§1). It's n=1. The
  low-liq policy is defensible as *tail access*, validated over hundreds of trades — not one.

## 6. Honest bottom line

High-frequency is fine — even necessary — for *tail access*. But "many small trades → steady
profit" is a category error here: there are no steady small profits to harvest, only a fat
tail funded by cheap losing tickets. The bot becomes profitable when the losing tickets get
cheaper (A1–A4), not when there are more of them (B). Sequence matters: **expectancy → volume
→ live.**
