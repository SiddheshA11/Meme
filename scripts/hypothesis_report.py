"""Counterfactual per-strategy edge + gate-candidate report.

For EVERY token each strategy was eligible for (strategy_signals), compute the
outcome from the forward price track (not just the paper slots). This gives each
hypothesis its full-population return distribution — the statistically powered
basis for picking the approach.

Also prints a "gate candidates" section: entry conditions where winners and
losers diverge significantly, making them good gate candidates to validate next.

Run: python3 scripts/hypothesis_report.py
"""
import sqlite3
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from core.config import settings  # noqa: E402
from scripts.liq_correction import build_correction  # noqa: E402

_LIQ_FLOOR = 500.0   # glitch guard: ignore price ticks with sub-$500 liquidity


def _fmtm(secs):
    if secs is None:
        return "—"
    secs = int(secs)
    if secs < 60:
        return f"{secs}s"
    if secs < 3600:
        return f"{secs//60}m"
    return f"{secs//3600}h{(secs%3600)//60}m"


def _fmtk(v):
    if v is None:
        return "—"
    v = float(v)
    if v >= 1_000_000:
        return f"${v/1_000_000:.1f}M"
    if v >= 1_000:
        return f"${v/1_000:.0f}k"
    return f"${v:.0f}"


def main() -> None:
    c = sqlite3.connect(settings.database_path)
    c.row_factory = sqlite3.Row

    # Honesty correction for the paper-trade sections (the counterfactual section
    # below is separately liquidity-filtered, so it's unaffected).
    n_phantom, pnl_removed = build_correction(c)

    # ── 1. Counterfactual signal analysis (full population from strategy_signals) ──
    snaps: dict[str, list] = {}
    for r in c.execute(
        "SELECT token_mint, snapshot_ts, price_usd, liquidity_usd, delisted "
        "FROM price_snapshots WHERE price_usd IS NOT NULL"
    ):
        snaps.setdefault(r["token_mint"], []).append(
            (r["snapshot_ts"], r["price_usd"], r["liquidity_usd"] or 0, r["delisted"])
        )

    sigs = c.execute(
        "SELECT mint, strategy, entry_price, signal_ts FROM strategy_signals"
    ).fetchall()
    by_strat: dict[str, list] = {}
    for s in sigs:
        by_strat.setdefault(s["strategy"], []).append(s)

    print("\n╔══ COUNTERFACTUAL STRATEGY SIGNALS (full population) ══╗\n")
    print(f"{'strategy':<24}{'sigs':>6}{'w/ fwd':>7}{'win%':>7}{'rug%':>7}"
          f"{'2x%':>6}{'5x%':>6}{'med pk':>8}{'mean pk':>9}")
    print("─" * 80)
    cf_rows = []
    for strat, ss in by_strat.items():
        peaks, wins, rugs, twox, fivex, n = [], 0, 0, 0, 0, 0
        for s in ss:
            ep = s["entry_price"]
            after = [x for x in snaps.get(s["mint"], []) if x[0] >= s["signal_ts"]]
            if not ep or ep <= 0 or not after:
                continue
            n += 1
            liquid = [p for (_t, p, liq, d) in after
                      if p > 0 and not d and liq >= _LIQ_FLOOR]
            peak_mult = (max(liquid) / ep) if liquid else 0.0
            last = after[-1]
            rug = bool(last[3]) or (last[1] > 0 and last[1] / ep <= 0.10)
            peaks.append((peak_mult - 1) * 100)
            if peak_mult >= 1.0: wins += 1
            if peak_mult >= 2.0: twox += 1
            if peak_mult >= 5.0: fivex += 1
            if rug: rugs += 1
        if n == 0:
            continue
        cf_rows.append((strat, len(ss), n, wins / n * 100, rugs / n * 100,
                        twox / n * 100, fivex / n * 100,
                        statistics.median(peaks), statistics.mean(peaks)))

    for r in sorted(cf_rows, key=lambda x: -x[5]):
        print(f"{r[0]:<24}{r[1]:>6}{r[2]:>7}{r[3]:>6.0f}%{r[4]:>6.0f}%"
              f"{r[5]:>5.0f}%{r[6]:>5.0f}%{r[7]:>7.0f}%{r[8]:>9.0f}%")
    if not cf_rows:
        print("  (no strategy signals with forward data yet — let it run)")
    print("\n  pk = PEAK return from the counterfactual entry (liq-filtered).")

    # ── 2. Paper trade summary (liquidity-corrected) ──
    print("\n╔══ PAPER TRADE RESULTS (realized, liquidity-corrected) ══╗\n")
    if n_phantom:
        print(f"  ⚠ {n_phantom} phantom 'wins' re-booked as rugs "
              f"(${pnl_removed:,.0f} fake profit removed)\n")
    print(f"{'strategy':<24}{'closed':>7}{'open':>5}{'win%':>7}{'rug%':>7}"
          f"{'avg ret':>8}{'avg peak':>9}{'avg hold':>9}{'net pnl':>10}")
    print("─" * 85)
    for r in c.execute(
        """
        SELECT strategy,
               SUM(CASE WHEN state='closed' THEN 1 ELSE 0 END) AS n_closed,
               SUM(CASE WHEN state='open'   THEN 1 ELSE 0 END) AS n_open,
               SUM(CASE WHEN state='closed' AND pc.ret > 0  THEN 1 ELSE 0 END) AS wins,
               SUM(CASE WHEN state='closed' AND (pc.phantom = 1
                         OR (pc.ret <= -90 AND close_reason IN ('stop','no_route')))
                    THEN 1 ELSE 0 END) AS rugs,
               ROUND(AVG(CASE WHEN state='closed' THEN pc.ret END), 1) AS avg_ret,
               ROUND(AVG(CASE WHEN state='closed' THEN peak_ret_pct END), 1) AS avg_peak,
               ROUND(AVG(CASE WHEN state='closed' AND close_ts IS NOT NULL
                               THEN close_ts - opened_ts END))               AS avg_hold,
               ROUND(SUM(CASE WHEN state='closed' THEN pc.pnl ELSE 0 END), 2) AS pnl
        FROM shadow_positions s LEFT JOIN pos_corrected pc ON pc.id = s.id
        GROUP BY strategy ORDER BY pnl DESC
        """
    ):
        n = r["n_closed"] or 0
        win = (r["wins"] or 0) / n * 100 if n else 0
        rug = (r["rugs"] or 0) / n * 100 if n else 0
        pnl_s = f"+${r['pnl']:.2f}" if (r["pnl"] or 0) >= 0 else f"-${abs(r['pnl']):.2f}"
        print(f"{r['strategy']:<24}{n:>7}{r['n_open']:>5}"
              f"{win:>6.0f}%{rug:>6.0f}%"
              f"{str(r['avg_ret'] or '—'):>8}{str(r['avg_peak'] or '—'):>9}"
              f"{_fmtm(r['avg_hold']):>9}{pnl_s:>10}")

    # ── 3. Gate candidates ──
    print("\n╔══ GATE CANDIDATES (entry conditions where winners ≠ losers) ══╗\n")
    print("  Based on closed fresh_snipe positions with entry data captured.\n")
    rows = c.execute(
        """
        SELECT
            CASE WHEN pc.ret > 0 THEN 'WIN' ELSE 'LOSS' END AS outcome,
            COUNT(*)                                               AS n,
            ROUND(AVG(entry_liq_usd))                             AS avg_liq,
            ROUND(AVG(entry_mcap_usd))                            AS avg_mc,
            ROUND(AVG(CAST(entry_buys AS REAL)/MAX(COALESCE(entry_sells,0),1)),1) AS avg_bsr,
            ROUND(AVG(entry_token_age_secs))                      AS avg_age,
            ROUND(AVG(pc.ret), 1)                                 AS avg_ret,
            ROUND(AVG(peak_ret_pct), 1)                           AS avg_peak
        FROM shadow_positions s JOIN pos_corrected pc ON pc.id = s.id
        WHERE state='closed' AND strategy='fresh_snipe'
          AND entry_liq_usd IS NOT NULL
        GROUP BY outcome
        """
    ).fetchall()
    if rows:
        print(f"  {'':6}{'n':>5}{'avg liq':>10}{'avg mc':>10}{'avg BSR':>9}"
              f"{'avg age':>9}{'avg ret':>9}{'avg peak':>10}")
        for r in rows:
            print(f"  {r['outcome']:<6}{r['n']:>5}"
                  f"{_fmtk(r['avg_liq']):>10}{_fmtk(r['avg_mc']):>10}"
                  f"{str(r['avg_bsr'] or '—'):>9}{_fmtm(r['avg_age']):>9}"
                  f"{str(r['avg_ret']):>9}{str(r['avg_peak']):>10}")
        print()
        # suggest gates
        ws = {r["outcome"]: dict(r) for r in rows}
        w = ws.get("WIN", {})
        l = ws.get("LOSS", {})
        print("  Suggested gates to backtest (based on current data):")
        if w.get("avg_liq") and l.get("avg_liq") and w["avg_liq"] < l["avg_liq"] * 0.5:
            threshold = int(w["avg_liq"] * 2.5)
            print(f"    • entry_liq_usd < ${threshold:,}  "
                  f"(winners avg {_fmtk(w['avg_liq'])}, losers avg {_fmtk(l['avg_liq'])})")
        if w.get("avg_bsr") and l.get("avg_bsr") and w["avg_bsr"] > l["avg_bsr"] * 1.5:
            threshold = round(l["avg_bsr"] * 1.5, 1)
            print(f"    • entry B/S ratio ≥ {threshold}×  "
                  f"(winners avg {w['avg_bsr']}×, losers avg {l['avg_bsr']}×)")
        if w.get("avg_age") and l.get("avg_age") and w["avg_age"] < l["avg_age"] * 0.8:
            print(f"    • token age at entry < {_fmtm(int(w['avg_age']*1.5))}  "
                  f"(winners avg {_fmtm(w['avg_age'])}, losers avg {_fmtm(l['avg_age'])})")
    else:
        print("  (entry snapshot data not yet populated — let new positions accumulate)")

    # ── 4. exit reason breakdown ──
    print("\n╔══ EXIT REASON BREAKDOWN (PnL contribution) ══╗\n")
    print(f"  {'strategy':<22}{'reason':<14}{'n':>5}{'avg ret':>9}{'avg hold':>10}{'net pnl':>10}")
    print("  " + "─" * 70)
    for r in c.execute(
        """
        SELECT strategy, close_reason,
               COUNT(*)                          AS n,
               ROUND(AVG(pc.ret), 1)             AS avg_ret,
               ROUND(AVG(close_ts - opened_ts))  AS avg_hold,
               ROUND(SUM(pc.pnl), 2)             AS pnl
        FROM shadow_positions s JOIN pos_corrected pc ON pc.id = s.id
        WHERE state='closed' AND close_reason IS NOT NULL
        GROUP BY strategy, close_reason
        ORDER BY strategy, pnl DESC
        """
    ):
        pnl_s = f"+${r['pnl']:.2f}" if (r["pnl"] or 0) >= 0 else f"-${abs(r['pnl']):.2f}"
        print(f"  {r['strategy']:<22}{r['close_reason']:<14}{r['n']:>5}"
              f"{str(r['avg_ret'] or '—'):>9}{_fmtm(r['avg_hold']):>10}{pnl_s:>10}")

    print()
    c.close()


if __name__ == "__main__":
    main()
