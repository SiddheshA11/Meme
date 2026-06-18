"""Per-strategy leaderboard for the parallel shadow experiment.

Run: python3 scripts/strategy_compare.py
Compares every strategy's closed shadow trades side by side so the data — not a
hunch — picks the winner (or a combination).
"""
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from core.config import settings  # noqa: E402
from scripts.liq_correction import build_correction  # noqa: E402


def _fmtk(v):
    if v is None:
        return "—"
    v = float(v)
    if v >= 1_000_000:
        return f"${v/1_000_000:.1f}M"
    if v >= 1_000:
        return f"${v/1_000:.0f}k"
    return f"${v:.0f}"


def _fmtm(secs):
    if secs is None:
        return "—"
    secs = int(secs)
    if secs < 60:
        return f"{secs}s"
    if secs < 3600:
        return f"{secs//60}m"
    return f"{secs//3600}h{(secs%3600)//60}m"


def main() -> None:
    c = sqlite3.connect(settings.database_path)
    c.row_factory = sqlite3.Row

    # Honesty correction: re-book pre-fix "profits" exited into dead liquidity as
    # the rugs they really were (see scripts/liq_correction.py). All numbers below
    # read the corrected pnl/ret via the pos_corrected JOIN.
    n_phantom, pnl_removed = build_correction(c)

    rows = c.execute(
        """
        SELECT strategy,
               COUNT(*)                                                 AS closed,
               SUM(CASE WHEN pc.ret > 0   THEN 1 ELSE 0 END)         AS wins,
               SUM(CASE WHEN pc.ret >= 100 THEN 1 ELSE 0 END)        AS x2,
               SUM(CASE WHEN pc.ret >= 500 THEN 1 ELSE 0 END)        AS x6,
               SUM(CASE WHEN pc.phantom = 1
                         OR (pc.ret <= -90 AND close_reason IN ('stop','no_route'))
                    THEN 1 ELSE 0 END)                                 AS rugs,
               SUM(CASE WHEN close_reason='stagnation' THEN 1 ELSE 0 END) AS stag,
               SUM(CASE WHEN close_reason='stop'       THEN 1 ELSE 0 END) AS stops,
               SUM(CASE WHEN close_reason='trail'      THEN 1 ELSE 0 END) AS trails,
               SUM(CASE WHEN close_reason='no_route'   THEN 1 ELSE 0 END) AS no_routes,
               SUM(CASE WHEN close_reason='stale_exit' THEN 1 ELSE 0 END) AS stales,
               ROUND(SUM(pc.pnl), 2)                                  AS pnl,
               ROUND(AVG(pc.ret), 1)                                  AS avg_ret,
               ROUND(AVG(peak_ret_pct), 1)                            AS avg_peak,
               ROUND(AVG(close_ts - opened_ts))                       AS avg_hold_secs,
               ROUND(AVG(CASE WHEN pc.ret > 0 THEN close_ts - opened_ts END)) AS avg_win_hold,
               ROUND(AVG(entry_liq_usd))                              AS avg_entry_liq,
               ROUND(AVG(entry_mcap_usd))                             AS avg_entry_mc,
               ROUND(AVG(entry_token_age_secs))                       AS avg_entry_age,
               ROUND(AVG(CAST(entry_buys AS REAL)/MAX(COALESCE(entry_sells,0),1)),1) AS avg_bsr
        FROM shadow_positions s JOIN pos_corrected pc ON pc.id = s.id
        WHERE state = 'closed' AND last_ret_pct IS NOT NULL
        GROUP BY strategy ORDER BY pnl DESC
        """
    ).fetchall()

    open_by_strat = {r["strategy"]: r["n"] for r in c.execute(
        "SELECT strategy, COUNT(*) n FROM shadow_positions WHERE state='open' GROUP BY strategy"
    )}

    winner_entry = {}
    loser_entry = {}
    for r in c.execute(
        """
        SELECT strategy,
               CASE WHEN pc.ret > 0 THEN 'win' ELSE 'loss' END AS outcome,
               ROUND(AVG(entry_liq_usd))        AS avg_liq,
               ROUND(AVG(entry_mcap_usd))        AS avg_mc,
               ROUND(AVG(entry_token_age_secs))  AS avg_age,
               ROUND(AVG(CAST(entry_buys AS REAL)/MAX(COALESCE(entry_sells,0),1)),1) AS avg_bsr
        FROM shadow_positions s JOIN pos_corrected pc ON pc.id = s.id
        WHERE state='closed' AND last_ret_pct IS NOT NULL AND entry_liq_usd IS NOT NULL
        GROUP BY strategy, outcome
        """
    ):
        d = winner_entry if r["outcome"] == "win" else loser_entry
        d[r["strategy"]] = dict(r)

    sep = "─" * 110

    if n_phantom:
        print(f"\n  ⚠ dead-pool correction: {n_phantom} phantom 'wins' re-booked as rugs "
              f"(${pnl_removed:,.0f} of fake profit removed)")
    print("\n╔══ STRATEGY LEADERBOARD (liquidity-corrected) ══╗\n")
    print(f"{'strategy':<22}{'n':>5}{'open':>5}{'win%':>7}{'rug%':>7}"
          f"{'stag':>6}{'trail':>7}{'x2':>4}{'x6':>4}"
          f"{'avg%':>7}{'peak':>7}{'pnl $':>9}")
    print(sep[:110])
    for r in rows:
        n = r["closed"] or 0
        win  = (r["wins"]  or 0) / n * 100 if n else 0
        rug  = (r["rugs"]  or 0) / n * 100 if n else 0
        stag = (r["stag"]  or 0) / n * 100 if n else 0
        trail = r["trails"] or 0
        pnl_s = f"+{r['pnl']:.2f}" if (r["pnl"] or 0) >= 0 else f"{r['pnl']:.2f}"
        print(f"{r['strategy']:<22}{n:>5}{open_by_strat.get(r['strategy'],0):>5}"
              f"{win:>6.0f}%{rug:>6.0f}%{stag:>5.0f}%"
              f"{trail:>7}{r['x2'] or 0:>4}{r['x6'] or 0:>4}"
              f"{str(r['avg_ret'] or 0):>7}{str(r['avg_peak'] or 0):>7}{pnl_s:>9}")

    print(f"\n{'strategy':<22}{'avg hold':>10}{'win hold':>10}"
          f"{'entry liq':>12}{'entry mc':>10}{'entry age':>11}{'B/S ratio':>10}")
    print(sep[:85])
    for r in rows:
        we = winner_entry.get(r["strategy"], {})
        le = loser_entry.get(r["strategy"], {})
        liq_str = f"{_fmtk(we.get('avg_liq'))} / {_fmtk(le.get('avg_liq'))}"
        mc_str  = f"{_fmtk(we.get('avg_mc'))}  / {_fmtk(le.get('avg_mc'))}"
        age_str = f"{_fmtm(we.get('avg_age'))} / {_fmtm(le.get('avg_age'))}"
        bsr_str = f"{we.get('avg_bsr') or '—'} / {le.get('avg_bsr') or '—'}"
        print(f"{r['strategy']:<22}"
              f"{_fmtm(r['avg_hold_secs']):>10}{_fmtm(r['avg_win_hold']):>10}"
              f"{liq_str:>12}  {mc_str:>10}  {age_str:>11}  {bsr_str:>10}")

    print()
    print("  Entry liq/mc/age/bsr shows winner / loser medians for positions with entry data.")

    if not rows:
        print("(no closed trades yet — let the strategies accumulate)")
    c.close()


if __name__ == "__main__":
    main()
