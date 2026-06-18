import sqlite3
from datetime import datetime, timezone

def fmt_time(ts):
    if ts is None: return "N/A"
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")

def safe_avg(vals):
    v = [x for x in vals if x is not None]
    return sum(v) / len(v) if v else 0

def safe_median(vals):
    v = sorted(x for x in vals if x is not None)
    if not v: return 0
    return v[len(v)//2]

def analyze(db_path):
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    c = conn.cursor()

    # ── 1. DATABASE OVERVIEW ──
    total_tokens = c.execute("SELECT COUNT(*) FROM tokens").fetchone()[0]
    first_ts = c.execute("SELECT MIN(first_seen_ts) FROM tokens").fetchone()[0]
    last_ts = c.execute("SELECT MAX(first_seen_ts) FROM tokens").fetchone()[0]
    
    print("=" * 70)
    print("           FULL SHADOW BOT ANALYSIS")
    print("=" * 70)
    print(f"\nDatabase Range: {fmt_time(first_ts)} → {fmt_time(last_ts)}")
    print(f"Total Tokens Tracked: {total_tokens:,}")
    
    # Source breakdown
    print("\nToken Sources:")
    for row in c.execute("SELECT source, COUNT(*) as c FROM tokens GROUP BY source ORDER BY c DESC").fetchall():
        print(f"  {row['source'] or 'unknown':35s} {row['c']:>6,}")
    
    # Phase 4 passes
    p4 = c.execute("SELECT COUNT(*) FROM phase_results WHERE phase=4 AND passed=1").fetchone()[0]
    print(f"\nPhase 4 Candidates (Passed Liquidity Gate): {p4:,} ({p4/total_tokens*100:.1f}% of all tokens)")

    # ── 2. SHADOW POSITIONS OVERVIEW ──
    all_pos = c.execute("""
        SELECT p.*, (p.realized_usd - p.usd_in) as pnl,
               ((p.realized_usd / p.usd_in) - 1) * 100 as return_pct,
               (COALESCE(p.close_ts, strftime('%s','now')) - p.opened_ts) as hold_secs
        FROM shadow_positions p
    """).fetchall()
    
    open_pos = [r for r in all_pos if r['state'] == 'open']
    closed_pos = [r for r in all_pos if r['state'] == 'closed']
    
    print(f"\n{'=' * 70}")
    print("           SHADOW POSITIONS")
    print(f"{'=' * 70}")
    print(f"Total Positions: {len(all_pos)}  (Open: {len(open_pos)}  Closed: {len(closed_pos)})")
    
    if not closed_pos:
        print("No closed positions to analyze.")
        conn.close()
        return
    
    total_pnl = sum(r['pnl'] for r in closed_pos if r['pnl'] is not None)
    total_invested = sum(r['usd_in'] for r in closed_pos)
    winners = [r for r in closed_pos if r['pnl'] is not None and r['pnl'] > 0]
    losers = [r for r in closed_pos if r['pnl'] is not None and r['pnl'] <= 0]
    
    print(f"\nTotal Capital Deployed: ${total_invested:.2f}")
    print(f"Total PNL:             ${total_pnl:+.2f}")
    print(f"ROI:                   {total_pnl/total_invested*100:+.2f}%")
    print(f"Win Rate:              {len(winners)/len(closed_pos)*100:.1f}% ({len(winners)}W / {len(losers)}L)")
    print(f"Avg Return:            {safe_avg([r['return_pct'] for r in closed_pos]):.2f}%")
    print(f"Median Return:         {safe_median([r['return_pct'] for r in closed_pos]):.2f}%")
    print(f"Avg Hold Time:         {safe_avg([r['hold_secs'] for r in closed_pos]):.0f}s ({safe_avg([r['hold_secs'] for r in closed_pos])/60:.1f}m)")
    print(f"Median Hold Time:      {safe_median([r['hold_secs'] for r in closed_pos]):.0f}s")
    
    # Best and worst trades
    by_pnl = sorted(closed_pos, key=lambda r: r['pnl'] or 0)
    print(f"\nBest Trade:  ${by_pnl[-1]['pnl']:+.2f}  ({by_pnl[-1]['return_pct']:+.1f}%)  via {by_pnl[-1]['route_label']}  peak {by_pnl[-1]['peak_ret_pct']:.0f}%")
    print(f"Worst Trade: ${by_pnl[0]['pnl']:+.2f}  ({by_pnl[0]['return_pct']:+.1f}%)  via {by_pnl[0]['route_label']}")
    
    # ── 3. CLOSE REASON BREAKDOWN ──
    print(f"\n{'=' * 70}")
    print("           CLOSE REASON BREAKDOWN")
    print(f"{'=' * 70}")
    print(f"{'Reason':<15} {'Count':>6} {'Avg PNL':>10} {'Avg Ret%':>10} {'Avg Hold':>10} {'Win%':>8}")
    print("-" * 65)
    
    reasons = {}
    for r in closed_pos:
        reasons.setdefault(r['close_reason'], []).append(r)
    for reason, subset in sorted(reasons.items(), key=lambda x: -len(x[1])):
        cnt = len(subset)
        avg_pnl = safe_avg([r['pnl'] for r in subset])
        avg_ret = safe_avg([r['return_pct'] for r in subset])
        avg_h = safe_avg([r['hold_secs'] for r in subset])
        w = len([r for r in subset if r['pnl'] and r['pnl'] > 0])
        print(f"{reason:<15} {cnt:>6} ${avg_pnl:>+8.2f} {avg_ret:>+9.2f}% {avg_h:>8.0f}s {w/cnt*100:>7.1f}%")

    # ── 4. STRATEGY PERFORMANCE ──
    print(f"\n{'=' * 70}")
    print("           STRATEGY PERFORMANCE")
    print(f"{'=' * 70}")
    print(f"{'Strategy':<25} {'Trades':>6} {'PNL':>10} {'Win%':>8} {'Avg Ret%':>10} {'Avg Hold':>10}")
    print("-" * 75)
    
    strats = {}
    for r in closed_pos:
        strats.setdefault(r['strategy'], []).append(r)
    for strat, subset in sorted(strats.items(), key=lambda x: -sum(r['pnl'] or 0 for r in x[1])):
        cnt = len(subset)
        pnl = sum(r['pnl'] or 0 for r in subset)
        w = len([r for r in subset if r['pnl'] and r['pnl'] > 0])
        avg_ret = safe_avg([r['return_pct'] for r in subset])
        avg_h = safe_avg([r['hold_secs'] for r in subset])
        print(f"{strat:<25} {cnt:>6} ${pnl:>+8.2f} {w/cnt*100:>7.1f}% {avg_ret:>+9.2f}% {avg_h:>8.0f}s")

    # ── 5. ROUTE/DEX PERFORMANCE ──
    print(f"\n{'=' * 70}")
    print("           ROUTE / DEX PERFORMANCE")
    print(f"{'=' * 70}")
    print(f"{'Route':<25} {'Trades':>6} {'PNL':>10} {'Win%':>8} {'Avg Ret%':>10} {'Flash Rugs':>10}")
    print("-" * 75)
    
    routes = {}
    for r in closed_pos:
        routes.setdefault(r['route_label'] or 'Unknown', []).append(r)
    for route, subset in sorted(routes.items(), key=lambda x: -sum(r['pnl'] or 0 for r in x[1])):
        cnt = len(subset)
        pnl = sum(r['pnl'] or 0 for r in subset)
        w = len([r for r in subset if r['pnl'] and r['pnl'] > 0])
        avg_ret = safe_avg([r['return_pct'] for r in subset])
        rugs = len([r for r in subset if r['return_pct'] is not None and r['return_pct'] <= -90])
        print(f"{route:<25} {cnt:>6} ${pnl:>+8.2f} {w/cnt*100:>7.1f}% {avg_ret:>+9.2f}% {rugs:>10}")

    # ── 6. WINNERS vs LOSERS DEEP DIVE ──
    print(f"\n{'=' * 70}")
    print("           WINNERS vs LOSERS DEEP DIVE")
    print(f"{'=' * 70}")
    
    # Get T0 liquidity + mcap for all closed positions
    mints = [r['mint'] for r in closed_pos]
    t0_dict = {}
    if mints:
        ph = ','.join('?' * len(mints))
        for row in c.execute(f"SELECT token_mint, liquidity_usd, mcap_usd FROM price_snapshots WHERE interval_label='T0' AND token_mint IN ({ph})", mints).fetchall():
            t0_dict[row['token_mint']] = row
    
    for label, group in [("WINNERS", winners), ("LOSERS", losers)]:
        if not group: continue
        print(f"\n  {label} ({len(group)} trades):")
        print(f"    Avg PNL:           ${safe_avg([r['pnl'] for r in group]):+.2f}")
        print(f"    Avg Return:        {safe_avg([r['return_pct'] for r in group]):+.2f}%")
        print(f"    Avg Entry Impact:  {safe_avg([r['entry_impact_pct'] for r in group]):.2f}%")
        print(f"    Avg Hold Time:     {safe_avg([r['hold_secs'] for r in group]):.0f}s ({safe_avg([r['hold_secs'] for r in group])/60:.1f}m)")
        print(f"    Avg Peak Return:   {safe_avg([r['peak_ret_pct'] for r in group]):.2f}%")
        
        liq_vals = [t0_dict[r['mint']]['liquidity_usd'] for r in group if r['mint'] in t0_dict and t0_dict[r['mint']]['liquidity_usd']]
        mc_vals = [t0_dict[r['mint']]['mcap_usd'] for r in group if r['mint'] in t0_dict and t0_dict[r['mint']]['mcap_usd']]
        if liq_vals:
            print(f"    Avg T0 Liquidity:  ${safe_avg(liq_vals):,.0f}")
            print(f"    Median T0 Liq:     ${safe_median(liq_vals):,.0f}")
        if mc_vals:
            print(f"    Avg T0 Mcap:       ${safe_avg(mc_vals):,.0f}")
            print(f"    Median T0 Mcap:    ${safe_median(mc_vals):,.0f}")

    # Flash rug analysis
    flash_rugs = [r for r in losers if r['return_pct'] is not None and r['return_pct'] <= -90]
    total_rugs = [r for r in losers if r['return_pct'] is not None and r['return_pct'] <= -30 and r['hold_secs'] and r['hold_secs'] < 300]
    print(f"\n  FLASH RUG STATS:")
    print(f"    Total -90%+ rugs:    {len(flash_rugs)} ({len(flash_rugs)/len(closed_pos)*100:.1f}% of all trades)")
    print(f"    Fast -30%+ (<5 min): {len(total_rugs)} ({len(total_rugs)/len(closed_pos)*100:.1f}% of all trades)")
    rug_loss = sum(r['pnl'] or 0 for r in flash_rugs)
    print(f"    Total rug losses:    ${rug_loss:+.2f}")
    print(f"    Without rugs, PNL:   ${total_pnl - rug_loss:+.2f}")

    # ── 7. ENTRY AGE ANALYSIS ──
    print(f"\n{'=' * 70}")
    print("           ENTRY TIMING (Age at Entry)")
    print(f"{'=' * 70}")
    
    age_data = c.execute("""
        SELECT p.mint, (p.realized_usd - p.usd_in) as pnl,
               (p.opened_ts - t.first_seen_ts) as entry_age
        FROM shadow_positions p
        JOIN tokens t ON p.mint = t.mint
        WHERE p.state = 'closed'
    """).fetchall()
    
    w_ages = [r['entry_age'] for r in age_data if r['pnl'] and r['pnl'] > 0 and r['entry_age'] is not None]
    l_ages = [r['entry_age'] for r in age_data if r['pnl'] is not None and r['pnl'] <= 0 and r['entry_age'] is not None]
    print(f"  Winners enter at avg {safe_avg(w_ages):.0f}s ({safe_avg(w_ages)/60:.1f}m) after discovery | median {safe_median(w_ages):.0f}s")
    print(f"  Losers enter at avg  {safe_avg(l_ages):.0f}s ({safe_avg(l_ages)/60:.1f}m) after discovery | median {safe_median(l_ages):.0f}s")
    
    # ── 8. TOP 10 BEST & WORST TRADES ──
    print(f"\n{'=' * 70}")
    print("           TOP 10 BEST TRADES")
    print(f"{'=' * 70}")
    print(f"{'Mint':>12} {'Route':<20} {'PNL':>10} {'Return%':>10} {'Peak%':>10} {'Hold':>8} {'Strategy':<20}")
    print("-" * 95)
    for r in reversed(by_pnl[-10:]):
        mint_short = f"{r['mint'][:6]}…{r['mint'][-4:]}"
        print(f"{mint_short:>12} {(r['route_label'] or '?'):<20} ${r['pnl']:>+8.2f} {r['return_pct']:>+9.1f}% {r['peak_ret_pct']:>+9.0f}% {(r['hold_secs'] or 0):>6.0f}s {r['strategy']:<20}")
    
    print(f"\n{'=' * 70}")
    print("           TOP 10 WORST TRADES")
    print(f"{'=' * 70}")
    print(f"{'Mint':>12} {'Route':<20} {'PNL':>10} {'Return%':>10} {'Peak%':>10} {'Hold':>8} {'Strategy':<20}")
    print("-" * 95)
    for r in by_pnl[:10]:
        mint_short = f"{r['mint'][:6]}…{r['mint'][-4:]}"
        print(f"{mint_short:>12} {(r['route_label'] or '?'):<20} ${r['pnl']:>+8.2f} {r['return_pct']:>+9.1f}% {r['peak_ret_pct']:>+9.0f}% {(r['hold_secs'] or 0):>6.0f}s {r['strategy']:<20}")

    # ── 9. OPEN POSITIONS ──
    if open_pos:
        print(f"\n{'=' * 70}")
        print(f"           OPEN POSITIONS ({len(open_pos)})")
        print(f"{'=' * 70}")
        print(f"{'Mint':>12} {'Route':<20} {'USD In':>8} {'Last Ret%':>10} {'Peak%':>10} {'Age':>8} {'Strategy':<20}")
        print("-" * 95)
        import time
        now = int(time.time())
        for r in sorted(open_pos, key=lambda x: x['opened_ts']):
            mint_short = f"{r['mint'][:6]}…{r['mint'][-4:]}"
            age = now - r['opened_ts']
            print(f"{mint_short:>12} {(r['route_label'] or '?'):<20} ${r['usd_in']:>6.0f} {(r['last_ret_pct'] or 0):>+9.1f}% {r['peak_ret_pct']:>+9.0f}% {age:>6}s {r['strategy']:<20}")

    # ── 10. SIGNAL VOLUME ──
    print(f"\n{'=' * 70}")
    print("           STRATEGY SIGNAL VOLUME (Eligible Candidates)")
    print(f"{'=' * 70}")
    for row in c.execute("SELECT strategy, COUNT(*) as c FROM strategy_signals GROUP BY strategy ORDER BY c DESC").fetchall():
        print(f"  {row['strategy']:<30} {row['c']:>6} signals")
    
    conn.close()

if __name__ == "__main__":
    analyze("scanner.db")
