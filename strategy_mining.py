import sqlite3

def analyze_strategies(db_path):
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    c = conn.cursor()

    def safe_avg(vals):
        v = [x for x in vals if x is not None]
        return sum(v) / len(v) if v else 0

    def safe_median(vals):
        v = sorted(x for x in vals if x is not None)
        if not v: return 0
        return v[len(v)//2]

    # ── 1. ENTRY AGE BUCKETS: When is the best time to enter? ──
    print("=" * 70)
    print("  1. ENTRY AGE BUCKETS — When should we enter?")
    print("=" * 70)
    
    rows = c.execute("""
        SELECT p.id, p.mint, (p.realized_usd - p.usd_in) as pnl,
               ((p.realized_usd / p.usd_in) - 1) * 100 as return_pct,
               p.peak_ret_pct, p.route_label,
               (p.opened_ts - t.first_seen_ts) as entry_age,
               p.strategy
        FROM shadow_positions p
        JOIN tokens t ON p.mint = t.mint
        WHERE p.state = 'closed'
    """).fetchall()
    
    buckets = [
        ("0-30s (instant)", 0, 30),
        ("30-60s", 30, 60),
        ("60-120s (1-2m)", 60, 120),
        ("120-300s (2-5m)", 120, 300),
        ("300-600s (5-10m)", 300, 600),
        ("600-1800s (10-30m)", 600, 1800),
        ("1800s+ (30m+)", 1800, 999999),
    ]
    
    print(f"{'Bucket':<25} {'Trades':>7} {'Win%':>7} {'Avg PNL':>10} {'Avg Ret':>10} {'Avg Peak':>10} {'Big Wins':>9}")
    print("-" * 80)
    for label, lo, hi in buckets:
        subset = [r for r in rows if r['entry_age'] is not None and lo <= r['entry_age'] < hi]
        if not subset: continue
        wins = len([r for r in subset if r['pnl'] and r['pnl'] > 0])
        big_wins = len([r for r in subset if r['pnl'] and r['pnl'] > 50])
        print(f"{label:<25} {len(subset):>7} {wins/len(subset)*100:>6.1f}% ${safe_avg([r['pnl'] for r in subset]):>+8.2f} {safe_avg([r['return_pct'] for r in subset]):>+9.2f}% {safe_avg([r['peak_ret_pct'] for r in subset]):>+9.1f}% {big_wins:>9}")

    # ── 2. ROUTE LABEL + FRESH_SNIPE ONLY: Which routes work for the winning strategy? ──
    print(f"\n{'=' * 70}")
    print("  2. ROUTE PERFORMANCE (fresh_snipe only)")
    print(f"{'=' * 70}")
    
    snipe = [r for r in rows if r['strategy'] == 'fresh_snipe']
    routes = {}
    for r in snipe:
        routes.setdefault(r['route_label'] or '?', []).append(r)
    
    print(f"{'Route':<25} {'Trades':>7} {'Win%':>7} {'PNL':>10} {'Avg Ret':>10} {'Big Wins':>9}")
    print("-" * 75)
    for route, subset in sorted(routes.items(), key=lambda x: -sum(r['pnl'] or 0 for r in x[1])):
        wins = len([r for r in subset if r['pnl'] and r['pnl'] > 0])
        pnl = sum(r['pnl'] or 0 for r in subset)
        big_wins = len([r for r in subset if r['pnl'] and r['pnl'] > 50])
        print(f"{route:<25} {len(subset):>7} {wins/len(subset)*100:>6.1f}% ${pnl:>+8.2f} {safe_avg([r['return_pct'] for r in subset]):>+9.2f}% {big_wins:>9}")

    # ── 3. TIME-OF-DAY ANALYSIS: Are there better hours? ──
    print(f"\n{'=' * 70}")
    print("  3. TIME-OF-DAY ANALYSIS (UTC hour)")
    print(f"{'=' * 70}")
    
    hour_rows = c.execute("""
        SELECT p.id, (p.realized_usd - p.usd_in) as pnl,
               ((p.realized_usd / p.usd_in) - 1) * 100 as return_pct,
               CAST(strftime('%H', p.opened_ts, 'unixepoch') AS INTEGER) as hour
        FROM shadow_positions p
        WHERE p.state = 'closed'
    """).fetchall()
    
    hours = {}
    for r in hour_rows:
        hours.setdefault(r['hour'], []).append(r)
    
    print(f"{'Hour (UTC)':<12} {'Trades':>7} {'Win%':>7} {'PNL':>12} {'Avg Ret':>10}")
    print("-" * 55)
    for hour in sorted(hours.keys()):
        subset = hours[hour]
        wins = len([r for r in subset if r['pnl'] and r['pnl'] > 0])
        pnl = sum(r['pnl'] or 0 for r in subset)
        print(f"{hour:>2}:00 UTC    {len(subset):>7} {wins/len(subset)*100:>6.1f}% ${pnl:>+10.2f} {safe_avg([r['return_pct'] for r in subset]):>+9.2f}%")

    # ── 4. WHAT DO THE BIG WINNERS SHARE? ──
    print(f"\n{'=' * 70}")
    print("  4. BIG WINNER PROFILE (trades with PNL > $50)")
    print(f"{'=' * 70}")
    
    big_winners = [r for r in rows if r['pnl'] and r['pnl'] > 50]
    if big_winners:
        print(f"  Count: {len(big_winners)}")
        print(f"  Total PNL: ${sum(r['pnl'] for r in big_winners):,.2f}")
        print(f"  Avg Entry Age: {safe_avg([r['entry_age'] for r in big_winners]):.0f}s ({safe_avg([r['entry_age'] for r in big_winners])/60:.1f}m)")
        print(f"  Median Entry Age: {safe_median([r['entry_age'] for r in big_winners]):.0f}s")
        
        route_counts = {}
        for r in big_winners:
            route_counts[r['route_label'] or '?'] = route_counts.get(r['route_label'] or '?', 0) + 1
        print(f"  Routes: {dict(sorted(route_counts.items(), key=lambda x: -x[1]))}")
        
        strat_counts = {}
        for r in big_winners:
            strat_counts[r['strategy']] = strat_counts.get(r['strategy'], 0) + 1
        print(f"  Strategies: {dict(sorted(strat_counts.items(), key=lambda x: -x[1]))}")

    # ── 5. REPEAT WINNERS: Do some tokens get traded multiple times? ──
    print(f"\n{'=' * 70}")
    print("  5. MULTI-ENTRY TOKENS (same token, multiple strategies)")
    print(f"{'=' * 70}")
    
    mint_trades = {}
    for r in rows:
        mint_trades.setdefault(r['mint'], []).append(r)
    
    multi = {m: trades for m, trades in mint_trades.items() if len(trades) > 1}
    print(f"  Tokens traded once: {len(mint_trades) - len(multi)}")
    print(f"  Tokens traded 2+ times: {len(multi)}")
    
    # For multi-entry tokens, did ANY strategy win?
    both_win = 0
    some_win = 0
    all_lose = 0
    for m, trades in multi.items():
        w = [t for t in trades if t['pnl'] and t['pnl'] > 0]
        if len(w) == len(trades):
            both_win += 1
        elif len(w) > 0:
            some_win += 1
        else:
            all_lose += 1
    print(f"  All entries won: {both_win}")
    print(f"  Mixed (some won, some lost): {some_win}")
    print(f"  All entries lost: {all_lose}")

    # ── 6. PRICE TRAJECTORY ANALYSIS: What happens at each interval? ──
    print(f"\n{'=' * 70}")
    print("  6. FORWARD PRICE TRAJECTORY (all P4 candidates)")
    print(f"{'=' * 70}")
    
    intervals = ['1m', '5m', '15m', '30m', '1h', '2h', '3h']
    for interval in intervals:
        snap_rows = c.execute("""
            SELECT ps.token_mint, 
                   ((ps.price_usd / t0.price_usd) - 1) * 100 as ret_pct
            FROM price_snapshots ps
            JOIN price_snapshots t0 ON ps.token_mint = t0.token_mint AND t0.interval_label = 'T0'
            JOIN phase_results pr ON ps.token_mint = pr.token_mint AND pr.phase = 4 AND pr.passed = 1
            WHERE ps.interval_label = ? AND ps.price_usd > 0 AND t0.price_usd > 0 AND ps.delisted = 0
        """, (interval,)).fetchall()
        
        if not snap_rows: continue
        rets = [r['ret_pct'] for r in snap_rows if r['ret_pct'] is not None]
        if not rets: continue
        above_2x = len([r for r in rets if r >= 100])
        above_50 = len([r for r in rets if r >= 50])
        below_neg50 = len([r for r in rets if r <= -50])
        print(f"  {interval:>4}: {len(rets):>5} tokens | Avg: {safe_avg(rets):>+7.1f}% | Median: {safe_median(rets):>+7.1f}% | >2x: {above_2x:>4} ({above_2x/len(rets)*100:.1f}%) | >+50%: {above_50:>4} | <-50%: {below_neg50:>4}")

    # ── 7. SOURCE PERFORMANCE: Which ingestion source produces winners? ──
    print(f"\n{'=' * 70}")
    print("  7. INGESTION SOURCE → SHADOW TRADE PERFORMANCE")
    print(f"{'=' * 70}")
    
    source_rows = c.execute("""
        SELECT t.source, (p.realized_usd - p.usd_in) as pnl,
               ((p.realized_usd / p.usd_in) - 1) * 100 as return_pct,
               p.peak_ret_pct
        FROM shadow_positions p
        JOIN tokens t ON p.mint = t.mint
        WHERE p.state = 'closed'
    """).fetchall()
    
    sources = {}
    for r in source_rows:
        sources.setdefault(r['source'] or 'unknown', []).append(r)
    
    print(f"{'Source':<30} {'Trades':>7} {'Win%':>7} {'PNL':>12} {'Avg Ret':>10}")
    print("-" * 70)
    for source, subset in sorted(sources.items(), key=lambda x: -sum(r['pnl'] or 0 for r in x[1])):
        wins = len([r for r in subset if r['pnl'] and r['pnl'] > 0])
        pnl = sum(r['pnl'] or 0 for r in subset)
        print(f"{source:<30} {len(subset):>7} {wins/len(subset)*100:>6.1f}% ${pnl:>+10.2f} {safe_avg([r['return_pct'] for r in subset]):>+9.2f}%")

    conn.close()

if __name__ == "__main__":
    analyze_strategies("scanner.db")
