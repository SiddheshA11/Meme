import sqlite3

def analyze_shadow_performance(db_path):
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    
    # Load shadow positions
    query = """
    SELECT 
        p.id, p.mint, p.strategy, p.opened_ts, p.usd_in, p.tokens_bought, 
        p.entry_impact_pct, p.route_label, p.peak_ret_pct, p.realized_usd, 
        p.state, p.close_reason, p.last_ret_pct, p.close_ts,
        (p.realized_usd - p.usd_in) as pnl,
        ((p.realized_usd / p.usd_in) - 1) * 100 as return_pct,
        (p.close_ts - p.opened_ts) as hold_time_secs
    FROM shadow_positions p
    """
    cursor.execute(query)
    rows = cursor.fetchall()
    
    if not rows:
        print("No shadow positions found.")
        return

    print("=== SHADOW BOT PERFORMANCE SUMMARY ===")
    print(f"Total Trades: {len(rows)}")
    open_trades = [r for r in rows if r['state'] == 'open']
    closed_trades = [r for r in rows if r['state'] == 'closed']
    print(f"Open Trades: {len(open_trades)}")
    print(f"Closed Trades: {len(closed_trades)}")
    
    if closed_trades:
        total_pnl = sum(r['pnl'] for r in closed_trades if r['pnl'] is not None)
        winners = [r for r in closed_trades if r['pnl'] is not None and r['pnl'] > 0]
        losers = [r for r in closed_trades if r['pnl'] is not None and r['pnl'] <= 0]
        win_rate = (len(winners) / len(closed_trades)) * 100
        
        print(f"Total PNL (Closed): ${total_pnl:.2f}")
        print(f"Win Rate: {win_rate:.1f}% ({len(winners)} W / {len(losers)} L)")
        
        avg_ret = sum(r['return_pct'] for r in closed_trades if r['return_pct'] is not None) / len(closed_trades)
        returns = sorted(r['return_pct'] for r in closed_trades if r['return_pct'] is not None)
        median_ret = returns[len(returns)//2] if returns else 0
        print(f"Average Return per Trade: {avg_ret:.2f}%")
        print(f"Median Return per Trade: {median_ret:.2f}%")
        
        avg_hold = sum(r['hold_time_secs'] for r in closed_trades if r['hold_time_secs'] is not None) / len(closed_trades)
        holds = sorted(r['hold_time_secs'] for r in closed_trades if r['hold_time_secs'] is not None)
        median_hold = holds[len(holds)//2] if holds else 0
        print(f"Average Hold Time: {avg_hold:.1f}s")
        print(f"Median Hold Time: {median_hold:.1f}s")
        
        print("\n=== BREAKDOWN BY CLOSE REASON ===")
        reasons = {}
        for r in closed_trades:
            reasons.setdefault(r['close_reason'], []).append(r)
        
        for reason, subset in reasons.items():
            count = len(subset)
            avg_pnl = sum(x['pnl'] for x in subset if x['pnl'] is not None) / count if count else 0
            avg_ret = sum(x['return_pct'] for x in subset if x['return_pct'] is not None) / count if count else 0
            avg_h = sum(x['hold_time_secs'] for x in subset if x['hold_time_secs'] is not None) / count if count else 0
            print(f"- {reason}: {count} trades | Avg PNL: ${avg_pnl:.2f} | Avg Ret: {avg_ret:.2f}% | Avg Hold: {avg_h:.1f}s")
        
        print("\n=== BREAKDOWN BY ROUTE ===")
        routes = {}
        for r in closed_trades:
            routes.setdefault(r['route_label'] or 'Unknown', []).append(r)
        for route, subset in routes.items():
            count = len(subset)
            wins = len([x for x in subset if x['pnl'] is not None and x['pnl'] > 0])
            win_pct = (wins / count) * 100 if count else 0
            avg_ret = sum(x['return_pct'] for x in subset if x['return_pct'] is not None) / count if count else 0
            print(f"- {route}: {count} trades | Win Rate: {win_pct:.1f}% | Avg Ret: {avg_ret:.2f}%")

        print("\n=== WINNERS VS LOSERS TRENDS ===")
        print("Winners:")
        if winners:
            avg_ei = sum(x['entry_impact_pct'] for x in winners if x['entry_impact_pct'] is not None) / len(winners)
            avg_h = sum(x['hold_time_secs'] for x in winners if x['hold_time_secs'] is not None) / len(winners)
            avg_mr = sum(x['peak_ret_pct'] for x in winners if x['peak_ret_pct'] is not None) / len(winners)
            print(f"  Avg Entry Impact: {avg_ei:.2f}%")
            print(f"  Avg Hold Time: {avg_h:.1f}s")
            print(f"  Max Return (Avg): {avg_mr:.2f}%")
        else:
            print("  No winners.")
            
        print("Losers:")
        if losers:
            avg_ei = sum(x['entry_impact_pct'] for x in losers if x['entry_impact_pct'] is not None) / len(losers)
            avg_h = sum(x['hold_time_secs'] for x in losers if x['hold_time_secs'] is not None) / len(losers)
            avg_mr = sum(x['peak_ret_pct'] for x in losers if x['peak_ret_pct'] is not None) / len(losers)
            print(f"  Avg Entry Impact: {avg_ei:.2f}%")
            print(f"  Avg Hold Time: {avg_h:.1f}s")
            print(f"  Max Return (Avg): {avg_mr:.2f}%")
            
            flash_rugs = len([x for x in losers if x['return_pct'] is not None and x['return_pct'] <= -30])
            total_rugs = len([x for x in losers if x['return_pct'] is not None and x['return_pct'] <= -90])
            print(f"  Losers hitting -30% (flash rug proxy): {flash_rugs} ({flash_rugs/len(losers)*100:.1f}%)")
            print(f"  Losers hitting -90%+ (total rugs): {total_rugs} ({total_rugs/len(losers)*100:.1f}%)")
        else:
            print("  No losers.")
            
        # Get token details
        mints = [r['mint'] for r in closed_trades]
        if mints:
            placeholders = ','.join('?' * len(mints))
            t0_query = f"""
            SELECT token_mint as mint, liquidity_usd, mcap_usd
            FROM price_snapshots
            WHERE interval_label = 'T0' AND token_mint IN ({placeholders})
            """
            cursor.execute(t0_query, mints)
            t0_rows = cursor.fetchall()
            t0_dict = {row['mint']: row for row in t0_rows}
            
            print("\n=== T0 METRICS (LIQUIDITY/MCAP) ===")
            w_liq = [t0_dict[x['mint']]['liquidity_usd'] for x in winners if x['mint'] in t0_dict and t0_dict[x['mint']]['liquidity_usd']]
            w_mcap = [t0_dict[x['mint']]['mcap_usd'] for x in winners if x['mint'] in t0_dict and t0_dict[x['mint']]['mcap_usd']]
            l_liq = [t0_dict[x['mint']]['liquidity_usd'] for x in losers if x['mint'] in t0_dict and t0_dict[x['mint']]['liquidity_usd']]
            l_mcap = [t0_dict[x['mint']]['mcap_usd'] for x in losers if x['mint'] in t0_dict and t0_dict[x['mint']]['mcap_usd']]
            
            if w_liq:
                print(f"Winners Avg T0 Liquidity: ${sum(w_liq)/len(w_liq):.2f}")
                print(f"Winners Avg T0 Mcap: ${sum(w_mcap)/len(w_mcap):.2f}")
                w_ratio = [l/m * 100 for l, m in zip(w_liq, w_mcap) if m > 0]
                print(f"Winners Avg Liq/Mcap Ratio: {sum(w_ratio)/len(w_ratio):.2f}%")
                
            if l_liq:
                print(f"Losers Avg T0 Liquidity: ${sum(l_liq)/len(l_liq):.2f}")
                print(f"Losers Avg T0 Mcap: ${sum(l_mcap)/len(l_mcap):.2f}")
                l_ratio = [l/m * 100 for l, m in zip(l_liq, l_mcap) if m > 0]
                print(f"Losers Avg Liq/Mcap Ratio: {sum(l_ratio)/len(l_ratio):.2f}%")
            
    conn.close()

if __name__ == "__main__":
    analyze_shadow_performance("scanner.db")
