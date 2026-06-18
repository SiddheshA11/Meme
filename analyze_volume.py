import sqlite3

def analyze_volume(db_path):
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    
    q1 = "SELECT COUNT(*) as c FROM phase_results WHERE phase=4 AND passed=1;"
    p4_passes = cursor.execute(q1).fetchone()['c']
    
    q2 = "SELECT COUNT(*) as c FROM tokens;"
    total_tokens = cursor.execute(q2).fetchone()['c']
    
    q3 = "SELECT COUNT(*) as c FROM shadow_positions;"
    shadow_pos = cursor.execute(q3).fetchone()['c']
    
    print(f"Total Tokens: {total_tokens}")
    print(f"Phase 4 Passes (Candidates): {p4_passes}")
    print(f"Shadow Positions Entered: {shadow_pos}")
    print(f"Conversion (P4 -> Trade): {shadow_pos / p4_passes * 100:.2f}%" if p4_passes > 0 else "0%")
    
    q4 = "SELECT strategy, COUNT(*) as signal_count FROM strategy_signals GROUP BY strategy"
    print("\nSignals by Strategy:")
    for row in cursor.execute(q4).fetchall():
        print(f"  {row['strategy']}: {row['signal_count']}")
        
    q5 = "SELECT strategy, COUNT(*) as trade_count FROM shadow_positions GROUP BY strategy"
    print("\nTrades by Strategy:")
    for row in cursor.execute(q5).fetchall():
        print(f"  {row['strategy']}: {row['trade_count']}")
        
    q6 = """
    SELECT p.id, p.mint, (p.realized_usd - p.usd_in) as pnl, p.entry_impact_pct, 
           (p.opened_ts - t.first_seen_ts) as entry_age_secs
    FROM shadow_positions p
    JOIN tokens t ON p.mint = t.mint
    WHERE p.state = 'closed'
    """
    rows = cursor.execute(q6).fetchall()
    if rows:
        winners = [r for r in rows if r['pnl'] is not None and r['pnl'] > 0]
        losers = [r for r in rows if r['pnl'] is not None and r['pnl'] <= 0]
        
        print("\n=== Entry Age (opened_ts - first_seen_ts) ===")
        if winners:
            avg_wa = sum(r['entry_age_secs'] for r in winners if r['entry_age_secs']) / len(winners)
            med_wa = sorted(r['entry_age_secs'] for r in winners if r['entry_age_secs'])[len(winners)//2]
            print(f"Winners Avg Age: {avg_wa:.1f}s | Median: {med_wa:.1f}s")
        if losers:
            avg_la = sum(r['entry_age_secs'] for r in losers if r['entry_age_secs']) / len(losers)
            med_la = sorted(r['entry_age_secs'] for r in losers if r['entry_age_secs'])[len(losers)//2]
            print(f"Losers Avg Age:  {avg_la:.1f}s | Median: {med_la:.1f}s")
            
        print("\n=== Entry Impact ===")
        if winners:
            avg_wi = sum(r['entry_impact_pct'] for r in winners if r['entry_impact_pct']) / len(winners)
            max_wi = max((r['entry_impact_pct'] for r in winners if r['entry_impact_pct']), default=0)
            print(f"Winners Avg Impact: {avg_wi:.2f}% | Max: {max_wi:.2f}%")
        if losers:
            avg_li = sum(r['entry_impact_pct'] for r in losers if r['entry_impact_pct']) / len(losers)
            max_li = max((r['entry_impact_pct'] for r in losers if r['entry_impact_pct']), default=0)
            print(f"Losers Avg Impact:  {avg_li:.2f}% | Max: {max_li:.2f}%")
            
    conn.close()

if __name__ == "__main__":
    analyze_volume("scanner.db")
