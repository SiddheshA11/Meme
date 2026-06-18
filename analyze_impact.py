import sqlite3

def analyze_impact(db_path):
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    
    # Load all closed shadow positions with T0 liquidity
    query = """
    SELECT 
        p.id, p.mint, p.usd_in, p.route_label, 
        p.realized_usd, p.state, p.close_reason, 
        (p.realized_usd - p.usd_in) as pnl,
        ((p.realized_usd / p.usd_in) - 1) * 100 as return_pct,
        (p.close_ts - p.opened_ts) as hold_time_secs,
        t.liquidity_usd
    FROM shadow_positions p
    LEFT JOIN price_snapshots t ON p.mint = t.token_mint AND t.interval_label = 'T0'
    WHERE p.state = 'closed'
    """
    cursor.execute(query)
    rows = cursor.fetchall()
    
    total_trades = len(rows)
    if total_trades == 0:
        print("No closed trades found.")
        return
        
    def stats(trades, name):
        pnl = sum(r['pnl'] for r in trades if r['pnl'] is not None)
        winners = len([r for r in trades if r['pnl'] is not None and r['pnl'] > 0])
        win_rate = (winners / len(trades)) * 100 if len(trades) > 0 else 0
        print(f"\n--- {name} ---")
        print(f"Trades: {len(trades)} (Skipped: {total_trades - len(trades)})")
        print(f"PNL: ${pnl:.2f}")
        print(f"Win Rate: {win_rate:.1f}% ({winners} W / {len(trades) - winners} L)")
        
        flash_rugs = len([r for r in trades if r['return_pct'] is not None and r['return_pct'] <= -30 and r['hold_time_secs'] is not None and r['hold_time_secs'] < 300])
        print(f"Flash Rugs (<5m & <=-30%): {flash_rugs}")

    stats(rows, "Original Performance")
    
    banned_routes = {"HumidiFi", "GoonFi V2", "BisonFi", "Whirlpool"}
    
    # Filter 1: Route Ban
    f1_trades = [r for r in rows if r['route_label'] not in banned_routes]
    stats(f1_trades, "Filter 1: Banned Routes Removed")
    
    # Filter 2: Route Ban + Liquidity >= $30k
    # Note: Some T0 snapshots might be missing liquidity_usd, we assume they fail the $30k check if missing.
    f2_trades = [r for r in f1_trades if r['liquidity_usd'] is not None and r['liquidity_usd'] >= 30000]
    stats(f2_trades, "Filter 2: Banned Routes + Min $30k Liquidity")
    
    conn.close()

if __name__ == "__main__":
    analyze_impact("scanner.db")
