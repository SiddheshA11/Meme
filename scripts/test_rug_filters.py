import asyncio
import sqlite3

async def run_analysis():
    conn = sqlite3.connect("scanner.db")
    conn.row_factory = sqlite3.Row
    c = conn.cursor()

    print("Loading tokens and price paths...")
    # Get all tokens and their phase results
    c.execute("""
        SELECT t.mint, 
               MAX(CASE WHEN pr.phase=1 THEN pr.passed END) as p1_pass,
               MAX(CASE WHEN pr.phase=2 THEN pr.passed END) as p2_pass,
               MAX(CASE WHEN pr.phase=4 THEN pr.passed END) as p4_pass
        FROM tokens t
        LEFT JOIN phase_results pr ON pr.token_mint = t.mint
        GROUP BY t.mint
    """)
    token_rows = c.fetchall()

    tokens_data = []
    
    # We only care about tokens that have at least some P4 data since P4 is our base gate
    for r in token_rows:
        mint = r["mint"]
        c.execute("SELECT interval_label, price_usd, liquidity_usd, delisted FROM price_snapshots WHERE token_mint = ?", (mint,))
        snaps = {row["interval_label"]: dict(row) for row in c.fetchall()}
        
        t0 = snaps.get("T0")
        if not t0 or t0["price_usd"] is None or t0["price_usd"] <= 0:
            continue
            
        t0_price = t0["price_usd"]
        t0_liq = t0["liquidity_usd"] or 0
        
        max_gain = -100.0
        min_early_drop = 0.0 # Lowest drop in first 5 mins
        is_delisted_early = False
        
        intervals = ["1m", "5m", "15m", "30m", "1h", "2h", "3h", "5h", "10h", "24h"]
        
        for idx, interval in enumerate(intervals):
            snap = snaps.get(interval)
            if not snap: continue
            
            p = snap["price_usd"]
            if snap["delisted"] or p is None:
                if idx <= 1: # Delisted in first 5 mins
                    is_delisted_early = True
                continue
                
            gain = ((p - t0_price) / t0_price) * 100
            if gain > max_gain:
                max_gain = gain
                
            if idx <= 1 and gain < min_early_drop: # 1m or 5m
                min_early_drop = gain
                
        is_winner = max_gain >= 50.0
        # A flash rug: Drops > 30% in first 5 mins, or gets delisted early, AND never pumps > 20%
        is_flash_rug = (min_early_drop <= -30.0 or is_delisted_early) and max_gain < 20.0
        
        tokens_data.append({
            "mint": mint,
            "p1_pass": r["p1_pass"] == 1,
            "p2_pass": r["p2_pass"] == 1,
            "p4_pass": r["p4_pass"] == 1,
            "t0_liq": t0_liq,
            "is_winner": is_winner,
            "is_flash_rug": is_flash_rug
        })

    # Base line: P4 only (what was running before)
    p4_tokens = [t for t in tokens_data if t["p4_pass"]]
    
    print(f"\n--- BASELINE (P4 Only) ---")
    print(f"Total Trades: {len(p4_tokens)}")
    print(f"Winners (>50% gain): {sum(1 for t in p4_tokens if t['is_winner'])}")
    print(f"Flash Rugs (Instant -30% drop or delist): {sum(1 for t in p4_tokens if t['is_flash_rug'])}")
    
    # Strict: P1 + P2 + P4
    strict_tokens = [t for t in p4_tokens if t["p1_pass"] and t["p2_pass"]]
    print(f"\n--- STRICT (P1 + P2 + P4) ---")
    print(f"Total Trades: {len(strict_tokens)}")
    print(f"Winners: {sum(1 for t in strict_tokens if t['is_winner'])}")
    print(f"Flash Rugs: {sum(1 for t in strict_tokens if t['is_flash_rug'])}")

    # Alternative 1: P4 + Min Liquidity $5,000
    alt1_tokens = [t for t in p4_tokens if t["t0_liq"] >= 5000]
    print(f"\n--- ALT 1: P4 + Liquidity > $5k ---")
    print(f"Total Trades: {len(alt1_tokens)}")
    print(f"Winners: {sum(1 for t in alt1_tokens if t['is_winner'])}")
    print(f"Flash Rugs: {sum(1 for t in alt1_tokens if t['is_flash_rug'])}")
    
    # Alternative 2: P4 + Min Liquidity $15,000
    alt2_tokens = [t for t in p4_tokens if t["t0_liq"] >= 15000]
    print(f"\n--- ALT 2: P4 + Liquidity > $15k ---")
    print(f"Total Trades: {len(alt2_tokens)}")
    print(f"Winners: {sum(1 for t in alt2_tokens if t['is_winner'])}")
    print(f"Flash Rugs: {sum(1 for t in alt2_tokens if t['is_flash_rug'])}")

    # Alternative 3: P4 + P1 (Security only, skip holders)
    alt3_tokens = [t for t in p4_tokens if t["p1_pass"]]
    print(f"\n--- ALT 3: P4 + P1 (Security/RugCheck Only) ---")
    print(f"Total Trades: {len(alt3_tokens)}")
    print(f"Winners: {sum(1 for t in alt3_tokens if t['is_winner'])}")
    print(f"Flash Rugs: {sum(1 for t in alt3_tokens if t['is_flash_rug'])}")

if __name__ == "__main__":
    asyncio.run(run_analysis())
