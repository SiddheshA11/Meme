import asyncio
import sqlite3

async def run_analysis():
    conn = sqlite3.connect("scanner.db")
    conn.row_factory = sqlite3.Row
    c = conn.cursor()

    # Get all tokens that passed candidate gates (e.g., P4)
    c.execute("""
        SELECT mint FROM tokens
    """)
    tokens = [r["mint"] for r in c.fetchall()]

    winners = 0
    winners_that_would_be_cut = 0

    total_tokens_with_t0 = 0
    total_would_be_cut = 0

    for mint in tokens:
        c.execute("SELECT interval_label, price_usd FROM price_snapshots WHERE token_mint = ? AND delisted = 0", (mint,))
        snaps = {r["interval_label"]: r["price_usd"] for r in c.fetchall() if r["price_usd"] is not None}
        
        t0_price = snaps.get("T0")
        if not t0_price or t0_price <= 0:
            continue
            
        total_tokens_with_t0 += 1
        
        # Check max gain across all intervals
        max_gain = -100.0
        for interval, price in snaps.items():
            if interval == "T0": continue
            gain = ((price - t0_price) / t0_price) * 100
            if gain > max_gain:
                max_gain = gain
                
        # Is it a "winner" (e.g., hit +50% at any interval)?
        is_winner = max_gain >= 50.0
        
        # Check the 1m and 5m snapshots to approximate the "2 minute" rule
        # The user's rule: if it doesn't move 5% in the first 2 minutes, exit.
        # We will check the 1m interval. If 1m gain < 5%, it would likely be cut by 2m.
        # Even more generous: check 5m. If 5m gain < 5%, it would definitely be cut by 2m.
        
        p_1m = snaps.get("1m")
        p_5m = snaps.get("5m")
        
        # We'll use 1m. If we don't have 1m, we look at 5m.
        # A token is "cut" if its early gain is less than 5%.
        would_be_cut = False
        early_gain = None
        if p_1m:
            early_gain = ((p_1m - t0_price) / t0_price) * 100
        elif p_5m:
            early_gain = ((p_5m - t0_price) / t0_price) * 100
            
        if early_gain is not None and early_gain < 5.0:
            would_be_cut = True
            
        if would_be_cut:
            total_would_be_cut += 1
            
        if is_winner:
            winners += 1
            if would_be_cut:
                winners_that_would_be_cut += 1

    print("--- 2 MINUTE 5% RULE ANALYSIS ---")
    print(f"Total tokens analyzed (with T0 data): {total_tokens_with_t0}")
    print(f"Total winners (>50% gain at some point): {winners}")
    print(f"Winners that WOULD HAVE BEEN CUT by this rule: {winners_that_would_be_cut} ({winners_that_would_be_cut/winners*100:.1f}% of winners if winners>0 else 0)")
    print(f"Total tokens that would have been cut: {total_would_be_cut} ({total_would_be_cut/total_tokens_with_t0*100:.1f}%)")

if __name__ == "__main__":
    asyncio.run(run_analysis())
